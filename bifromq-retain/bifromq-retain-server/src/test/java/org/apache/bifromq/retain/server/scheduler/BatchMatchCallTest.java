/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.bifromq.retain.server.scheduler;

import static org.apache.bifromq.basekv.utils.BoundaryUtil.FULL_BOUNDARY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.google.protobuf.ByteString;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import org.apache.bifromq.basekv.client.IBaseKVStoreClient;
import org.apache.bifromq.basekv.client.KVRangeSetting;
import org.apache.bifromq.basekv.proto.Boundary;
import org.apache.bifromq.basekv.proto.KVRangeDescriptor;
import org.apache.bifromq.basekv.proto.KVRangeId;
import org.apache.bifromq.basekv.raft.proto.ClusterConfig;
import org.apache.bifromq.basekv.raft.proto.RaftNodeSyncState;
import org.apache.bifromq.basekv.store.proto.KVRangeROReply;
import org.apache.bifromq.basekv.store.proto.KVRangeRORequest;
import org.apache.bifromq.basekv.store.proto.ROCoProcOutput;
import org.apache.bifromq.basekv.store.proto.ReplyCode;
import org.apache.bifromq.basekv.utils.BoundaryUtil;
import org.apache.bifromq.baserpc.client.exception.ServerNotFoundException;
import org.apache.bifromq.basescheduler.ICallTask;
import org.apache.bifromq.plugin.settingprovider.ISettingProvider;
import org.apache.bifromq.plugin.settingprovider.Setting;
import org.apache.bifromq.retain.rpc.proto.BatchMatchReply;
import org.apache.bifromq.retain.rpc.proto.MatchReply;
import org.apache.bifromq.retain.rpc.proto.MatchResult;
import org.apache.bifromq.retain.rpc.proto.MatchResultPack;
import org.apache.bifromq.retain.rpc.proto.RetainServiceROCoProcOutput;
import org.apache.bifromq.type.TopicMessage;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BatchMatchCallTest {
    private static final String TENANT = "tenantA";
    private static final String LEADER = "leader";
    private static final String FOLLOWER = "follower";
    private static final TopicMessage MESSAGE = TopicMessage.newBuilder().setTopic("a/b").build();

    private IBaseKVStoreClient client;
    private ISettingProvider settingProvider;
    private NavigableMap<Boundary, KVRangeSetting> router;

    @BeforeMethod
    public void setup() {
        client = mock(IBaseKVStoreClient.class);
        settingProvider = mock(ISettingProvider.class);
        when(settingProvider.provide(eq(Setting.RetainMessageMatchLimit), eq(TENANT))).thenReturn(10);
        router = new TreeMap<>(BoundaryUtil::compare);
        when(client.latestEffectiveRouter()).thenReturn(router);
    }

    @Test
    public void matchIsLinearizedAtLeader() {
        addRange(1, FULL_BOUNDARY);
        when(client.linearizedQuery(eq(LEADER), any())).thenAnswer(invocation -> reply(invocation.getArgument(1)));

        for (String topicFilter : new String[] {"a/b", "a/+", "a/#", "#"}) {
            MatchRetainedResult result = match(topicFilter);
            assertEquals(result.result(), MatchReply.Result.OK);
            assertEquals(result.retainMessages(), List.of(MESSAGE));
        }
        verify(client, never()).linearizedQuery(eq(FOLLOWER), any());
        verify(client, never()).query(anyString(), any());
    }

    @Test
    public void anyReplicaIsAskedWhenLeaderCannotAnswer() {
        addRange(1, FULL_BOUNDARY);
        when(client.query(eq(FOLLOWER), any())).thenAnswer(invocation -> reply(invocation.getArgument(1)));
        when(client.linearizedQuery(eq(LEADER), any())).thenReturn(
            CompletableFuture.failedFuture(new ServerNotFoundException("gone")),
            CompletableFuture.completedFuture(KVRangeROReply.newBuilder().setCode(ReplyCode.TryLater).build()),
            // no answer
            new CompletableFuture<>());
        for (int i = 0; i < 3; i++) {
            assertEquals(match("a/b").retainMessages(), List.of(MESSAGE));
        }
        verify(client, times(3)).query(eq(FOLLOWER), any());
    }

    @Test
    public void tryLaterWhenRangeHasNoLeader() {
        // only ranges having a leader are in the router: first none has, then the last of three has none
        for (int i = 0; i < 2; i++) {
            for (String topicFilter : new String[] {"a/b", "a/+", "a/#", "#"}) {
                assertEquals(match(topicFilter).result(), MatchReply.Result.TRY_LATER);
            }
            router.clear();
            addRange(1, Boundary.newBuilder().setEndKey(ByteString.copyFromUtf8("g")).build());
            addRange(2, Boundary.newBuilder().setStartKey(ByteString.copyFromUtf8("g"))
                .setEndKey(ByteString.copyFromUtf8("m")).build());
        }
        verify(client, never()).linearizedQuery(anyString(), any());
        verify(client, never()).query(anyString(), any());
    }

    @SuppressWarnings("unchecked")
    private MatchRetainedResult match(String topicFilter) {
        MatchCallBatcherKey batcherKey = new MatchCallBatcherKey(TENANT, 0);
        BatchMatchCall call = new BatchMatchCall(batcherKey, client, settingProvider);
        ICallTask<MatchRetainedRequest, MatchRetainedResult, MatchCallBatcherKey> task = mock(ICallTask.class);
        CompletableFuture<MatchRetainedResult> promise = new CompletableFuture<>();
        when(task.call()).thenReturn(new MatchRetainedRequest(TENANT, topicFilter, 10));
        when(task.resultPromise()).thenReturn(promise);
        call.add(task);
        call.execute().join();
        assertTrue(promise.isDone());
        return promise.join();
    }

    private CompletableFuture<KVRangeROReply> reply(KVRangeRORequest request) {
        MatchResultPack.Builder pack = MatchResultPack.newBuilder();
        request.getRoCoProc().getRetainService().getBatchMatch().getMatchParamsMap().get(TENANT).getTopicFiltersMap()
            .keySet().forEach(filter -> pack.putResults(filter, MatchResult.newBuilder().addMessages(MESSAGE).build()));
        return CompletableFuture.completedFuture(KVRangeROReply.newBuilder()
            .setCode(ReplyCode.Ok)
            .setRoCoProcResult(ROCoProcOutput.newBuilder()
                .setRetainService(RetainServiceROCoProcOutput.newBuilder()
                    .setBatchMatch(BatchMatchReply.newBuilder().putResultPack(TENANT, pack.build()).build())
                    .build())
                .build())
            .build());
    }

    private void addRange(long id, Boundary boundary) {
        KVRangeDescriptor descriptor = KVRangeDescriptor.newBuilder()
            .setId(KVRangeId.newBuilder().setId(id).build())
            .setVer(1)
            .setBoundary(boundary)
            .setConfig(ClusterConfig.newBuilder().addVoters(LEADER).addVoters(FOLLOWER).build())
            .putSyncState(FOLLOWER, RaftNodeSyncState.Replicating)
            .setReadyForQuery(true)
            .build();
        // the follower is the only replica marked as query ready
        router.put(boundary, new KVRangeSetting("cluster", LEADER, Map.of(LEADER, descriptor, FOLLOWER, descriptor)));
    }
}
