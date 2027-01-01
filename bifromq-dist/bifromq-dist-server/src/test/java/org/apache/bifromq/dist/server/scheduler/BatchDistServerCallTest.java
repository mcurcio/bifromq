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

package org.apache.bifromq.dist.server.scheduler;

import static org.apache.bifromq.basekv.utils.BoundaryUtil.FULL_BOUNDARY;
import static org.apache.bifromq.basekv.utils.BoundaryUtil.toBoundary;
import static org.apache.bifromq.dist.worker.schema.KVSchemaUtil.tenantRouteStartKey;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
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
import org.apache.bifromq.dist.rpc.proto.BatchDistReply;
import org.apache.bifromq.dist.rpc.proto.DistServiceROCoProcOutput;
import org.apache.bifromq.dist.rpc.proto.Fact;
import org.apache.bifromq.dist.rpc.proto.TopicFanout;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.Message;
import org.apache.bifromq.type.PublisherMessagePack;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BatchDistServerCallTest {
    private static final String TENANT = "tenantA";
    private static final String TOPIC = "a/b";
    private static final String LEADER = "leader";
    private static final String FOLLOWER = "follower";
    private static final ByteString SPLIT_KEY = tenantRouteStartKey(TENANT, List.of("m"));

    private IBaseKVStoreClient client;
    private NavigableMap<Boundary, KVRangeSetting> router;
    private TenantRangeLookupCache rangeLookupCache;

    @BeforeMethod
    public void setup() {
        client = mock(IBaseKVStoreClient.class);
        router = new TreeMap<>(BoundaryUtil::compare);
        when(client.latestEffectiveRouter()).thenReturn(router);
        rangeLookupCache = new TenantRangeLookupCache(TENANT, Duration.ofMinutes(1), 100);
    }

    @Test
    public void retainedIsDistAfterReplicaCaughtUp() {
        addRange(1, toBoundary(null, SPLIT_KEY));
        addRange(2, toBoundary(SPLIT_KEY, null));
        CompletableFuture<KVRangeROReply> caughtUp = new CompletableFuture<>();
        when(client.linearizedQuery(eq(FOLLOWER), any(), anyString())).thenReturn(caughtUp);
        when(client.query(eq(FOLLOWER), any(), anyString())).thenReturn(fanout(1), fanout(2));

        CompletableFuture<Integer> dist = dist(true);
        ArgumentCaptor<KVRangeRORequest> request = ArgumentCaptor.forClass(KVRangeRORequest.class);
        verify(client, times(2)).linearizedQuery(eq(FOLLOWER), request.capture(), anyString());
        // a key outside the range is refused by the store
        assertEquals(request.getAllValues().stream().map(KVRangeRORequest::getExistKey).collect(Collectors.toSet()),
            Set.of(ByteString.EMPTY, SPLIT_KEY));
        verify(client, never()).query(anyString(), any(), anyString());
        assertFalse(dist.isDone());

        caughtUp.complete(KVRangeROReply.newBuilder().setCode(ReplyCode.Ok).build());
        assertEquals(dist.join(), 3);
    }

    @Test
    public void retainedIsDistWhenReplicaCannotCatchUp() {
        addRange(1, FULL_BOUNDARY);
        when(client.query(eq(FOLLOWER), any(), anyString())).thenReturn(fanout(3));
        when(client.linearizedQuery(eq(FOLLOWER), any(), anyString())).thenReturn(
            CompletableFuture.failedFuture(new ServerNotFoundException("gone")),
            CompletableFuture.completedFuture(KVRangeROReply.newBuilder().setCode(ReplyCode.TryLater).build()),
            // no answer
            new CompletableFuture<>());
        for (int i = 0; i < 3; i++) {
            assertEquals(dist(true).orTimeout(5, TimeUnit.SECONDS).join(), 3);
        }
    }

    @Test
    public void factRulesOutRangeForOrdinaryMessageOnly() {
        // the fact doesn't cover the route just added
        addRange(1, FULL_BOUNDARY, Fact.getDefaultInstance());
        when(client.linearizedQuery(eq(FOLLOWER), any(), anyString())).thenReturn(fanout(0));
        when(client.query(eq(FOLLOWER), any(), anyString())).thenReturn(fanout(3));

        assertEquals(dist(false).join(), 0);
        verify(client, never()).query(anyString(), any(), anyString());
        assertEquals(dist(true).join(), 3);
    }

    @Test
    public void ordinaryMessageDoesNotWait() {
        addRange(1, FULL_BOUNDARY);
        CompletableFuture<KVRangeROReply> caughtUp = new CompletableFuture<>();
        when(client.linearizedQuery(eq(FOLLOWER), any(), anyString())).thenReturn(caughtUp);
        when(client.query(eq(FOLLOWER), any(), anyString())).thenReturn(fanout(3));

        BatchDistServerCall call = newCall();
        CompletableFuture<Integer> ordinary = add(call, false);
        CompletableFuture<Integer> retained = add(call, true);
        call.execute();
        assertEquals(ordinary.join(), 3);
        assertFalse(retained.isDone());
        caughtUp.complete(KVRangeROReply.newBuilder().setCode(ReplyCode.Ok).build());
        assertEquals(retained.join(), 3);
    }

    private CompletableFuture<Integer> dist(boolean retain) {
        BatchDistServerCall call = newCall();
        CompletableFuture<Integer> result = add(call, retain);
        call.execute();
        call.reset(false);
        return result;
    }

    private BatchDistServerCall newCall() {
        return new BatchDistServerCall(client, new DistServerCallBatcherKey(TENANT, 0), rangeLookupCache);
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Integer> add(BatchDistServerCall call, boolean retain) {
        ICallTask<TenantPubRequest, Map<String, Integer>, DistServerCallBatcherKey> task = mock(ICallTask.class);
        CompletableFuture<Map<String, Integer>> promise = new CompletableFuture<>();
        when(task.call()).thenReturn(new TenantPubRequest(TENANT, List.of(PublisherMessagePack.newBuilder()
            .setPublisher(ClientInfo.newBuilder().setTenantId(TENANT).build())
            .addMessagePack(PublisherMessagePack.TopicPack.newBuilder()
                .setTopic(TOPIC)
                .addMessage(Message.newBuilder().setIsRetain(retain).build())
                .build())
            .build()), 0));
        when(task.resultPromise()).thenReturn(promise);
        call.add(task);
        return promise.thenApply(fanouts -> fanouts.get(TOPIC));
    }

    private CompletableFuture<KVRangeROReply> fanout(int count) {
        return CompletableFuture.completedFuture(KVRangeROReply.newBuilder()
            .setCode(ReplyCode.Ok)
            .setRoCoProcResult(ROCoProcOutput.newBuilder()
                .setDistService(DistServiceROCoProcOutput.newBuilder()
                    .setBatchDist(BatchDistReply.newBuilder()
                        .putResult(TENANT, TopicFanout.newBuilder().putFanout(TOPIC, count).build())
                        .build())
                    .build())
                .build())
            .build());
    }

    private void addRange(long id, Boundary boundary) {
        addRange(id, boundary, null);
    }

    private void addRange(long id, Boundary boundary, Fact fact) {
        KVRangeDescriptor.Builder builder = KVRangeDescriptor.newBuilder()
            .setId(KVRangeId.newBuilder().setId(id).build())
            .setVer(1)
            .setBoundary(boundary)
            .setConfig(ClusterConfig.newBuilder().addVoters(LEADER).addVoters(FOLLOWER).build())
            .putSyncState(FOLLOWER, RaftNodeSyncState.Replicating)
            .setReadyForQuery(true);
        if (fact != null) {
            builder.setFact(Any.pack(fact));
        }
        KVRangeDescriptor descriptor = builder.build();
        // the follower is the only replica marked as query ready
        router.put(boundary, new KVRangeSetting("cluster", LEADER, Map.of(LEADER, descriptor, FOLLOWER, descriptor)));
    }
}
