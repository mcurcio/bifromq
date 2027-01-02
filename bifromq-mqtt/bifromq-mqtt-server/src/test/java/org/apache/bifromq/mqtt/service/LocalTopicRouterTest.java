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

package org.apache.bifromq.mqtt.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

import org.apache.bifromq.dist.client.IDistClient;
import org.apache.bifromq.dist.client.MatchResult;
import org.apache.bifromq.dist.client.UnmatchResult;
import org.apache.bifromq.mqtt.MockableTest;
import org.apache.bifromq.sysprops.props.DeliverersPerMqttServer;
import org.apache.bifromq.type.MatchInfo;
import org.apache.bifromq.util.TopicUtil;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LocalTopicRouterTest extends MockableTest {
    static final int TOPIC_FILTER_BUCKET_NUM = DeliverersPerMqttServer.INSTANCE.get();

    private final String serverId = "serverId";

    @Mock
    private IDistClient distClient;
    private LocalTopicRouter router;

    @BeforeMethod(alwaysRun = true)
    public void setup(Method method) {
        super.setup(method);
        router = new LocalTopicRouter(serverId, distClient);
    }

    @Test
    public void addRoutes() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(new CompletableFuture<>());
        for (int i = 0; i < 10 * TOPIC_FILTER_BUCKET_NUM; i++) {
            String channelId = "channelId" + i;
            long reqId = System.nanoTime();
            router.addTopicRoute(reqId, tenantId, topicFilter, 1, channelId);
        }
        verify(distClient, atMost(TOPIC_FILTER_BUCKET_NUM)).addRoute(
            anyLong(),
            eq(tenantId),
            eq(TopicUtil.from(topicFilter)),
            argThat(receiverId -> !ILocalDistService.isGlobal(receiverId)),
            anyString(),
            eq(0),
            anyLong());
    }

    @Test
    public void removeRoutes() {
        String topicFilter = "topicFilter";
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(new CompletableFuture<>());
        String tenantId = "tenantId";
        List<String> sessions = new ArrayList<>();
        for (int i = 0; i < 10 * TOPIC_FILTER_BUCKET_NUM; i++) {
            String channelId = "channelId" + i;
            sessions.add(channelId);
            long reqId = System.nanoTime();
            router.addTopicRoute(reqId, tenantId, topicFilter, 1L, channelId);
        }
        for (String channelId : sessions) {
            long reqId = System.nanoTime();
            router.removeTopicRoute(reqId, tenantId, topicFilter, 1L, channelId);
        }
        verify(distClient, atMost(TOPIC_FILTER_BUCKET_NUM)).removeRoute(
            anyLong(),
            eq(tenantId),
            eq(TopicUtil.from(topicFilter)),
            argThat(receiverId -> !ILocalDistService.isGlobal(receiverId)),
            anyString(),
            eq(0),
            anyLong());
    }

    @Test
    public void addSameRoute() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        String channelId = "channelId";
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(new CompletableFuture<>());

        router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 2L, channelId);

        verify(distClient).addRoute(
            anyLong(),
            eq(tenantId),
            eq(TopicUtil.from(topicFilter)),
            argThat(receiverId -> !ILocalDistService.isGlobal(receiverId)),
            anyString(),
            eq(0),
            anyLong());
    }

    @Test
    public void distClientMatchError() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        CompletableFuture<MatchResult> matchFuture = new CompletableFuture<>();
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(matchFuture);
        List<CompletableFuture<MatchResult>> matchFutures = new ArrayList<>();
        for (int i = 0; i < 10 * TOPIC_FILTER_BUCKET_NUM; i++) {
            String channelId = "channelId" + i;
            matchFutures.add(router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId));
        }
        matchFuture.complete(MatchResult.ERROR);
        for (CompletableFuture<MatchResult> future : matchFutures) {
            assertEquals(future.join(), MatchResult.ERROR);
        }
    }

    @Test
    public void distClientMatchException() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        CompletableFuture<MatchResult> matchFuture = new CompletableFuture<>();
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(matchFuture);
        List<CompletableFuture<MatchResult>> matchFutures = new ArrayList<>();
        for (int i = 0; i < 10 * TOPIC_FILTER_BUCKET_NUM; i++) {
            String channelId = "channelId" + i;
            matchFutures.add(router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId));
        }
        matchFuture.completeExceptionally(new RuntimeException("match failed"));
        for (CompletableFuture<MatchResult> future : matchFutures) {
            assertEquals(future.join(), MatchResult.ERROR);
        }
    }

    @Test
    public void distClientMatchOK() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        CompletableFuture<MatchResult> matchFuture = new CompletableFuture<>();
        when(distClient
            .addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(matchFuture);
        List<CompletableFuture<MatchResult>> matchFutures = new ArrayList<>();
        for (int i = 0; i < 10 * TOPIC_FILTER_BUCKET_NUM; i++) {
            String channelId = "channelId" + i;
            matchFutures.add(router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId));
        }
        matchFuture.complete(MatchResult.OK);
        for (CompletableFuture<MatchResult> future : matchFutures) {
            assertEquals(future.join(), MatchResult.OK);
        }
    }

    @Test
    public void removeNotExistRoute() {
        String tenantId = "tenantId";
        String topicFilter = "topicFilter";
        String channelId = "channelId";
        UnmatchResult result = router.removeTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId).join();
        assertEquals(result, UnmatchResult.OK);
    }

    @Test
    public void distClientUnmatchError() {
        String topicFilter = "topicFilter";
        String tenantId = "tenantId";
        String channelId = "channelId";
        ArgumentCaptor<String> receiverIdCaptor = ArgumentCaptor.forClass(String.class);
        when(distClient
            .addRoute(anyLong(), anyString(), any(), receiverIdCaptor.capture(), anyString(), anyInt(),
                anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.OK));
        router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        String receiverId = receiverIdCaptor.getValue();

        when(distClient.removeRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(),
            anyLong()))
            .thenReturn(CompletableFuture.completedFuture(UnmatchResult.ERROR));
        CompletableFuture<UnmatchResult> result =
            router.removeTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        assertEquals(result.join(), UnmatchResult.ERROR);

        Optional<CompletableFuture<? extends ILocalTopicRouter.ILocalRoutes>> localRoutes =
            router.getTopicRoutes(tenantId, MatchInfo.newBuilder()
                .setReceiverId(receiverId)
                .setMatcher(TopicUtil.from(topicFilter))
                .build());
        assertFalse(localRoutes.isPresent());
    }

    @Test
    public void distClientUnmatchException() {
        String topicFilter = "topicFilter";
        String tenantId = "tenantId";
        String channelId = "channelId";
        ArgumentCaptor<String> receiverIdCaptor = ArgumentCaptor.forClass(String.class);
        when(distClient.addRoute(anyLong(), anyString(), any(), receiverIdCaptor.capture(), anyString(),
            anyInt(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.OK));
        router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        String receiverId = receiverIdCaptor.getValue();
        when(distClient.removeRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(),
            anyLong()))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("unmatch failed")));

        CompletableFuture<UnmatchResult> result =
            router.removeTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        assertEquals(result.join(), UnmatchResult.ERROR);
        Optional<CompletableFuture<? extends ILocalTopicRouter.ILocalRoutes>> localRoutes =
            router.getTopicRoutes(tenantId, MatchInfo.newBuilder()
                .setReceiverId(receiverId)
                .setMatcher(TopicUtil.from(topicFilter))
                .build());
        assertFalse(localRoutes.isPresent());
    }

    @Test
    public void distClientUnmatchOK() {
        String topicFilter = "topicFilter";
        String tenantId = "tenantId";
        String channelId = "channelId";
        ArgumentCaptor<String> receiverIdCaptor = ArgumentCaptor.forClass(String.class);
        when(distClient.addRoute(anyLong(), anyString(), any(), receiverIdCaptor.capture(), anyString(),
            anyInt(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.OK));
        router.addTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        String receiverId = receiverIdCaptor.getValue();
        when(distClient.removeRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(),
            anyLong()))
            .thenReturn(CompletableFuture.completedFuture(UnmatchResult.OK));

        CompletableFuture<UnmatchResult> result =
            router.removeTopicRoute(System.nanoTime(), tenantId, topicFilter, 1L, channelId);
        assertEquals(result.join(), UnmatchResult.OK);
        Optional<CompletableFuture<? extends ILocalTopicRouter.ILocalRoutes>> localRoutes =
            router.getTopicRoutes(tenantId, MatchInfo.newBuilder()
                .setReceiverId(receiverId)
                .setMatcher(TopicUtil.from(topicFilter))
                .build());
        assertFalse(localRoutes.isPresent());
    }

    @Test
    public void addWhileLastRouteIsBeingRemoved() {
        addWhileRemoving(removal -> removal.complete(UnmatchResult.OK), UnmatchResult.OK);
    }

    @Test
    public void addWhileLastRouteIsBeingRemovedAndRemovalFails() {
        addWhileRemoving(removal -> removal.completeExceptionally(new RuntimeException("unmatch failed")),
            UnmatchResult.ERROR);
    }

    private void addWhileRemoving(Consumer<CompletableFuture<UnmatchResult>> endRemoval, UnmatchResult expected) {
        String topicFilter = "topicFilter";
        String tenantId = "tenantId";
        // the same bucket for all three
        String leaving = "0";
        String arriving1 = null;
        String arriving2 = null;
        for (int i = 1, found = 0; found < 2; i++) {
            String id = "c" + i;
            if (Math.floorMod(id.hashCode(), TOPIC_FILTER_BUCKET_NUM)
                == Math.floorMod(leaving.hashCode(), TOPIC_FILTER_BUCKET_NUM)) {
                if (found++ == 0) {
                    arriving1 = id;
                } else {
                    arriving2 = id;
                }
            }
        }
        ArgumentCaptor<String> receiverIds = ArgumentCaptor.forClass(String.class);
        CompletableFuture<MatchResult> secondRoute = new CompletableFuture<>();
        when(distClient.addRoute(anyLong(), anyString(), any(), receiverIds.capture(), anyString(), anyInt(),
            anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.OK))
            .thenReturn(secondRoute);
        CompletableFuture<UnmatchResult> removal = new CompletableFuture<>();
        when(distClient.removeRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(removal)
            .thenReturn(CompletableFuture.completedFuture(UnmatchResult.OK));

        assertEquals(router.addTopicRoute(1, tenantId, topicFilter, 1L, leaving).join(), MatchResult.OK);
        CompletableFuture<UnmatchResult> left = router.removeTopicRoute(2, tenantId, topicFilter, 1L, leaving);
        CompletableFuture<MatchResult> added1 = router.addTopicRoute(3, tenantId, topicFilter, 1L, arriving1);
        CompletableFuture<MatchResult> added2 = router.addTopicRoute(4, tenantId, topicFilter, 1L, arriving2);
        // the new route is not asked for before the old one is gone
        assertEquals(receiverIds.getAllValues().size(), 1);

        endRemoval.accept(removal);
        assertEquals(left.join(), expected);
        assertFalse(added1.isDone());
        secondRoute.complete(MatchResult.OK);
        assertEquals(added1.join(), MatchResult.OK);
        assertEquals(added2.join(), MatchResult.OK);

        // both share one new route, which has its own receiver
        assertEquals(receiverIds.getAllValues().size(), 2);
        String receiverId = receiverIds.getAllValues().get(1);
        assertNotEquals(receiverId, receiverIds.getAllValues().get(0));
        MatchInfo matchInfo = MatchInfo.newBuilder()
            .setReceiverId(receiverId)
            .setMatcher(TopicUtil.from(topicFilter))
            .build();
        ILocalTopicRouter.ILocalRoutes routes = router.getTopicRoutes(tenantId, matchInfo).orElseThrow().join();
        assertEquals(routes.localReceiverId(), receiverId);
        assertEquals(routes.routesInfo().keySet(), Set.of(arriving1, arriving2));

        // and it goes away with the last of them
        router.removeTopicRoute(5, tenantId, topicFilter, 1L, arriving1).join();
        assertTrue(router.getTopicRoutes(tenantId, matchInfo).isPresent());
        router.removeTopicRoute(6, tenantId, topicFilter, 1L, arriving2).join();
        assertFalse(router.getTopicRoutes(tenantId, matchInfo).isPresent());
    }

    @Test
    public void leaveWhileNewRouteIsPending() {
        String topicFilter = "topicFilter";
        String tenantId = "tenantId";
        String channelId = "channelId";
        when(distClient.addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.OK));
        CompletableFuture<UnmatchResult> removal = new CompletableFuture<>();
        ArgumentCaptor<String> removed = ArgumentCaptor.forClass(String.class);
        when(distClient.removeRoute(anyLong(), anyString(), any(), removed.capture(), anyString(), anyInt(),
            anyLong()))
            .thenReturn(removal)
            .thenReturn(CompletableFuture.completedFuture(UnmatchResult.OK));

        router.addTopicRoute(1, tenantId, topicFilter, 1L, channelId).join();
        router.removeTopicRoute(2, tenantId, topicFilter, 1L, channelId);
        CompletableFuture<MatchResult> added = router.addTopicRoute(3, tenantId, topicFilter, 2L, channelId);
        CompletableFuture<UnmatchResult> left = router.removeTopicRoute(4, tenantId, topicFilter, 2L, channelId);
        removal.complete(UnmatchResult.OK);

        assertEquals(added.join(), MatchResult.OK);
        assertEquals(left.join(), UnmatchResult.OK);
        // both routes were removed, and nothing is left behind
        assertEquals(removed.getAllValues().size(), 2);
        assertNotEquals(removed.getAllValues().get(0), removed.getAllValues().get(1));
        assertFalse(router.getTopicRoutes(tenantId, MatchInfo.newBuilder()
            .setReceiverId(removed.getAllValues().get(1))
            .setMatcher(TopicUtil.from(topicFilter))
            .build()).isPresent());
    }

    @Test
    public void manyArriveWhileRouteIsPending() {
        CompletableFuture<MatchResult> pending = new CompletableFuture<>();
        when(distClient.addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(pending);
        List<CompletableFuture<MatchResult>> added = new ArrayList<>();
        for (int i = 0; i < 5000 * TOPIC_FILTER_BUCKET_NUM; i++) {
            added.add(router.addTopicRoute(i, "tenantId", "topicFilter", 1L, "channelId" + i));
        }
        pending.complete(MatchResult.OK);
        CompletableFuture.allOf(added.toArray(CompletableFuture[]::new)).orTimeout(20, TimeUnit.SECONDS).join();
        added.forEach(future -> assertEquals(future.join(), MatchResult.OK));
    }

    @Test
    public void resultOfFailedAddIsKept() {
        when(distClient.addRoute(anyLong(), anyString(), any(), anyString(), anyString(), anyInt(), anyLong()))
            .thenReturn(CompletableFuture.completedFuture(MatchResult.TRY_LATER));
        assertEquals(router.addTopicRoute(1, "tenantId", "topicFilter", 1L, "channelId").join(),
            MatchResult.TRY_LATER);
    }
}
