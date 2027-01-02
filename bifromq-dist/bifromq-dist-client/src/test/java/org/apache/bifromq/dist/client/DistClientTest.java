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

package org.apache.bifromq.dist.client;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bifromq.baserpc.client.IRPCClient;
import org.apache.bifromq.dist.rpc.proto.DistServiceGrpc;
import org.apache.bifromq.dist.rpc.proto.MatchReply;
import org.apache.bifromq.dist.rpc.proto.MatchRequest;
import org.apache.bifromq.util.TopicUtil;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DistClientTest {
    private IRPCClient rpcClient;
    private DistClient distClient;

    @BeforeMethod
    public void setup() {
        rpcClient = mock(IRPCClient.class);
        distClient = new DistClient(rpcClient);
    }

    @Test
    public void addRouteWaitsForLeader() throws Exception {
        answer(reply(MatchReply.Result.TRY_LATER), reply(MatchReply.Result.OK));
        assertEquals(addRoute().get(10, TimeUnit.SECONDS), MatchResult.OK);
        verifyAttempts(2);
    }

    @Test
    public void addRouteRetriesWhenServerFailsOrIsGone() throws Exception {
        answer(reply(MatchReply.Result.ERROR), CompletableFuture.failedFuture(new RuntimeException("server is gone")),
            reply(MatchReply.Result.OK));
        assertEquals(addRoute().get(20, TimeUnit.SECONDS), MatchResult.OK);
        verifyAttempts(3);
    }

    @Test
    public void addRouteDoesNotRetryRefusal() throws Exception {
        answer(reply(MatchReply.Result.EXCEED_LIMIT));
        assertEquals(addRoute().get(10, TimeUnit.SECONDS), MatchResult.EXCEED_LIMIT);
        answer(reply(MatchReply.Result.BACK_PRESSURE_REJECTED));
        assertEquals(addRoute().get(10, TimeUnit.SECONDS), MatchResult.BACK_PRESSURE_REJECTED);
        verifyAttempts(2);
    }

    @Test
    public void addRouteStopsRetryingWhenClosed() throws Exception {
        answer(reply(MatchReply.Result.TRY_LATER));
        CompletableFuture<MatchResult> result = addRoute();
        assertFalse(result.isDone());
        distClient.close();
        assertEquals(result.get(10, TimeUnit.SECONDS), MatchResult.TRY_LATER);
        verifyAttempts(2);
    }

    @Test
    public void cancellingOneCallerDoesNotStopTheRetry() throws Exception {
        answer(reply(MatchReply.Result.TRY_LATER), reply(MatchReply.Result.OK));
        CompletableFuture<MatchResult> result = addRoute();
        result.thenApply(r -> r).cancel(true);
        assertEquals(result.get(10, TimeUnit.SECONDS), MatchResult.OK);
    }

    private CompletableFuture<MatchResult> addRoute() {
        return distClient.addRoute(1, "tenant", TopicUtil.from("a/b"), "receiver", "deliverer", 0, 1);
    }

    @SafeVarargs
    private void answer(CompletableFuture<MatchReply> first, CompletableFuture<MatchReply>... next) {
        when(rpcClient.invoke(eq("tenant"), isNull(), any(MatchRequest.class), eq(DistServiceGrpc.getMatchMethod())))
            .thenReturn(first, next);
    }

    private void verifyAttempts(int attempts) {
        verify(rpcClient, times(attempts))
            .invoke(eq("tenant"), isNull(), any(MatchRequest.class), eq(DistServiceGrpc.getMatchMethod()));
    }

    private static CompletableFuture<MatchReply> reply(MatchReply.Result result) {
        return CompletableFuture.completedFuture(MatchReply.newBuilder().setResult(result).build());
    }
}
