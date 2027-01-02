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

package org.apache.bifromq.retain.client;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bifromq.baserpc.client.IRPCClient;
import org.apache.bifromq.retain.rpc.proto.MatchReply;
import org.apache.bifromq.retain.rpc.proto.MatchRequest;
import org.apache.bifromq.retain.rpc.proto.RetainServiceGrpc;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetainClientTest {
    private static final MatchRequest REQUEST = MatchRequest.newBuilder().setReqId(1).setTenantId("tenant").build();
    private IRPCClient rpcClient;
    private RetainClient retainClient;

    @BeforeMethod
    public void setup() {
        rpcClient = mock(IRPCClient.class);
        retainClient = new RetainClient(rpcClient);
    }

    @Test
    public void matchWaitsForLeader() throws Exception {
        answer(reply(MatchReply.Result.TRY_LATER), CompletableFuture.failedFuture(new RuntimeException("server gone")),
            reply(MatchReply.Result.OK));
        assertEquals(retainClient.match(REQUEST).get(20, TimeUnit.SECONDS).getResult(), MatchReply.Result.OK);
        verifyAttempts(3);
    }

    @Test
    public void matchDoesNotRepeatPartialDelivery() throws Exception {
        answer(reply(MatchReply.Result.ERROR));
        assertEquals(retainClient.match(REQUEST).get(10, TimeUnit.SECONDS).getResult(), MatchReply.Result.ERROR);
        verifyAttempts(1);
    }

    @SafeVarargs
    private void answer(CompletableFuture<MatchReply> first, CompletableFuture<MatchReply>... next) {
        when(rpcClient.invoke(eq("tenant"), isNull(), any(MatchRequest.class), eq(RetainServiceGrpc.getMatchMethod())))
            .thenReturn(first, next);
    }

    private void verifyAttempts(int attempts) {
        verify(rpcClient, times(attempts))
            .invoke(eq("tenant"), isNull(), any(MatchRequest.class), eq(RetainServiceGrpc.getMatchMethod()));
    }

    private static CompletableFuture<MatchReply> reply(MatchReply.Result result) {
        return CompletableFuture.completedFuture(MatchReply.newBuilder().setResult(result).build());
    }
}
