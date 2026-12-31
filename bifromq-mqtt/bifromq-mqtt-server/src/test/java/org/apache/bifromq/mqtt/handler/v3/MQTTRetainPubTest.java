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

package org.apache.bifromq.mqtt.handler.v3;


import static org.apache.bifromq.plugin.eventcollector.EventType.CLIENT_CONNECTED;
import static org.apache.bifromq.plugin.eventcollector.EventType.MQTT_SESSION_START;
import static org.apache.bifromq.plugin.eventcollector.EventType.MSG_RETAINED;
import static org.apache.bifromq.plugin.eventcollector.EventType.MSG_RETAINED_ERROR;
import static org.apache.bifromq.plugin.eventcollector.EventType.PUB_ACKED;
import static org.apache.bifromq.plugin.eventcollector.EventType.PUB_RECED;
import static org.apache.bifromq.plugin.eventcollector.EventType.RETAIN_MSG_CLEARED;
import static org.apache.bifromq.retain.rpc.proto.RetainReply.Result.CLEARED;
import static org.apache.bifromq.retain.rpc.proto.RetainReply.Result.ERROR;
import static org.apache.bifromq.retain.rpc.proto.RetainReply.Result.RETAINED;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import io.netty.handler.codec.mqtt.MqttPublishMessage;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;
import org.apache.bifromq.basehlc.HLC;
import org.apache.bifromq.mqtt.utils.MQTTMessageUtils;
import org.apache.bifromq.retain.rpc.proto.RetainReply;
import org.apache.bifromq.type.ClientInfo;
import org.apache.bifromq.type.Message;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.OngoingStubbing;
import org.testng.annotations.Test;

@Slf4j
public class MQTTRetainPubTest extends BaseMQTTTest {

    @Test
    public void qoS1PubRetain() {
        setupTransientSession();

        mockAuthCheck(true);
        mockDistDist(true);
        mockRetainPipeline(RETAINED);
        MqttPublishMessage publishMessage = MQTTMessageUtils.publishRetainQoS1Message("testTopic", 123);
        channel.writeInbound(publishMessage);
        verifyEvent(MQTT_SESSION_START, CLIENT_CONNECTED, MSG_RETAINED, PUB_ACKED);
    }

    @Test
    public void qoS1PubRetainClear() {
        setupTransientSession();

        mockAuthCheck(true);
        mockDistDist(true);
        mockRetainPipeline(CLEARED);
        MqttPublishMessage publishMessage = MQTTMessageUtils.publishRetainQoS1Message("testTopic", 123);
        channel.writeInbound(publishMessage);
        verifyEvent(MQTT_SESSION_START, CLIENT_CONNECTED, RETAIN_MSG_CLEARED, PUB_ACKED);
    }

    @Test
    public void qoS1PubRetainFailed() {
        setupTransientSession();

        mockAuthCheck(true);
        mockDistDist(true);
        mockRetainPipeline(ERROR);
        MqttPublishMessage publishMessage = MQTTMessageUtils.publishRetainQoS1Message("testTopic", 123);
        channel.writeInbound(publishMessage);
        verifyEvent(MQTT_SESSION_START, CLIENT_CONNECTED, MSG_RETAINED_ERROR, PUB_ACKED);
    }

    @Test
    public void qoS2PubRetainFailed() {
        setupTransientSession();

        mockAuthCheck(true);
        mockDistDist(true);
        mockRetainPipeline(ERROR);
        MqttPublishMessage publishMessage = MQTTMessageUtils.publishRetainQoS2Message("testTopic", 123);
        channel.writeInbound(publishMessage);
        verifyEvent(MQTT_SESSION_START, CLIENT_CONNECTED, MSG_RETAINED_ERROR, PUB_RECED);
    }

    @Test
    public void storedBeforeDist() {
        CompletableFuture<RetainReply> stored = new CompletableFuture<>();
        setupPublisher(stored);
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 1));
        channel.runPendingTasks();
        assertTrue(distributed().isEmpty());

        stored.complete(RetainReply.newBuilder().setResult(RETAINED).build());
        channel.runPendingTasks();
        assertEquals(distributed().size(), 1);
        assertNotNull(channel.readOutbound());
    }

    @Test
    public void distWhenStoreFailsOrDoesNotAnswer() {
        setupPublisher(CompletableFuture.failedFuture(new RuntimeException("broken")), new CompletableFuture<>());
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic1", 1));
        channel.runPendingTasks();
        assertEquals(distributed().size(), 1);

        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic2", 2));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            channel.runPendingTasks();
            assertEquals(distributed().size(), 2);
        });
    }

    @Test
    public void storedAndDistInOrderPerTopic() {
        CompletableFuture<RetainReply> first = new CompletableFuture<>();
        CompletableFuture<RetainReply> second = new CompletableFuture<>();
        setupPublisher(first, second);
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 1));
        channel.writeInbound(MQTTMessageUtils.publishQoS1Message("testTopic", 2));
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 3));
        channel.writeInbound(MQTTMessageUtils.publishQoS1Message("otherTopic", 4));
        channel.runPendingTasks();
        assertEquals(distributed().size(), 1);
        verify(distClient).pub(anyLong(), eq("otherTopic"), any(), any(ClientInfo.class));
        verify(retainClient, times(1)).retain(anyLong(), anyString(), any(), any(), anyInt(), any());

        long turn = HLC.INST.get();
        first.complete(RetainReply.newBuilder().setResult(RETAINED).build());
        channel.runPendingTasks();
        assertEquals(distributed().stream().map(Message::getIsRetain).toList(), List.of(false, true, false));
        verify(retainClient, times(2)).retain(anyLong(), anyString(), any(), any(), anyInt(), any());

        second.complete(RetainReply.newBuilder().setResult(RETAINED).build());
        channel.runPendingTasks();
        List<Message> onTopic = distributed().subList(1, 4);
        assertEquals(onTopic.stream().map(Message::getIsRetain).toList(), List.of(true, false, true));
        // stamped when its turn comes, so newer than what was stored before it
        assertTrue(turn < onTopic.get(1).getTimestamp());
        assertTrue(onTopic.get(1).getTimestamp() < onTopic.get(2).getTimestamp());

        // no turn is left behind
        channel.writeInbound(MQTTMessageUtils.publishQoS1Message("testTopic", 5));
        assertEquals(distributed().size(), 5);
    }

    @Test
    public void hungStoreDelaysEachMessageByBoundedTime() {
        CompletableFuture<RetainReply> hung = new CompletableFuture<>();
        setupPublisher(hung);
        for (int i = 1; i <= 10; i++) {
            channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", i));
        }
        // not one second after another
        await().atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
            channel.runPendingTasks();
            assertEquals(distributed().size(), 10);
        });
        List<Long> timestamps = distributed().stream().map(Message::getTimestamp).toList();
        assertEquals(timestamps, timestamps.stream().sorted().toList());
    }

    @Test
    public void nextIsStoredWithoutWaitingForDistResult() {
        setupPublisher(CompletableFuture.completedFuture(RetainReply.newBuilder().setResult(RETAINED).build()));
        when(distClient.pub(anyLong(), anyString(), any(), any(ClientInfo.class))).thenReturn(new CompletableFuture<>());
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 1));
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 2));
        channel.runPendingTasks();
        assertEquals(distributed().size(), 2);
    }

    @Test
    public void distAfterDisconnect() {
        CompletableFuture<RetainReply> stored = new CompletableFuture<>();
        setupPublisher(stored);
        channel.writeInbound(MQTTMessageUtils.publishRetainQoS1Message("testTopic", 1));
        channel.close();
        channel.runPendingTasks();
        stored.complete(RetainReply.newBuilder().setResult(RETAINED).build());
        channel.runPendingTasks();
        assertEquals(distributed().size(), 1);
    }

    @SafeVarargs
    private void setupPublisher(CompletableFuture<RetainReply>... stored) {
        setupTransientSession();
        mockAuthCheck(true);
        mockDistDist(true);
        OngoingStubbing<CompletableFuture<RetainReply>> stubbing =
            when(retainClient.retain(anyLong(), anyString(), any(), any(), anyInt(), any()));
        for (CompletableFuture<RetainReply> reply : stored) {
            stubbing = stubbing.thenReturn(reply);
        }
    }

    private List<Message> distributed() {
        ArgumentCaptor<Message> messages = ArgumentCaptor.forClass(Message.class);
        verify(distClient, atLeast(0)).pub(anyLong(), anyString(), messages.capture(), any(ClientInfo.class));
        return messages.getAllValues();
    }
}
