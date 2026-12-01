/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package org.apache.flink.runtime.io.network.partition.consumer;

import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriter;
import org.apache.flink.runtime.io.network.ConnectionID;
import org.apache.flink.runtime.io.network.ConnectionManager;
import org.apache.flink.runtime.io.network.metrics.InputChannelMetrics;
import org.apache.flink.runtime.io.network.partition.ResultPartitionID;
import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OmniRemoteInputChannelTest {
    private OmniRemoteInputChannel channel(SingleInputGate gate) {
        return new OmniRemoteInputChannel(gate, 0, new ResultPartitionID(), 0,
                mock(ConnectionID.class), mock(ConnectionManager.class), 0, 0, 0,
                mock(Counter.class), mock(Counter.class), mock(ChannelStateWriter.class));
    }

    @Test
    void ordinaryJavaConsumersKeepGateNotifications() {
        SingleInputGate gate = mock(SingleInputGate.class, RETURNS_DEEP_STUBS);
        OmniRemoteInputChannel channel = channel(gate);
        channel.notifyChannelNonEmpty();
        channel.notifyPriorityEvent(7);
        verify(gate).notifyChannelNonEmpty(channel);
        verify(gate).notifyPriorityEvent(channel, 7);
    }

    @Test
    void nativeConsumerReceivesDataPriorityAndErrorNotifications() {
        SingleInputGate gate = mock(SingleInputGate.class, RETURNS_DEEP_STUBS);
        OmniRemoteInputChannel channel = channel(gate);
        AtomicInteger notifications = new AtomicInteger();
        channel.setDataAvailableListener(notifications::incrementAndGet);
        assertEquals(1, notifications.get());
        channel.notifyChannelNonEmpty();
        channel.notifyPriorityEvent(7);
        channel.onError(new IOException("network failure"));
        assertEquals(4, notifications.get());
        verify(gate, never()).notifyChannelNonEmpty(channel);
        verify(gate, never()).notifyPriorityEvent(channel, 7);
        channel.setDataAvailableListener(null);
        channel.notifyChannelNonEmpty();
        assertEquals(4, notifications.get());
        verify(gate).notifyChannelNonEmpty(channel);
    }

    @Test
    void directNativeConsumptionChecksAsynchronousChannelErrors() {
        OmniRemoteInputChannel channel = channel(mock(SingleInputGate.class, RETURNS_DEEP_STUBS));
        IOException failure = new IOException("connection lost");
        channel.onError(failure);
        assertSame(failure, assertThrows(IOException.class, channel::getNextBuffer));
    }

    @Test
    void recoveryConversionCreatesNotifyingChannel() throws IOException {
        SingleInputGate gate = mock(SingleInputGate.class, RETURNS_DEEP_STUBS);
        RemoteRecoveredInputChannel recovered = new RemoteRecoveredInputChannel(gate, 0,
                new ResultPartitionID(), 0, mock(ConnectionID.class), mock(ConnectionManager.class),
                0, 0, 0, mock(InputChannelMetrics.class, RETURNS_DEEP_STUBS));
        recovered.setChannelStateWriter(mock(ChannelStateWriter.class));
        assertInstanceOf(OmniRemoteInputChannel.class, recovered.toInputChannelInternal());
    }
}
