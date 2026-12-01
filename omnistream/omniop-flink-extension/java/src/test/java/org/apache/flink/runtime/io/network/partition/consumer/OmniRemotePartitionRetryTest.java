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

import org.apache.flink.core.memory.MemorySegmentProvider;
import org.apache.flink.runtime.deployment.SubpartitionIndexRange;
import org.apache.flink.runtime.io.network.buffer.BufferPool;
import org.apache.flink.runtime.io.network.partition.PartitionProducerStateProvider;
import org.apache.flink.runtime.io.network.partition.ResultPartitionID;
import org.apache.flink.runtime.io.network.partition.ResultPartitionType;
import org.apache.flink.runtime.jobgraph.IntermediateDataSetID;
import org.apache.flink.runtime.throughput.ThroughputCalculator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

class OmniRemotePartitionRetryTest {
    private SingleInputGate gate() {
        return new SingleInputGate("remote-partition-retry-test", 0,
                new IntermediateDataSetID(), ResultPartitionType.PIPELINED_BOUNDED,
                new SubpartitionIndexRange(0, 0), 1,
                mock(PartitionProducerStateProvider.class), () -> mock(BufferPool.class),
                null, mock(MemorySegmentProvider.class), 32768,
                mock(ThroughputCalculator.class), null);
    }

    private ResultPartitionID install(SingleInputGate gate, RemoteInputChannel channel) {
        ResultPartitionID partition = new ResultPartitionID();
        when(channel.getPartitionId()).thenReturn(partition);
        when(channel.getConsumedSubpartitionIndex()).thenReturn(0);
        gate.setInputChannels(channel);
        return partition;
    }

    @Test
    void omniSubclassIsRetriedByTheRealInputGate() throws Exception {
        SingleInputGate gate = gate();
        OmniRemoteInputChannel channel = mock(OmniRemoteInputChannel.class);
        ResultPartitionID partition = install(gate, channel);
        try {
            // The original exact-class comparison throws before reaching the retry method.
            assertDoesNotThrow(() -> gate.retriggerPartitionRequest(partition.getPartitionId(), 0));
            verify(channel).retriggerSubpartitionRequest();
        } finally {
            gate.close();
        }
    }

    @Test
    void originalRemoteChannelKeepsItsRetryRoute() throws Exception {
        SingleInputGate gate = gate();
        RemoteInputChannel channel = mock(RemoteInputChannel.class);
        ResultPartitionID partition = install(gate, channel);
        try {
            gate.retriggerPartitionRequest(partition.getPartitionId(), 0);
            verify(channel).retriggerSubpartitionRequest();
        } finally {
            gate.close();
        }
    }
}
