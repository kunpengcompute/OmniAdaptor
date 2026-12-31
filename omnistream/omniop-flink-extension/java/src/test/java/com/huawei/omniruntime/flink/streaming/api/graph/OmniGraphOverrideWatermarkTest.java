/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package com.huawei.omniruntime.flink.streaming.api.graph;


import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator.OperatorChainInfo;

import org.junit.jupiter.api.Test;

import java.util.AbstractMap;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OmniGraphOverrideWatermarkTest {
    @Test
    void splitsBeforeLateRowsForAllEventTimeOverFrames() {
        for (String frame : new String[] {"RangeUnbounded", "RangeBounded", "RowsUnbounded", "RowsBounded"}) {
            String function = "RowTime" + frame + "PrecedingFunction";
            assertTrue(splits("OverAggregate", "{\"processFunction\":\"" + function + "\",\"rowTimeIdx\":0}"),
                    function);
        }
    }

    @Test
    void processingTimeOverDoesNotRequireSplitting() {
        assertFalse(splits("OverAggregate", "{\"processFunction\":\"ProcTimeUnboundedPrecedingFunction\"}"));
    }

    @Test
    void intervalJoinStillRequiresEventTime() {
        assertTrue(splits("IntervalJoin", "{\"operator\":\"RowTimeIntervalJoin\",\"isEventTime\":true}"));
        assertFalse(splits("IntervalJoin", "{\"operator\":\"RowTimeIntervalJoin\",\"isEventTime\":false}"));
    }

    private static boolean splits(String name, String description) {
        StreamNode node = mock(StreamNode.class);
        when(node.getOperatorName()).thenReturn(name);
        when(node.getOperatorDescription()).thenReturn(description);
        OperatorChainInfo chain = mock(OperatorChainInfo.class);
        when(chain.getAllChainedNodes()).thenReturn(Collections.singletonList(node));
        return OmniGraphOverride.checkSplitWatermark(
                new AbstractMap.SimpleEntry<>(1, new JobVertex(name)), Collections.singletonMap(1, chain), false);
    }
}
