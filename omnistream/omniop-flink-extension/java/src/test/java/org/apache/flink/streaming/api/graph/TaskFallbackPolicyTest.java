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

package org.apache.flink.streaming.api.graph;

import com.huawei.omniruntime.flink.streaming.api.graph.JobType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskFallbackPolicyTest {
    @Test
    void dataStreamKeepsTaskFallbackRegardlessOfSqlSwitchOrRejectionReason() {
        for (boolean enabled : new boolean[] {false, true}) {
            for (boolean endpoint : new boolean[] {false, true}) {
                assertFalse(StreamingJobGraphGenerator.requiresWholeJobFallback(
                        JobType.STREAM, false, enabled, endpoint));
            }
        }
    }

    @Test
    void sqlOnlyAllowsEndpointFallbackWhenEnabled() {
        assertFalse(StreamingJobGraphGenerator.requiresWholeJobFallback(
                JobType.SQL, false, true, true));
        assertTrue(StreamingJobGraphGenerator.requiresWholeJobFallback(
                JobType.SQL, false, false, true));
        for (boolean enabled : new boolean[] {false, true}) {
            assertTrue(StreamingJobGraphGenerator.requiresWholeJobFallback(
                    JobType.SQL, false, enabled, false));
        }
    }

    @Test
    void supportedTasksNeverTriggerWholeJobFallback() {
        for (JobType type : new JobType[] {JobType.SQL, JobType.STREAM}) {
            for (boolean enabled : new boolean[] {false, true}) {
                assertFalse(StreamingJobGraphGenerator.requiresWholeJobFallback(
                        type, true, enabled, false));
            }
        }
    }
}
