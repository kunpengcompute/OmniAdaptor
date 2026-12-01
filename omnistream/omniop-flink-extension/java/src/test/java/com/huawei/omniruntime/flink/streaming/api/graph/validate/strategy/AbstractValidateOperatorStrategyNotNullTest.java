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

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AbstractValidateOperatorStrategyNotNullTest {

    private final AbstractValidateOperatorStrategy strategy = new ValidateAggOPStrategy();

    @Test
    void stripsOnlyTrailingNotNullSuffix() {
        assertEquals("BIGINT", AbstractValidateOperatorStrategy.stripNotNull("BIGINT NOT NULL"));
        assertEquals(
                "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                AbstractValidateOperatorStrategy.stripNotNull(
                        "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL"));
        assertEquals("BIGINT", AbstractValidateOperatorStrategy.stripNotNull("BIGINT"));
    }

    @Test
    void validatesSupportedNonNullableTypes() {
        assertTrue(
                strategy.validateDataTypes(
                        Collections.singletonList(
                                Arrays.asList(
                                        "BIGINT NOT NULL",
                                        "VARCHAR(255) NOT NULL",
                                        "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL"))));
    }
}
