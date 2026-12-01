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
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AbstractValidateOperatorStrategyTest {

    private final AbstractValidateOperatorStrategy validate = new ValidateAggOPStrategy();

    @Test
    public void testValidateDataTypesForNotSupport() {
        List<String> inputTypes = Arrays.asList("BIGINT", "DOUBLE", "BIGINT");
        List<String> outputTypes = Arrays.asList("BIGINT", "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "BIGINT");
        boolean result = validate.validateDataTypes(Arrays.asList(inputTypes, outputTypes));
        assertFalse(result);
    }

    @Test
    public void testValidateDataTypesForAllSupport() {
        List<String> inputTypes = Arrays.asList("BIGINT", "TIMESTAMP_WITHOUT_TIME_ZONE(0)", "BIGINT");
        List<String> outputTypes = Arrays.asList("BIGINT", "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "BIGINT");
        boolean result = validate.validateDataTypes(Arrays.asList(inputTypes, outputTypes));
        assertTrue(result);
    }

    @Test
    public void testValidateDataTypesForTimestampNotSupport() {
        List<String> inputTypes = Arrays.asList("BIGINT", "BIGINT", "BIGINT");
        List<String> outputTypes = Arrays.asList("BIGINT", "TIMESTAMP_WITHOUT_TIME_ZONE(5)", "BIGINT");
        boolean result = validate.validateDataTypes(Arrays.asList(inputTypes, outputTypes));
        assertFalse(result);
    }
}
