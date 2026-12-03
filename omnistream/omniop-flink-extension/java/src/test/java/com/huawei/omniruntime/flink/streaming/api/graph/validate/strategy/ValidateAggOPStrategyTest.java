package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateAggOPStrategyTest {
    private final ValidateAggOPStrategy strategy = new ValidateAggOPStrategy();

    @Test
    void acceptsCountOfNullableAndNotNullInteger() {
        assertTrue(strategy.executeValidateOperator(countDescription("INTEGER")));
        assertTrue(strategy.executeValidateOperator(countDescription("INTEGER NOT NULL")));
    }

    @Test
    void rejectsCountOfUnsupportedType() {
        assertFalse(strategy.executeValidateOperator(countDescription("BOOLEAN")));
    }

    private static Map<String, Object> countDescription(String inputType) {
        Map<String, Object> count = new HashMap<>();
        count.put("name", "COUNT($1)");
        count.put("argIndexes", new ArrayList<>(Collections.singletonList(1)));

        Map<String, Object> description = new HashMap<>();
        description.put("aggInfoList", Collections.singletonMap(
                "aggregateCalls", new ArrayList<>(Collections.singletonList(count))));
        description.put("inputTypes", new ArrayList<>(Arrays.asList("BIGINT", inputType)));
        description.put("outputTypes", new ArrayList<>(Arrays.asList("BIGINT", "BIGINT")));
        description.put("grouping", new ArrayList<>(Collections.singletonList(0)));
        return description;
    }
}
