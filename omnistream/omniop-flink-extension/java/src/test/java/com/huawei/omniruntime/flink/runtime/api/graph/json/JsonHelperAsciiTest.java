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

package com.huawei.omniruntime.flink.runtime.api.graph.json;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonHelperAsciiTest {
    public static class Sample {
        private String value;

        public Sample() {
        }

        public Sample(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }
    }

    @Test
    void toJsonEscapesNonAsciiAndRoundTrips() {
        String json = JsonHelper.toJson(new Sample("emoji😀🚀中文"));

        assertTrue(json.chars().allMatch(c -> c < 0x80), json);
        assertTrue(json.contains("\\uD83D\\uDE00\\uD83D\\uDE80"), json);
        assertTrue(json.contains("\\u4E2D\\u6587"), json);
        Sample restored = JsonHelper.fromJson(json, Sample.class);
        assertEquals("emoji😀🚀中文", restored.getValue());
    }

    @Test
    void updateJsonStringEscapesNonAscii() throws Exception {
        String description = "{\"value\":\"emoji😀🚀\",\"udf_so\":\"libudf.so\"}";

        String updated = JsonHelper.updateJsonString(description, "/tmp/job/");

        assertTrue(updated.chars().allMatch(c -> c < 0x80), updated);
        assertTrue(updated.contains("\\uD83D\\uDE00\\uD83D\\uDE80"), updated);
        JsonNode tree = JsonHelper.getObjectMapper().readTree(updated);
        assertEquals("emoji😀🚀", tree.get("value").asText());
        assertEquals("/tmp/job/libudf.so", tree.get("udf_so").asText());
        assertEquals("/tmp/job/", tree.get("hash_path").asText());
    }

    @Test
    void toJsonWithAllFieldsEscapesNonAscii() throws Exception {
        String json = JsonHelper.toJsonWithAllFields(new Sample("emoji😀🚀"));

        assertTrue(json.chars().allMatch(c -> c < 0x80), json);
        assertTrue(json.contains("\\uD83D\\uDE00\\uD83D\\uDE80"), json);
        JsonNode tree = JsonHelper.getObjectMapper().readTree(json);
        assertEquals("emoji😀🚀", tree.get("value").asText());
    }
}
