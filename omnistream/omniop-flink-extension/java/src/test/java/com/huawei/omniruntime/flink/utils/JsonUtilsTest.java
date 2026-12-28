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

package com.huawei.omniruntime.flink.utils;

import com.huawei.omniruntime.flink.runtime.api.graph.json.JsonHelper;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonUtilsTest {
    @Test
    void escapesEmojiAsSurrogateEscapes() {
        String escaped = JsonUtils.escapeNonAscii("emoji😀🚀");

        assertEquals("emoji\\ud83d\\ude00\\ud83d\\ude80", escaped);
        assertTrue(escaped.chars().allMatch(c -> c < 0x80), escaped);
    }

    @Test
    void escapesChineseAndKeepsAscii() {
        String escaped = JsonUtils.escapeNonAscii("{\"v\":\"中文\"}");

        assertEquals("{\"v\":\"\\u4e2d\\u6587\"}", escaped);
    }

    @Test
    void doesNotDoubleEscapeExistingUnicodeEscape() {
        String json = "{\"v\":\"\\u4e2d\"}";

        assertEquals(json, JsonUtils.escapeNonAscii(json));
    }

    @Test
    void handlesNullAndEmpty() {
        assertNull(JsonUtils.escapeNonAscii(null));
        assertEquals("", JsonUtils.escapeNonAscii(""));
    }

    @Test
    void mergeProducesAsciiOnlyJsonAndPreservesValues() throws Exception {
        String chain = "{\"operators\":[{\"description\":{\"value\":\"emoji😀🚀\",\"name\":\"中文\"}}]}";
        String partition = "{\"partition\":{\"channelNumber\":4,\"partitionName\":\"hash\"}}";

        String merged = JsonUtils.mergeJsonStringsTogether(chain, partition);

        assertTrue(merged.chars().allMatch(c -> c < 0x80), merged);
        assertTrue(merged.contains("\\ud83d\\ude00\\ud83d\\ude80"), merged);
        assertTrue(merged.contains("\\u4e2d\\u6587"), merged);
        JsonNode tree = JsonHelper.getObjectMapper().readTree(merged);
        assertEquals("emoji😀🚀",
                tree.get("operators").get(0).get("description").get("value").asText());
        assertEquals("中文",
                tree.get("operators").get(0).get("description").get("name").asText());
        assertEquals(4, tree.get("partition").get("channelNumber").asInt());
        assertEquals("hash", tree.get("partition").get("partitionName").asText());
    }
}
