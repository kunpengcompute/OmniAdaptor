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

import com.huawei.omniruntime.flink.runtime.api.graph.json.operatorchain.tablescan.KafkaFormatPojo;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaFormatPojoIdleTimeoutTest {
    @Test
    void preservesIdleTimeoutWhenCreatingNativeSourceDescription() {
        KafkaFormatPojo source = JsonHelper.fromJson(
                "{\"format\":\"kafka\",\"idleTimeout\":20000,\"watermarkStrategy\":\"bounded\"}",
                KafkaFormatPojo.class);
        source.setBatch(true);
        source.setEmitProgressiveWatermarks(true);

        String nativeDescription = JsonHelper.toJson(source);
        KafkaFormatPojo restored = JsonHelper.fromJson(nativeDescription, KafkaFormatPojo.class);
        assertEquals(20000L, restored.getIdleTimeout());
        assertTrue(nativeDescription.contains("\"idleTimeout\""));
        assertTrue(restored.isBatch());
        assertTrue(restored.isEmitProgressiveWatermarks());
    }

    @Test
    void missingIdleTimeoutKeepsIdlenessDisabled() {
        KafkaFormatPojo source = JsonHelper.fromJson("{\"format\":\"kafka\"}", KafkaFormatPojo.class);
        assertEquals(0L, source.getIdleTimeout());
    }
}
