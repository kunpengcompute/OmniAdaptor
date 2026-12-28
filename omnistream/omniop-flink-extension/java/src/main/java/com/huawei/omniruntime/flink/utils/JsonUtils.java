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
 */

package com.huawei.omniruntime.flink.utils;

import org.json.JSONArray;
import org.json.JSONObject;

/**
 * JsonUtils
 *
 * @since 2025-04-27
 */
public class JsonUtils {
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    /**
     * mergeJsonStringsTogether
     *
     * @param jsonStrings jsonStrings
     * @return String
     */
    public static String mergeJsonStringsTogether(String... jsonStrings) {
        JSONObject mergedJson = new JSONObject();

        for (String jsonString : jsonStrings) {
            JSONObject jsonObject = new JSONObject(jsonString);
            for (String key : jsonObject.keySet()) {
                mergedJson.put(key, jsonObject.get(key));
            }
        }

        return escapeNonAscii(mergedJson.toString());
    }

    /**
     * Escapes all non-ASCII characters as \\uXXXX so the JSON can safely cross JNI
     * GetStringUTFChars (Modified UTF-8) and be parsed by strict UTF-8 parsers.
     *
     * @param json json
     * @return String
     */
    public static String escapeNonAscii(String json) {
        if (json == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder(json.length() + 16);
        for (int i = 0; i < json.length(); i++) {
            char c = json.charAt(i);
            if (c < 0x80) {
                sb.append(c);
            } else {
                sb.append('\\').append('u')
                        .append(HEX[(c >> 12) & 0xF])
                        .append(HEX[(c >> 8) & 0xF])
                        .append(HEX[(c >> 4) & 0xF])
                        .append(HEX[c & 0xF]);
            }
        }
        return sb.toString();
    }

    /**
     * longToJsonString
     *
     * @param inputChannels inputChannels
     * @param attributeName attributeName
     * @return String
     */
    public static String longToJsonString(long[] inputChannels, String attributeName) {
        // Create a JSON object
        JSONObject jsonObject = new JSONObject();

        // Convert the long array to a JSONArray
        JSONArray inputChannelsArray = new JSONArray();
        for (long channel : inputChannels) {
            inputChannelsArray.put(channel);
        }

        // Add the JSONArray as the value of "input_channels"
        jsonObject.put(attributeName, inputChannelsArray);
        return jsonObject.toString();
    }
}
