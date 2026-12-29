/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package com.huawei.omniruntime.flink.streaming.api.graph;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for the native debezium-json Kafka sink contract. */
class OmniGraphOverrideDebeziumSinkTest {

    @BeforeEach
    void resetSinkValidationState() throws ReflectiveOperationException {
        setStaticBoolean("isSinkSupportNative", true);
        setStaticBoolean("jobHasCsvFileSink", false);
    }

    @Test
    void acceptsSqlTimestampAndValidEnvelope() {
        assertTrue(OmniGraphOverride.validateDebeziumJsonSink(schema("SQL", validEnvelope())));
    }

    @Test
    void rejectsNonSqlTimestampFormat() {
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(schema("ISO_8601", validEnvelope())));
    }

    @Test
    void rejectsSwappedEnvelopeFieldOrder() {
        RowType payload = payloadType();
        RowType envelope = envelope(
                new LogicalType[] {payload, payload, new VarCharType(10)},
                new String[] {"after", "before", "op"});
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(schema("SQL", envelope)));
    }

    @Test
    void rejectsWrongEnvelopeFieldCount() {
        RowType payload = payloadType();
        RowType envelope = envelope(
                new LogicalType[] {payload, payload},
                new String[] {"before", "after"});
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(schema("SQL", envelope)));
    }

    @Test
    void rejectsNonRowTypeBeforeOrAfter() {
        RowType payload = payloadType();
        RowType invalidBefore = envelope(
                new LogicalType[] {new IntType(), payload, new VarCharType(10)},
                new String[] {"before", "after", "op"});
        RowType invalidAfter = envelope(
                new LogicalType[] {payload, new IntType(), new VarCharType(10)},
                new String[] {"before", "after", "op"});
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(schema("SQL", invalidBefore)));
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(schema("SQL", invalidAfter)));
    }

    @Test
    void rejectsMissingInnerJsonSerializer() {
        assertFalse(OmniGraphOverride.validateDebeziumJsonSink(
                new DebeziumJsonSerializationSchema(null)));
    }

    @Test
    void rejectsUpsertWithDebeziumJsonSerializer() throws Exception {
        assertFalse(validateSink("{\"upsertMode\":true}", schema("SQL", validEnvelope())));
    }

    @Test
    void acceptsNonUpsertWithDebeziumJsonSerializer() throws Exception {
        assertTrue(validateSink("{}", schema("SQL", validEnvelope())));
    }

    private static boolean validateSink(String description, Object valueSerialization) throws Exception {
        RecordSerializer recordSerializer = new RecordSerializer(valueSerialization);
        SinkWriterOperatorFactory<RowData, Object> factory =
                new SinkWriterOperatorFactory<>(new KafkaSink(recordSerializer));
        Method method = OmniGraphOverride.class.getDeclaredMethod(
                "validateSink", String.class, String.class, StreamOperatorFactory.class);
        method.setAccessible(true);
        return (Boolean) method.invoke(null, "test-sink", description, factory);
    }

    private static DebeziumJsonSerializationSchema schema(String timestampFormat, Object rowType) {
        return new DebeziumJsonSerializationSchema(
                new JsonRowDataSerializationSchema(timestampFormat, rowType));
    }

    private static RowType validEnvelope() {
        RowType payload = payloadType();
        return envelope(
                new LogicalType[] {payload, payload, new VarCharType(10)},
                new String[] {"before", "after", "op"});
    }

    private static RowType payloadType() {
        return RowType.of(new IntType(false), new BigIntType(true), new IntType(true));
    }

    private static RowType envelope(LogicalType[] types, String[] names) {
        return RowType.of(types, names);
    }

    private static void setStaticBoolean(String fieldName, boolean value) throws ReflectiveOperationException {
        Field field = OmniGraphOverride.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.setBoolean(null, value);
    }

    private static final class DebeziumJsonSerializationSchema {
        private final JsonRowDataSerializationSchema jsonSerializer;

        private DebeziumJsonSerializationSchema(JsonRowDataSerializationSchema jsonSerializer) {
            this.jsonSerializer = jsonSerializer;
        }
    }

    private static final class JsonRowDataSerializationSchema {
        private final Object timestampFormat;
        private final Object rowType;

        private JsonRowDataSerializationSchema(Object timestampFormat, Object rowType) {
            this.timestampFormat = timestampFormat;
            this.rowType = rowType;
        }
    }

    private static final class RecordSerializer {
        private final Object valueSerialization;

        private RecordSerializer(Object valueSerialization) {
            this.valueSerialization = valueSerialization;
        }
    }

    private static final class KafkaSink implements Sink<RowData> {
        private final Object recordSerializer;

        private KafkaSink(Object recordSerializer) {
            this.recordSerializer = recordSerializer;
        }

        @Override
        public SinkWriter<RowData> createWriter(InitContext context) {
            return null;
        }
    }
}
