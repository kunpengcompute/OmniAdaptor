/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.api.graph;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.runtime.partitioner.ForwardPartitioner;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;


class StreamingJobGraphGeneratorRowDataTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String PROJECTION = "{\"indices\":[{\"exprType\":\"FIELD_REFERENCE\"}],\"condition\":null}";

    private int nextId;

    private StreamNode node(String name, String description) {
        StreamNode node = new StreamNode(nextId++, null, null, (StreamOperatorFactory<?>) null, name, null);
        node.setOperatorDescription(description);
        return node;
    }

    private void connect(StreamNode source, StreamNode target, int input) {
        StreamEdge edge = new StreamEdge(source, target, input, new ForwardPartitioner<>(), null);
        source.addOutEdge(edge);
        target.addInEdge(edge);
    }

    private StreamGraph graph(StreamNode source, StreamNode... consumers) {
        Map<Integer, StreamNode> nodes = new LinkedHashMap<>();
        nodes.put(source.getId(), source);
        for (StreamNode consumer : consumers) {
            nodes.put(consumer.getId(), consumer);
        }
        return new StreamGraph(new ExecutionConfig(), new CheckpointConfig(), SavepointRestoreSettings.none()) {
            @Override
            public Collection<StreamNode> getStreamNodes() {
                return nodes.values();
            }

            @Override
            public StreamNode getStreamNode(Integer id) {
                return nodes.get(id);
            }
        };
    }

    private JsonNode description(StreamNode node) throws Exception {
        return MAPPER.readTree(node.getOperatorDescription());
    }

    @Test
    void projectionConsumesRowsButKeepsVectorBatchOutput() throws Exception {
        StreamNode window = node("GlobalWindowAggregate[1]", "{\"originDescription\":\"keep\"}");
        StreamNode calc = node("Calc[2]", PROJECTION);
        StreamNode join = node("WindowJoin[3]", "{}");
        connect(window, calc, 0);
        connect(calc, join, 1);
        StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, calc, join));
        assertEquals("BINARY_ROW_DATA", description(window).get("OutputRecordType").asText());
        assertEquals("keep", description(window).get("originDescription").asText());
        assertEquals("BINARY_ROW_DATA", description(calc).get("InputRecordType").asText());
        assertFalse(description(calc).has("OutputRecordType"));
        assertFalse(description(join).has("InputRecordType1"));
    }

    @Test
    void directJoinMarksTheMatchingInputOnly() throws Exception {
        for (int input = 1; input <= 2; ++input) {
            StreamNode window = node("GlobalWindowAggregate[1]", "{}");
            StreamNode join = node("WindowJoin[2]", "{}");
            connect(window, join, input);
            StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, join));
            assertEquals("BINARY_ROW_DATA", description(join).get("InputRecordType" + input).asText());
            assertFalse(description(join).has("InputRecordType" + (3 - input)));
        }
    }

    @Test
    void filteredProjectionKeepsBothDescriptionsUnchanged() {
        StreamNode window = node("GlobalWindowAggregate[1]", "{}");
        String filtered = PROJECTION.replace("null", "{\"exprType\":\"BINARY\"}");
        StreamNode calc = node("Calc[2]", filtered);
        connect(window, calc, 0);
        StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, calc));
        assertEquals("{}", window.getOperatorDescription());
        assertEquals(filtered, calc.getOperatorDescription());
    }

    @Test
    void invalidDescriptionsArePreservedWithoutPartialConfiguration() {
        for (String invalid : Arrays.asList("plain description", "{broken", "", "null", "[]")) {
            StreamNode window = node("GlobalWindowAggregate[1]", "{}");
            StreamNode join = node("WindowJoin[2]", invalid);
            connect(window, join, 1);
            StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, join));
            assertEquals("{}", window.getOperatorDescription());
            assertEquals(invalid, join.getOperatorDescription());
        }
    }

    @Test
    void unsupportedFanoutKeepsAllConsumersOnVectorBatches() {
        StreamNode window = node("GlobalWindowAggregate[1]", "{}");
        StreamNode join = node("WindowJoin[2]", "{}");
        StreamNode other = node("GroupAggregate[3]", "{}");
        connect(window, join, 1);
        connect(window, other, 0);
        StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, join, other));
        assertEquals("{}", window.getOperatorDescription());
        assertEquals("{}", join.getOperatorDescription());
    }

    @Test
    void invalidJoinInputDoesNotConfigureTheProducer() {
        StreamNode window = node("GlobalWindowAggregate[1]", "{}");
        StreamNode join = node("WindowJoin[2]", "{}");
        connect(window, join, 0);
        StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(window, join));
        assertEquals("{}", window.getOperatorDescription());
        assertEquals("{}", join.getOperatorDescription());
    }

    private static final String DIRECT_CALC =
            "{\"originDescription\": \"[9]:Calc(select=[window_start AS starttime, window_end AS"
                + " endtime, num])\", \"inputTypes\": [\"BIGINT\", \"BIGINT NOT NULL\","
                + " \"TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL\", \"TIMESTAMP_WITHOUT_TIME_ZONE(3)"
                + " NOT NULL\"], \"outputTypes\": [\"TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL\","
                + " \"TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL\", \"BIGINT NOT NULL\"], \"indices\":"
                + " [{\"exprType\": \"FIELD_REFERENCE\", \"dataType\": 2, \"colVal\": 2},"
                + " {\"exprType\": \"FIELD_REFERENCE\", \"dataType\": 2, \"colVal\": 3},"
                + " {\"exprType\": \"FIELD_REFERENCE\", \"dataType\": 2, \"colVal\": 1}],"
                + " \"condition\": null}";
    private static final String DIRECT_LOCAL =
            "{\"originDescription\": \"[10]:LocalWindowAggregate(window=[HOP(win_start=[starttime],"
                + " win_end=[endtime], size=[10 s], slide=[2 s])], select=[MAX(num) AS max$0,"
                + " COUNT(*) AS count1$1, slice_end('w$) AS $window_end])\", \"inputTypes\":"
                + " [\"TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL\", \"TIMESTAMP_WITHOUT_TIME_ZONE(3)"
                + " NOT NULL\", \"BIGINT NOT NULL\"], \"outputTypes\": [\"BIGINT\", \"BIGINT\","
                + " \"BIGINT\"], \"grouping\": [], \"aggInfoList\": {\"accTypes\": [\"BIGINT\","
                + " \"BIGINT\"], \"aggValueTypes\": [\"BIGINT\"], \"aggregateCalls\": [{\"name\":"
                + " \"MAX($2)\", \"aggregationFunction\": \"LongMaxAggFunction\", \"aggIndex\": 0,"
                + " \"argIndexes\": [2], \"consumeRetraction\": \"false\", \"filterArg\": -1},"
                + " {\"name\": \"COUNT()\", \"aggregationFunction\": \"Count1AggFunction\","
                + " \"aggIndex\": 1, \"argIndexes\": [], \"consumeRetraction\": \"false\","
                + " \"filterArg\": -1}], \"indexOfCountStar\": 1, \"countStarInserted\": true},"
                + " \"distinctInfos\": [], \"timeAttributeIndex\": 2147483647, \"windowSize\":"
                + " 10000, \"windowSlide\": 2000, \"shiftTimeZone\": \"UTC\", \"windowEndIndex\":"
                + " 1, \"window\": \"HOP(size=[10 s], slide=[2 s])\", \"timeType\": \"event\","
                + " \"timeAttributeType\": \"TIMESTAMP_WITHOUT_TIME_ZONE(3)\"}";

    private void directLocalFixture(String mutation, boolean expected) throws Exception {
        StreamNode global = node("GlobalWindowAggregate[7]", "{}");
        StreamNode calc = node("Calc[9]", DIRECT_CALC);
        StreamNode local = node("LocalWindowAggregate[10]", DIRECT_LOCAL);
        org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode config =
                (org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode)
                        MAPPER.readTree(local.getOperatorDescription());
        if ("keyed".equals(mutation)) config.putArray("grouping").add(0);
        if ("proctime".equals(mutation)) config.put("timeType", "processing");
        if ("timezone".equals(mutation)) config.put("shiftTimeZone", "Asia/Shanghai");
        if ("end".equals(mutation)) config.put("windowEndIndex", 99);
        if ("missing-end".equals(mutation)) config.remove("windowEndIndex");
        if ("sum".equals(mutation))
            ((org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode)
                            config.path("aggInfoList").path("aggregateCalls").get(0))
                    .put("name", "SUM($2)");
        local.setOperatorDescription(MAPPER.writeValueAsString(config));
        connect(global, calc, 0);
        connect(calc, local, 0);
        StreamNode other = node("Sink[11]", "{}");
        if ("fanout".equals(mutation)) connect(calc, other, 0);
        StreamingJobGraphGenerator.applyOmniStreamRowDataConfig(graph(global, calc, local, other));
        assertEquals(expected, description(calc).has("OutputRecordType"));
        assertEquals(expected, description(local).has("InputRecordType"));
    }

    @Test
    void directLocalMaxCountAcceptsExactQ5Projection() throws Exception {
        directLocalFixture("", true);
    }

    @Test
    void directLocalRejectsUnsupportedTopologyAndWindowConfiguration() throws Exception {
        for (String mutation :
                Arrays.asList(
                        "keyed", "proctime", "timezone", "end", "missing-end", "sum", "fanout")) {
            directLocalFixture(mutation, false);
        }
    }
}
