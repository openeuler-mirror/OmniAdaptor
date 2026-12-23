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

package com.huawei.omniruntime.flink.streaming.api.graph;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.graph.StreamConfig;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TaskFallbackValidationTest {
    @Test
    public void supportedSourceIsNotForcedToFlink() {
        Set<Integer> endpoints = new HashSet<>();
        assertTrue(validate(endpoints, node(1, "Source: supported", "{}")));
        assertTrue(endpoints.isEmpty());
    }

    @Test
    public void sourceSupportsLtzPrecisionsZeroThroughThree() throws ReflectiveOperationException {
        Method sourceCheck = OmniGraphOverride.class.getDeclaredMethod(
                "getSourceJobType", StreamNode.class, String.class, JobType.class, List.class);
        sourceCheck.setAccessible(true);
        Field nativeSource = nativeFlag("isSourceSupportNative");
        boolean previous = nativeSource.getBoolean(null);
        StreamNode source = mock(StreamNode.class);
        try {
            for (int precision = 0; precision <= 9; precision++) {
                doReturn(new RowDataSerializer(new LocalZonedTimestampType(precision)))
                        .when(source).getTypeSerializerOut();
                List<String> inputTypes = new ArrayList<>();
                String type = "TIMESTAMP_WITH_LOCAL_TIME_ZONE(" + precision + ")";

                assertEquals(JobType.SQL,
                        sourceCheck.invoke(null, source, "Source: events", JobType.SQL, inputTypes));
                assertEquals(Collections.singletonList(type), inputTypes);
                assertEquals(precision <= 3, nativeSource.getBoolean(null), type);
            }
        } finally {
            nativeSource.setBoolean(null, previous);
        }
    }

    @Test
    public void endpointNamesRequireMatchingTopology() {
        StreamNode sink = node(2, "Sink: unsupported", "{}");
        // An internal edge makes this source-named operator ineligible as an input boundary.
        StreamNode source = node(1, "Source: unsupported", "{}");
        assertTrue(OmniGraphOverride.isFallbackEndpoint(source));
        assertTrue(OmniGraphOverride.isFallbackEndpoint(sink));
        when(source.getInEdges()).thenReturn(Collections.singletonList(mock(
                org.apache.flink.streaming.api.graph.StreamEdge.class)));
        when(sink.getOutEdges()).thenReturn(Collections.singletonList(mock(
                org.apache.flink.streaming.api.graph.StreamEdge.class)));
        assertFalse(OmniGraphOverride.isFallbackEndpoint(source));
        assertFalse(OmniGraphOverride.isFallbackEndpoint(sink));
    }

    @Test
    public void rejectedValuesSourceIsReportedAsEndpointFallback() {
        StreamNode source = node(1, "Source: values", "{}");
        when(source.getOperatorFactory()).thenReturn(mock(
                org.apache.flink.streaming.api.operators.SimpleInputFormatOperatorFactory.class));
        Set<Integer> endpoints = new HashSet<>();
        assertFalse(validate(endpoints, source));
        assertTrue(endpoints.contains(1));
    }

    @Test
    public void unsupportedMiddleInSourceChainRequiresWholeJobFallback() {
        Set<Integer> endpoints = new HashSet<>();
        assertFalse(validate(endpoints, node(1, "Source: supported", "{}"),
                node(2, "UnsupportedMiddleOperator", "{}")));
        assertTrue(endpoints.isEmpty());
    }

    @Test
    public void rejectedSourceCannotHideRejectedMiddleInSameChain() {
        StreamNode source = node(1, "Source: values", "{}");
        when(source.getOperatorFactory()).thenReturn(mock(
                org.apache.flink.streaming.api.operators.SimpleInputFormatOperatorFactory.class));
        Set<Integer> endpoints = new HashSet<>();
        assertFalse(validate(endpoints, source, node(2, "UnsupportedMiddleOperator", "{}")));
        assertTrue(endpoints.isEmpty());
    }

    @Test
    public void supportedSinkWriterFactoryIsNotForcedToFallback() {
        StreamNode sink = node(1, "Sink: jdq sink", "{}");
        when(sink.getOperatorFactory()).thenReturn(mock(
                org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory.class));
        assertTrue(sinkStages(sink).isEmpty());
    }

    @Test
    public void regularSinkSupportsOnlyLtzPrecisionThree() throws ReflectiveOperationException {
        Method sinkCheck = OmniGraphOverride.class.getDeclaredMethod("getInputTypes", StreamNode.class);
        sinkCheck.setAccessible(true);
        Field nativeSink = nativeFlag("isSinkSupportNative");
        boolean previous = nativeSink.getBoolean(null);
        StreamNode sink = mock(StreamNode.class);
        when(sink.getOperatorName()).thenReturn("Sink: events");
        try {
            for (int precision = 0; precision <= 9; precision++) {
                when(sink.getTypeSerializersIn()).thenReturn(new TypeSerializer<?>[] {
                        new RowDataSerializer(new LocalZonedTimestampType(precision))
                });

                nativeSink.setBoolean(null, true);
                sinkCheck.invoke(null, sink);

                assertEquals(precision == 3, nativeSink.getBoolean(null), "LTZ(" + precision + ")");
            }
        } finally {
            nativeSink.setBoolean(null, previous);
        }
    }

    @Test
    public void sinkNameContainingPaimonDoesNotIdentifyItsImplementation() {
        assertTrue(sinkStages(node(1, "Sink: paimon_named_kafka", "{}")).isEmpty());
        assertFalse(OmniGraphOverride.isPaimonImplementation(StreamOperatorFactory.class));
    }

    @Test
    public void writerAndEndInSameTaskFormFallbackSinkStages() {
        StreamNode writer = node(1, "StreamingFileWriter", "{}");
        StreamNode end = node(2, "Sink: end", "{}");
        connect(writer, end);
        assertTrue(sinkStages(writer, end).containsAll(Arrays.asList(1, 2)));
    }

    @Test
    public void fileWriterAndEndAcrossTasksBothFallBack() {
        StreamNode writer = node(1, "StreamingFileWriter", "{}");
        StreamNode committer = node(2, "PartitionCommitter", "{}");
        StreamNode end = node(3, "end: Writer", "{}");
        connect(writer, committer);
        connect(committer, end);
        Map<Integer, StreamingJobGraphGenerator.OperatorChainInfo> chains = new HashMap<>();
        chains.put(1, chain(writer));
        chains.put(2, chain(committer, end));
        assertTrue(OmniGraphOverride.collectSinkFallbackNodes(chains)
                .containsAll(Arrays.asList(1, 2, 3)));
    }

    @Test
    public void writerFollowedByBusinessComputationIsNotASinkBoundary() {
        StreamNode writer = node(1, "BusinessWriter", "{}");
        StreamNode calc = node(2, "Calc", "{}");
        StreamNode sink = node(3, "Sink: end", "{}");
        connect(writer, calc);
        connect(calc, sink);
        assertTrue(sinkStages(writer, calc, sink).isEmpty());
    }

    @Test
    public void ordinaryMapBeforeWriterIsStillMiddleComputation() {
        StreamNode map = node(1, "Map", "{}");
        StreamNode writer = node(2, "StreamingFileWriter", "{}");
        connect(map, writer);
        Set<Integer> stages = sinkStages(map, writer);
        assertFalse(stages.contains(1));
        assertTrue(stages.contains(2));
    }

    @Test
    public void writerIsForcedToFlinkWithoutForcingOrdinarySupportedSink() {
        Set<Integer> endpoints = new HashSet<>();
        assertFalse(validate(endpoints, node(1, "StreamingFileWriter", "{}")));
        assertTrue(endpoints.contains(1));
        endpoints.clear();
        assertTrue(validate(endpoints, node(1, "Sink: supported", "{}")));
        assertTrue(endpoints.isEmpty());
    }

    @Test
    public void rejectedMiddleBesideWriterStillRequiresWholeJobFallback() {
        StreamNode middle = node(2, "UnsupportedMiddleOperator", "{}");
        StreamNode writer = node(1, "Writer : output", "{}");
        connect(middle, writer);
        Set<Integer> endpoints = new HashSet<>();
        assertFalse(validate(endpoints, writer, middle));
        assertTrue(endpoints.isEmpty());
    }

    @Test
    public void cyclicWriterStagesCannotBeAcceptedAsTerminalSink() {
        StreamNode first = node(1, "Writer first", "{}");
        StreamNode second = node(2, "Writer second", "{}");
        connect(first, second);
        connect(second, first);
        assertTrue(sinkStages(first, second).isEmpty());
    }

    private static Field nativeFlag(String fieldName) throws ReflectiveOperationException {
        Field field = OmniGraphOverride.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field;
    }

    private static Set<Integer> sinkStages(StreamNode... nodes) {
        return OmniGraphOverride.collectSinkFallbackNodes(Collections.singletonMap(1, chain(nodes)));
    }

    private static StreamingJobGraphGenerator.OperatorChainInfo chain(StreamNode... nodes) {
        StreamingJobGraphGenerator.OperatorChainInfo chain =
                mock(StreamingJobGraphGenerator.OperatorChainInfo.class);
        when(chain.getAllChainedNodes()).thenReturn(Arrays.asList(nodes));
        return chain;
    }

    private static void connect(StreamNode from, StreamNode to) {
        StreamEdge edge = mock(StreamEdge.class);
        int targetId = to.getId();
        when(edge.getTargetId()).thenReturn(targetId);
        when(from.getOutEdges()).thenReturn(Collections.singletonList(edge));
        when(to.getInEdges()).thenReturn(Collections.singletonList(edge));
    }

    private static boolean validate(Set<Integer> endpoints, StreamNode... nodes) {
        JobVertex vertex = new JobVertex("test-chain");
        StreamGraph graph = mock(StreamGraph.class);
        when(graph.getStreamEdges(org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(Collections.emptyList());
        StreamingJobGraphGenerator.OperatorChainInfo chain =
                mock(StreamingJobGraphGenerator.OperatorChainInfo.class);
        when(chain.getAllChainedNodes()).thenReturn(Arrays.asList(nodes));
        when(chain.getStreamGraph()).thenReturn(graph);
        Map<Integer, StreamConfig> configs = new HashMap<>();
        configs.put(1, new StreamConfig(vertex.getConfiguration()));
        return OmniGraphOverride.validateVertexForOmniTask(new AbstractMap.SimpleEntry<>(1, vertex),
                Collections.singletonMap(1, chain), Collections.singletonMap(1, Collections.emptyMap()),
                configs, JobType.SQL, endpoints);
    }

    private static StreamNode node(int id, String name, String description) {
        StreamNode node = mock(StreamNode.class);
        when(node.getId()).thenReturn(id);
        when(node.getOperatorName()).thenReturn(name);
        when(node.getOperatorDescription()).thenReturn(description);
        when(node.getOperatorFactory()).thenReturn(mock(StreamOperatorFactory.class));
        when(node.getInEdges()).thenReturn(Collections.emptyList());
        when(node.getOutEdges()).thenReturn(Collections.emptyList());
        return node;
    }
}
