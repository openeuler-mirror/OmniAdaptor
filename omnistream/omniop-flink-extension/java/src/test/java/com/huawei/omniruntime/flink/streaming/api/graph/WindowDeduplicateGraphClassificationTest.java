/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package com.huawei.omniruntime.flink.streaming.api.graph;

import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.graph.StreamEdge;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WindowDeduplicateGraphClassificationTest {
    private boolean isSqlGraph(String firstOperator) throws Exception {
        StreamNode tvf = mock(StreamNode.class);
        StreamNode deduplicate = mock(StreamNode.class);
        when(tvf.getOperatorName()).thenReturn(firstOperator);
        when(deduplicate.getOperatorName()).thenReturn("WindowDeduplicate[6]");
        StreamingJobGraphGenerator.OperatorChainInfo chain =
                mock(StreamingJobGraphGenerator.OperatorChainInfo.class);
        when(chain.getAllChainedNodes()).thenReturn(Arrays.asList(tvf, deduplicate));
        Method method = OmniGraphOverride.class.getDeclaredMethod("containsTableStreamOperator", Map.class);
        method.setAccessible(true);
        return (Boolean) method.invoke(null, Collections.singletonMap(1, chain));
    }

    @Test
    void nativeWindowTvfKeepsDeduplicateGraphInSqlMode() throws Exception {
        assertTrue(isSqlGraph("WindowTableFunction[3]"));
        Field supported = OmniGraphOverride.class.getDeclaredField("SUPPORT_OP_NAME");
        supported.setAccessible(true);
        assertTrue(((Set<?>) supported.get(null)).contains("WindowTableFunction"));
    }

    @Test
    void unknownDataStreamOperatorDoesNotBecomeSql() throws Exception {
        assertFalse(isSqlGraph("UnknownDataStreamOperator[3]"));
    }

    private boolean permitsBoundary(String name, String description, String partition) throws Exception {
        StreamEdge edge = mock(StreamEdge.class);
        StreamGraph graph = mock(StreamGraph.class);
        StreamNode target = mock(StreamNode.class);
        when(edge.getTargetId()).thenReturn(6);
        when(graph.getStreamNode(6)).thenReturn(target);
        when(target.getOperatorName()).thenReturn(name);
        when(target.getOperatorDescription()).thenReturn(description);
        Method method = OmniGraphOverride.class.getDeclaredMethod(
                "isWindowDeduplicateInput", StreamEdge.class, StreamGraph.class, String.class);
        method.setAccessible(true);
        return (Boolean) method.invoke(null, edge, graph, partition);
    }

    @Test
    void permitsOnlyDeclaredWindowDeduplicatePartitionBoundaries() throws Exception {
        String description = "{\"nativeOperatorKind\":\"WINDOW_DEDUPLICATE\"}";
        assertTrue(permitsBoundary("WindowDeduplicate[6]", description, "KeyGroupStreamPartitioner"));
        assertTrue(permitsBoundary("WindowDeduplicate[6]", description, "GlobalPartitioner"));
        assertFalse(permitsBoundary("WindowDeduplicate[6]", description, "RebalancePartitioner"));
        assertFalse(permitsBoundary("WindowAggregate[6]", description, "KeyGroupStreamPartitioner"));
        assertFalse(permitsBoundary("WindowDeduplicate[6]", "{}", "KeyGroupStreamPartitioner"));
    }
}
