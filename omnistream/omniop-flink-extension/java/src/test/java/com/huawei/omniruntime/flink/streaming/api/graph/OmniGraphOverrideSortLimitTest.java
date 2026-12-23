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

import com.huawei.omniruntime.flink.configuration.OmniRecoveryOptions;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OmniGraphOverrideSortLimitTest {
    @Test
    void heapListStateRequiresFallbackWhenCheckpointingIsEnabled() {
        CheckpointConfig checkpoints = new CheckpointConfig();
        StreamGraph graph = new StreamGraph(new ExecutionConfig(), checkpoints, SavepointRestoreSettings.none());
        graph.setConfiguration(new Configuration());
        assertTrue(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "AppendOnlyTopNFunction"));

        checkpoints.setCheckpointInterval(1000);
        assertFalse(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "AppendOnlyTopNFunction"));
        graph.setStateBackend(new HashMapStateBackend());
        assertFalse(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "RetractableTopNFunction"));
        assertTrue(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "FastTop1Function"));
        assertTrue(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "AppendOnlyFirstNFunction"));

        graph.setStateBackend(new EmbeddedRocksDBStateBackend());
        assertTrue(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "AppendOnlyTopNFunction"));
        assertTrue(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "RetractableTopNFunction"));
    }

    @Test
    void preservesParallelismAndSavepointRestrictions() {
        StreamGraph graph = new StreamGraph(
                new ExecutionConfig(), new CheckpointConfig(), SavepointRestoreSettings.none());
        Configuration configuration = new Configuration();
        graph.setConfiguration(configuration);
        assertFalse(OmniGraphOverride.supportsSortLimitRuntime(graph, 2, "AppendOnlyTopNFunction"));
        configuration.set(OmniRecoveryOptions.RECOVERY_SAVEPOINT_FORMAT_OPTION, "compatible");
        assertFalse(OmniGraphOverride.supportsSortLimitRuntime(graph, 1, "AppendOnlyTopNFunction"));
    }
}
