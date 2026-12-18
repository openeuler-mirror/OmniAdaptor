/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.runtime.api.graph.json;

import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.SharedStateRegistry;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class IncrementalHandleJsonTest {
    @Test
    void transportsCheckpointHandleWithoutTransientCoordinatorRegistry() throws Exception {
        IncrementalRemoteKeyedStateHandle handle = new IncrementalRemoteKeyedStateHandle(
                UUID.randomUUID(), new KeyGroupRange(0, 0), 7L,
                Collections.emptyList(), Collections.emptyList(),
                new ByteStreamStateHandle("meta", new byte[] {1, 2}));
        handle.registerSharedStates(mock(SharedStateRegistry.class), 7L);
        String json = JsonHelper.toJsonWithAllFields(handle);
        assertFalse(json.startsWith("Error"), json);
        JsonNode tree = JsonHelper.getObjectMapper().readTree(json);
        assertFalse(tree.has("sharedStateRegistry"));
        assertEquals(7L, tree.get("checkpointId").asLong());
        assertTrue(tree.has("metaStateHandle"));
        assertTrue(tree.has("sharedState"));
    }
}
