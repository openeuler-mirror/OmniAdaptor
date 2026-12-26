package com.huawei.omniruntime.flink.streaming.api.graph;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaBinarySourceTest {
    @Test
    void requiresKafkaAndSupportedJsonDecoder() {
        String plan = "{\"format\":\"kafka\",\"deserializationSchema\":\"JsonRowDataDeserializationSchema\"}";
        assertTrue(OmniGraphOverride.supportsKafkaBinary(plan));
        assertTrue(OmniGraphOverride.supportsKafkaBinary(plan.replace("JsonRowData", "DebeziumJson")));
        assertFalse(OmniGraphOverride.supportsKafkaBinary(plan.replace("JsonRowData", "Unknown")));
        assertFalse(OmniGraphOverride.supportsKafkaBinary(plan.replace("kafka", "values")));
        assertFalse(OmniGraphOverride.supportsKafkaBinary(null));
    }
}
