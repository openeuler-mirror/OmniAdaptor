/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.runtime.api.graph.json;

import com.huawei.omniruntime.flink.runtime.api.graph.json.operatorchain.tablescan.KafkaFormatPojo;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SqlWatermarkMetadataTest {
    @Test void preservesInclusiveSqlWatermarkContract() throws Exception {
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        KafkaFormatPojo source = mapper.readValue(
                "{\"watermarkStrategy\":\"bounded\",\"outOfOrdernessMillis\":96,\"watermarkInclusive\":true}",
                KafkaFormatPojo.class);
        assertTrue(source.isWatermarkInclusive());
        assertEquals(96L, source.getOutOfOrdernessMillis());
        assertTrue(mapper.readTree(mapper.writeValueAsString(source)).get("watermarkInclusive").asBoolean());
    }
    @Test void defaultsExistingBoundedDescriptionsToExclusive() throws Exception {
        KafkaFormatPojo source = JacksonMapperFactory.createObjectMapper().readValue(
                "{\"watermarkStrategy\":\"bounded\",\"outOfOrdernessMillis\":96}", KafkaFormatPojo.class);
        assertFalse(source.isWatermarkInclusive());
    }
}
