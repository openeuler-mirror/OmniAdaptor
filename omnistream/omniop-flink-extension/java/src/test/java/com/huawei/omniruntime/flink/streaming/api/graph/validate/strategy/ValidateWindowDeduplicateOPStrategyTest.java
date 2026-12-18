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

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateWindowDeduplicateOPStrategyTest {
    private final ValidateWindowDeduplicateOPStrategy validator = new ValidateWindowDeduplicateOPStrategy();

    private Map<String, Object> description() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("nativeOperatorKind", "WINDOW_DEDUPLICATE");
        result.put("inputTypes", Arrays.asList("BIGINT", "VARCHAR(2000)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL"));
        result.put("outputTypes", result.get("inputTypes"));
        result.put("grouping", Collections.singletonList(0));
        result.put("rowtimeIndex", 2);
        result.put("windowEndIndex", 3);
        result.put("isRowtime", true);
        result.put("keepLastRow", true);
        result.put("shiftTimeZone", "UTC");
        result.put("windowKind", "TUMBLE");
        return result;
    }

    @Test
    void acceptsFirstLastAndAttachedWindowKinds() {
        for (String kind : Arrays.asList("TUMBLE", "HOP", "CUMULATE")) {
            for (boolean last : Arrays.asList(true, false)) {
                Map<String, Object> input = description();
                input.put("windowKind", kind);
                input.put("keepLastRow", last);
                assertTrue(validator.executeValidateOperator(input));
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void acceptsDeserializedJsonAndLongIndices() throws Exception {
        ObjectMapper mapper = JacksonMapperFactory.createObjectMapper();
        Map<String, Object> input = mapper.readValue(mapper.writeValueAsString(description()), Map.class);
        input.put("rowtimeIndex", 2L);
        input.put("grouping", Collections.singletonList(0L));
        assertTrue(validator.executeValidateOperator(input));
        assertTrue(ValidateOperatorStrategyFactory.getStrategy("WindowDeduplicate")
                instanceof ValidateWindowDeduplicateOPStrategy);
    }

    @Test
    void acceptsEmptyAndCompositeBigintKeys() {
        Map<String, Object> input = description();
        input.put("grouping", Collections.emptyList());
        assertTrue(validator.executeValidateOperator(input));
        input.put("inputTypes", Arrays.asList("BIGINT", "BIGINT NOT NULL", "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(3)"));
        input.put("outputTypes", input.get("inputTypes"));
        input.put("grouping", Arrays.asList(0, 1));
        assertTrue(validator.executeValidateOperator(input));
    }

    @Test
    void rejectsEveryMissingRequiredFieldWithoutThrowing() {
        for (String field : description().keySet()) {
            Map<String, Object> input = description();
            input.remove(field);
            assertFalse(validator.executeValidateOperator(input), field);
        }
        assertFalse(validator.executeValidateOperator(null));
    }

    @Test
    void rejectsMalformedIndicesAndKeys() {
        for (Object index : Arrays.asList(-1, 4, Long.MAX_VALUE, 2.5, "2", true)) {
            Map<String, Object> input = description();
            input.put("rowtimeIndex", index);
            assertFalse(validator.executeValidateOperator(input));
            input = description();
            input.put("grouping", Collections.singletonList(index));
            assertFalse(validator.executeValidateOperator(input));
        }
        Map<String, Object> input = description();
        input.put("grouping", Collections.singletonList(1));
        assertFalse(validator.executeValidateOperator(input));
    }

    @Test
    void rejectsNonTimestampOrderAndMismatchedOutput() {
        Map<String, Object> input = description();
        input.put("rowtimeIndex", 0);
        assertFalse(validator.executeValidateOperator(input));
        input = description();
        input.put("outputTypes", Collections.singletonList("BIGINT"));
        assertFalse(validator.executeValidateOperator(input));
    }

    @Test
    void rejectsUnsupportedTimeAndWindowModes() {
        Map<String, Object> invalidValues = new LinkedHashMap<>();
        invalidValues.put("nativeOperatorKind", "WINDOW_AGGREGATE");
        invalidValues.put("isRowtime", false);
        invalidValues.put("keepLastRow", "true");
        invalidValues.put("windowKind", "SESSION");
        invalidValues.put("shiftTimeZone", "Asia/Shanghai");
        for (Map.Entry<String, Object> invalid : invalidValues.entrySet()) {
            Map<String, Object> input = description();
            input.put(invalid.getKey(), invalid.getValue());
            assertFalse(validator.executeValidateOperator(input));
        }
    }

    @Test
    void rejectsUnsupportedPayloadAndPrecision() {
        for (String type : Arrays.asList("DOUBLE", "BOOLEAN", "DECIMAL128", "ARRAY<BIGINT>",
                "TIMESTAMP_WITHOUT_TIME_ZONE(9)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)")) {
            Map<String, Object> input = description();
            input.put("inputTypes", Arrays.asList("BIGINT", type, "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                    "TIMESTAMP_WITHOUT_TIME_ZONE(3)"));
            input.put("outputTypes", input.get("inputTypes"));
            assertFalse(validator.executeValidateOperator(input), type);
        }
    }
}
