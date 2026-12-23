/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateWatermarkOPStrategyTest {
    private Map<String, Object> plan(String payloadType) {
        Map<String, Object> field = new HashMap<>();
        field.put("exprType", "FIELD_REFERENCE");
        field.put("colVal", 2);
        field.put("dataType", 20);

        Map<String, Object> plan = new HashMap<>();
        plan.put("inputTypes", Arrays.asList(
                payloadType, "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL"));
        plan.put("outputTypes", plan.get("inputTypes"));
        plan.put("rowtimeFieldIndex", 2);
        plan.put("config", field);

        plan.put("intervalSecond", 0);
        return plan;
    }

    @Test
    void directReferenceRequiresExplicitDelay() {
        Map<String, Object> plan = plan("DOUBLE");
        plan.remove("intervalSecond");
        assertFalse(new ValidateWatermarkOPStrategy().executeValidateOperator(plan));
    }

    @Test
    void computedTimestampAllowsDoublePayload() {
        // The upstream Calc has already materialized ts_eval = COALESCE(c_timestamp3_a, epoch).
        assertTrue(new ValidateWatermarkOPStrategy().executeValidateOperator(plan("DOUBLE")));
    }

    @Test
    void allowsNonNullableDoublePayload() {
        assertTrue(new ValidateWatermarkOPStrategy().executeValidateOperator(plan("DOUBLE NOT NULL")));
    }
}
