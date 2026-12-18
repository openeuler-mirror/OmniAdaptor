/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateWatermarkOPStrategyTest {
    @Test
    void directReferenceRequiresExplicitDelay() {
        Map<String, Object> field = new HashMap<>();
        field.put("exprType", "FIELD_REFERENCE");
        field.put("colVal", 0);
        field.put("dataType", 20);

        Map<String, Object> plan = new HashMap<>();
        plan.put("inputTypes", Collections.singletonList("TIMESTAMP_WITHOUT_TIME_ZONE(3)"));
        plan.put("outputTypes", plan.get("inputTypes"));
        plan.put("rowtimeFieldIndex", 0);
        plan.put("config", field);

        ValidateWatermarkOPStrategy validator = new ValidateWatermarkOPStrategy();
        assertFalse(validator.executeValidateOperator(plan));
        plan.put("intervalSecond", 0);
        assertTrue(validator.executeValidateOperator(plan));
    }
}
