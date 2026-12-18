/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * Licensed under the Mulan PSL v2.
 */
package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ValidateTemporalJoinOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Set<String> JOIN_TYPES = new HashSet<>(Arrays.asList("InnerJoin", "LeftOuterJoin"));
    private static final Set<String> ROW_TYPES = new HashSet<>(Arrays.asList(
            "BIGINT", "INTEGER", "BOOLEAN", "VARCHAR", "CHAR",
            "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)"));

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> info) {
        if (!JOIN_TYPES.contains(info.get("joinType"))) {
            return false;
        }
        Object leftKeys = info.get("leftJoinKey");
        Object rightKeys = info.get("rightJoinKey");
        Object leftTypes = info.get("leftInputTypes");
        Object rightTypes = info.get("rightInputTypes");
        Object outputTypes = info.get("outputTypes");
        if (!(leftKeys instanceof List) || !(rightKeys instanceof List)
                || !(leftTypes instanceof List) || !(rightTypes instanceof List)
                || !(outputTypes instanceof List)) {
            return false;
        }
        List<Integer> left = (List<Integer>) leftKeys;
        List<Integer> right = (List<Integer>) rightKeys;
        List<String> leftRows = (List<String>) leftTypes;
        List<String> rightRows = (List<String>) rightTypes;
        if (left.isEmpty() || left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            int l = left.get(i);
            int r = right.get(i);
            if (l < 0 || l >= leftRows.size() || r < 0 || r >= rightRows.size()
                    || !stripNotNull(leftRows.get(l)).equals(stripNotNull(rightRows.get(r)))) {
                return false;
            }
        }
        Object leftTime = info.get("leftTimeAttributeIndex");
        Object rightTime = info.get("rightTimeAttributeIndex");
        if (!(leftTime instanceof Number) || !(rightTime instanceof Number)) {
            return false;
        }
        int leftTimeIndex = ((Number) leftTime).intValue();
        int rightTimeIndex = ((Number) rightTime).intValue();
        if (rightTimeIndex >= 0 && (leftTimeIndex < 0 || leftTimeIndex >= leftRows.size()
                || rightTimeIndex >= rightRows.size())) {
            return false;
        }
        if (rightTimeIndex < -1) {
            return false;
        }
        for (List<String> types : getDataTypes(info, "leftInputTypes", "rightInputTypes", "outputTypes")) {
            for (String type : types) {
                String normalized = stripNotNull(type);
                if (normalized.startsWith("VARCHAR(")) {
                    normalized = "VARCHAR";
                }
                if (!ROW_TYPES.contains(normalized)) {
                    return false;
                }
            }
        }
        Object condition = info.get("nonEquiCondition");
        return condition == null || (condition instanceof Map
                && ValidateCalcOPStrategy.validateCalcExpr(
                        (Map<String, Object>) condition, ((List<?>) outputTypes).size()));
    }
}
