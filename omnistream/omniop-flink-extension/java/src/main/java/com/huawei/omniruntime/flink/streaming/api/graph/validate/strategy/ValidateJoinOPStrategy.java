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
 */

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import static org.apache.flink.util.Preconditions.checkState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ValidateJoinOPStrategy extends AbstractValidateOperatorStrategy {

    private static final Logger LOG = LoggerFactory.getLogger(ValidateJoinOPStrategy.class);
    // LeftSemiJoin (EXISTS) / LeftAntiJoin (NOT EXISTS) share StreamingSemiAntiJoinOperator.
    private static final Set<String> SUPPORT_JOIN_TYPE =
        new HashSet<>(Arrays.asList("InnerJoin", "LeftOuterJoin", "RightOuterJoin", "FullOuterJoin", "LeftSemiJoin", "LeftAntiJoin"));

    private static boolean nonEquiConditionCheck(Map<String, Object> condition, int inputSize) {
        checkState(condition.get("exprType") instanceof String);
        String exprType = (String) condition.get("exprType");
        if (exprType.equals("BINARY")) {
            if (!condition.get("returnType").equals(RexTypeToIdMap.get("BOOLEAN"))) {
                LOG.warn("Expression type is binary, but return type is not a boolean");
                return false;
            }
            return ValidateCalcOPStrategy.validateCalcExpr(condition, inputSize);
        }

        if (exprType.equals("INVALID") || exprType == null) {
            return false;
        }
        if (exprType.equals("FIELD_ACCESS")) {
            return false;
        }

        return true;
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        // Checks if join type is valid
        String joinType = operatorInfoMap.get("joinType").toString();
        if (!SUPPORT_JOIN_TYPE.contains(joinType)) {
            return false;
        }
        List<Integer> leftJoinKey = (List<Integer>) operatorInfoMap.get("leftJoinKey");
        List<Integer> rightJoinKey = (List<Integer>) operatorInfoMap.get("rightJoinKey");
        List<String> leftInputTypes = (List<String>) operatorInfoMap.get("leftInputTypes");
        List<String> rightInputTypes = (List<String>) operatorInfoMap.get("rightInputTypes");
        List<String> outputTypes = (List<String>) operatorInfoMap.get("outputTypes");

        if (leftJoinKey.size() != rightJoinKey.size()) {
            LOG.warn("Join key counts do not match");
            return false;
        }
        Object condition = operatorInfoMap.get("nonEquiCondition");
        if (leftJoinKey.isEmpty()
                && (!Integer.valueOf(1).equals(operatorInfoMap.get("joinParallelism"))
                || condition != null
                || !("InnerJoin".equals(joinType) || "LeftOuterJoin".equals(joinType)))) {
            LOG.warn("Join without equi keys requires a single-subtask inner or left outer join with ON TRUE");
            return false;
        }

        for (int i = 0; i < leftJoinKey.size(); i++) {
            if (!validateJoinKeyType(leftInputTypes.get(leftJoinKey.get(i)), rightInputTypes.get(rightJoinKey.get(i)))) {
                LOG.warn("The equiCondition of Join is not supported");
                return false;
            }
        }

        // Checks if inputSpec is allowed.
        // The native join state view (InputSideHasNoUniqueKey) stores records as a
        // per-(joinKey, recordHash) count map, which is a superset of the
        // JoinKeyContainsUniqueKey semantics (each key maps to exactly one record,
        // i.e. count is always 1). Therefore JoinKeyContainsUniqueKey inputs --
        // e.g. the deduplicated subquery side produced by IN (subquery) rewrites --
        // are handled correctly by the generic NoUniqueKey path.
        // InputSideHasUniqueKey inputs are also covered: update/retract messages carry the
        // full old row, so locating state entries by row content is equivalent to locating
        // them by unique key, and the per-row count stays 1 for unique-key inputs.
        if (!operatorInfoMap.get("leftInputSpec").equals("NoUniqueKey")
                && !operatorInfoMap.get("leftInputSpec").equals("JoinKeyContainsUniqueKey")
                && !operatorInfoMap.get("leftInputSpec").equals("InputSideHasUniqueKey")) {
            LOG.warn("leftInputSpec only supports NoUniqueKey/JoinKeyContainsUniqueKey/InputSideHasUniqueKey");
            return false;
        }

        if (!operatorInfoMap.get("rightInputSpec").equals("NoUniqueKey")
                && !operatorInfoMap.get("rightInputSpec").equals("JoinKeyContainsUniqueKey")
                && !operatorInfoMap.get("rightInputSpec").equals("InputSideHasUniqueKey")) {
            LOG.warn("rightInputSpec only supports NoUniqueKey/JoinKeyContainsUniqueKey/InputSideHasUniqueKey");
            return false;
        }

        // Checks if condition is valid
        if (condition != null) {
            // v1: semi/anti join supports equi-key only (numAssociate tracking assumes key-only match);
            // non-equi semi/anti falls back to vanilla.
            if (joinType.equals("LeftSemiJoin") || joinType.equals("LeftAntiJoin")) {
                LOG.warn("Semi/anti join supports equi-key only in v1, fall back for non-equi condition");
                return false;
            }
            if (!nonEquiConditionCheck((Map<String, Object>) condition, outputTypes.size())) {
                return false;
            }
        }

        // Checks if data types are valid
        return validateDataTypes(getDataTypes(operatorInfoMap, "leftInputTypes", "rightInputTypes", "outputTypes"));
    }
}
