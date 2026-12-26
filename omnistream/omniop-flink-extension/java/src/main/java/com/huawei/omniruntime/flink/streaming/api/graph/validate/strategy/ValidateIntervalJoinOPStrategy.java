/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ValidateIntervalJoinOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(ValidateIntervalJoinOPStrategy.class);
    private static final Set<String> SUPPORT_JOIN_TYPE =
            new HashSet<>(Arrays.asList("InnerJoin", "LeftOuterJoin", "RightOuterJoin", "FullOuterJoin"));
    private static final Set<String> COMPARISON_OPERATORS = new HashSet<>(Arrays.asList(
            "EQUAL",
            "NOT_EQUAL",
            "LESS_THAN",
            "LESS_THAN_OR_EQUAL",
            "GREATER_THAN",
            "GREATER_THAN_OR_EQUAL"));
    // Native row codegen functions that accept BOOLEAN arguments. Any other function with a
    // BOOLEAN argument has no matching native codegen signature, so it must fall back instead of
    // failing inside RowTimeIntervalJoinFunction::open().
    private static final Set<String> SUPPORTED_BOOLEAN_ARG_FUNCTIONS = new HashSet<>(Arrays.asList(
            "is_true", "is_false", "is_not_true", "is_not_false"));

    // RowTimeIntervalJoin is a single operator that handles every join type (Inner/Left/Right/Full)
    // through a runtime flag; inner and outer share the exact same output/copy path. Therefore the
    // ordinary-column policy is unified across all join types (no WindowJoin-style inner/outer split).
    private static final Set<String> INTERVAL_JOIN_EXTRA_SUPPORT_DATA_TYPE =
            new HashSet<>(Collections.singletonList("DATE"));
    // DECIMAL is not allowed as an ordinary column regardless of the join type.
    private static final Set<String> INTERVAL_JOIN_DENY_DATA_TYPE =
            new HashSet<>(Arrays.asList("DECIMAL64", "DECIMAL128", "DATE64"));
    // Nanosecond timestamps cannot be represented by the int64 millis layout this operator assumes,
    // so they must fall back even though TIMESTAMP_WITHOUT_TIME_ZONE(9) exists in the shared set.
    private static final Set<String> INTERVAL_JOIN_NANOSECOND_TIMESTAMP =
            new HashSet<>(Arrays.asList(
                    "TIMESTAMP_WITHOUT_TIME_ZONE(9)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)"));
    private static final String TIMESTAMP_WITH_TIME_ZONE_PREFIX = "TIMESTAMP_WITH_TIME_ZONE(";
    private static final String INTERVAL_PREFIX = "INTERVAL";
    // RowTimeIntervalJoin time columns are TIMESTAMP(p)/TIMESTAMP_LTZ(p), p in [0,3]. The shared
    // whitelist only has TIMESTAMP_WITH_LOCAL_TIME_ZONE(3); allow the other LTZ precisions
    // (0/1/2) only at the time-column positions so ordinary columns keep the narrower policy.
    private static final String TIMESTAMP_LTZ_REGEX =
            "^TIMESTAMP_WITH_LOCAL_TIME_ZONE\\([0-3]\\)$";

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        Object operatorMarker = operatorInfoMap.get("operator");
        boolean isProcTime = "ProcTimeIntervalJoin".equals(operatorMarker);
        if (!isProcTime && !"RowTimeIntervalJoin".equals(operatorMarker)) {
            LOG.warn(
                    "IntervalJoin operator marker is neither RowTimeIntervalJoin nor ProcTimeIntervalJoin: {}",
                    operatorMarker);
            return false;
        }

        Object isEventTime = operatorInfoMap.get("isEventTime");
        if (!(isEventTime instanceof Boolean) || ((Boolean) isEventTime) == isProcTime) {
            LOG.warn(
                    "IntervalJoin isEventTime does not match operator marker: marker={}, isEventTime={}",
                    operatorMarker,
                    isEventTime);
            return false;
        }

        Object joinTypeObj = operatorInfoMap.get("joinType");
        if (!(joinTypeObj instanceof String) || !SUPPORT_JOIN_TYPE.contains(joinTypeObj.toString())) {
            LOG.warn("IntervalJoin joinType is not supported: {}", joinTypeObj);
            return false;
        }

        List<Integer> leftJoinKey = (List<Integer>) operatorInfoMap.get("leftJoinKey");
        List<Integer> rightJoinKey = (List<Integer>) operatorInfoMap.get("rightJoinKey");
        List<String> leftInputTypes = (List<String>) operatorInfoMap.get("leftInputTypes");
        List<String> rightInputTypes = (List<String>) operatorInfoMap.get("rightInputTypes");
        Integer leftTimeIndex = isProcTime ? -1 : getInteger(operatorInfoMap.get("leftTimeIndex"));
        Integer rightTimeIndex = isProcTime ? -1 : getInteger(operatorInfoMap.get("rightTimeIndex"));
        Long leftLowerBound = getLong(operatorInfoMap.get("leftLowerBound"));
        Long leftUpperBound = getLong(operatorInfoMap.get("leftUpperBound"));

        if (leftJoinKey == null || rightJoinKey == null || leftJoinKey.isEmpty()
                || leftJoinKey.size() != rightJoinKey.size()) {
            LOG.warn("IntervalJoin equi join keys are empty or mismatched");
            return false;
        }
        if (leftInputTypes == null || rightInputTypes == null
                || leftInputTypes.isEmpty() || rightInputTypes.isEmpty()) {
            LOG.warn("IntervalJoin input types are missing or empty");
            return false;
        }
        if ((!isProcTime && (leftTimeIndex == null || rightTimeIndex == null))
                || leftLowerBound == null || leftUpperBound == null) {
            LOG.warn("IntervalJoin time index or window bounds are missing");
            return false;
        }
        // Negative (inverted) windows are already rewritten by the planner into Filter/Pad
        // pipelines (StreamExecIntervalJoin#createNegativeWindowSizeJoin); this gate is a
        // defensive check so such a config never reaches the native operator.
        if (leftUpperBound - leftLowerBound < 0) {
            LOG.warn("IntervalJoin negative window size is not supported natively");
            return false;
        }
        if (isProcTime) {
            // Processing-time interval join uses the system clock, not a row time column.
            leftTimeIndex = -1;
            rightTimeIndex = -1;
        } else {
            if (leftTimeIndex < 0 || leftTimeIndex >= leftInputTypes.size()
                    || rightTimeIndex < 0 || rightTimeIndex >= rightInputTypes.size()) {
                LOG.warn("IntervalJoin time index is out of range");
                return false;
            }
            // Flink rowtime is always TIMESTAMP(p)/TIMESTAMP_LTZ(p) with p in [0, 3]. BIGINT can
            // never be produced as a Flink rowtime attribute, so it must not be accepted as a
            // time column.
            if (!isSupportTimeType(leftInputTypes.get(leftTimeIndex))
                    || !isSupportTimeType(rightInputTypes.get(rightTimeIndex))) {
                LOG.warn("IntervalJoin time column type is not supported");
                return false;
            }
        }

        // Equi join keys use the same shared key-type policy as WindowJoin (validateJoinKeyType).
        for (int i = 0; i < leftJoinKey.size(); i++) {
            Integer leftKey = leftJoinKey.get(i);
            Integer rightKey = rightJoinKey.get(i);
            if (leftKey < 0 || leftKey >= leftInputTypes.size()
                    || rightKey < 0 || rightKey >= rightInputTypes.size()) {
                LOG.warn("IntervalJoin join key index is out of range");
                return false;
            }
            if (!validateJoinKeyType(leftInputTypes.get(leftKey), rightInputTypes.get(rightKey))) {
                LOG.warn("The equiCondition of IntervalJoin is not supported");
                return false;
            }
        }

        // The non-equi condition belongs to the join function, not to the RowTimeIntervalJoin
        // operator description. A legacy top-level nonEquiCondition is rejected so an unreplanned
        // description cannot silently change the native join semantics.
        Object joinFunctionObj = operatorInfoMap.get("joinFunction");
        Object condition = null;
        if (joinFunctionObj instanceof Map) {
            condition = ((Map<String, Object>) joinFunctionObj).get("nonEquiCondition");
        } else if (joinFunctionObj != null) {
            LOG.warn("IntervalJoin joinFunction description is not an object: {}", joinFunctionObj);
            return false;
        } else if (operatorInfoMap.get("nonEquiCondition") != null) {
            LOG.warn("IntervalJoin legacy top-level nonEquiCondition is not supported; fall back.");
            return false;
        }
        if (condition != null) {
            if (!(condition instanceof Map)
                    || !nonEquiConditionCheck(
                            (Map<String, Object>) condition,
                            leftInputTypes.size() + rightInputTypes.size())) {
                LOG.warn("The nonEquiCondition of IntervalJoin is not supported");
                return false;
            }
        }

        // The ordinary-column policy is identical for every join type: RowTimeIntervalJoin has a
        // single native implementation shared by inner and outer joins.
        List<List<String>> dataTypes =
                getDataTypes(operatorInfoMap, "leftInputTypes", "rightInputTypes", "outputTypes");
        return validateIntervalJoinDataTypes(dataTypes, leftTimeIndex, rightTimeIndex);
    }

    private boolean isSupportTimeType(String type) {
        String stripped = stripNotNull(type);
        if (stripped == null) {
            return false;
        }
        return stripped.matches("^TIMESTAMP_WITHOUT_TIME_ZONE\\([0-3]\\)$")
                || stripped.matches("^TIMESTAMP_WITH_LOCAL_TIME_ZONE\\([0-3]\\)$");
    }

    /**
     * Strict non-equi validation identical to WindowJoin: the top-level condition must be a binary
     * expression whose return type is BOOLEAN; the expression shape and operands are then validated
     * by the shared Calc validator so the native JIT never receives an unvalidated condition.
     *
     * <p>Note: the Calc validator does not restrict non-boolean function names. An unregistered
     * function will fail hard in {@code RowTimeIntervalJoinFunction::open()} instead of falling
     * back to Flink. BOOLEAN expressions are validated more strictly below because the native
     * filter codegen assumes typed i1 operands for AND/OR/NOT and boolean comparisons, and has no
     * boolean CAST or boolean IN/BETWEEN kernel.
     */
    private static boolean nonEquiConditionCheck(Map<String, Object> condition, int inputSize) {
        if (condition == null || !"BINARY".equals(condition.get("exprType"))) {
            LOG.warn("IntervalJoin non-equi condition must be a binary expression. exprType = {}",
                    condition == null ? null : condition.get("exprType"));
            return false;
        }
        if (!RexTypeToIdMap.get("BOOLEAN").equals(condition.get("returnType"))) {
            LOG.warn("IntervalJoin non-equi condition return type must be BOOLEAN.");
            return false;
        }
        if (!ValidateCalcOPStrategy.validateCalcExpr(condition, inputSize)) {
            return false;
        }
        return validateBooleanSemantics(condition);
    }

    /**
     * Validates BOOLEAN expression shapes so the native JIT only receives descriptors whose types
     * are consistent with its i1 codegen:
     *
     * <ul>
     *   <li>AND/OR/NOT operands must be BOOLEAN (Flink {@code requireBoolean} equivalent).</li>
     *   <li>Comparisons involving BOOLEAN must have BOOLEAN on both sides.</li>
     *   <li>Boolean CASTs are limited to the identity CAST(BOOLEAN AS BOOLEAN); native has no
     *       BOOLEAN&lt;-&gt;numeric/string CAST kernel.</li>
     *   <li>Boolean IN/BETWEEN and functions taking BOOLEAN arguments outside the native boolean
     *       function set fall back to Flink.</li>
     * </ul>
     */
    @SuppressWarnings("unchecked")
    private static boolean validateBooleanSemantics(Object node) {
        if (node instanceof List) {
            for (Object child : (List<?>) node) {
                if (!validateBooleanSemantics(child)) {
                    return false;
                }
            }
            return true;
        }
        if (!(node instanceof Map)) {
            return true;
        }
        Map<String, Object> expr = (Map<String, Object>) node;
        if (!validateBooleanNodeRules(expr)) {
            return false;
        }
        for (Object child : expr.values()) {
            if (child instanceof Map || child instanceof List) {
                if (!validateBooleanSemantics(child)) {
                    return false;
                }
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private static boolean validateBooleanNodeRules(Map<String, Object> expr) {
        Object exprTypeObj = expr.get("exprType");
        if (!(exprTypeObj instanceof String)) {
            return true;
        }
        switch ((String) exprTypeObj) {
            case "BINARY": {
                Object operatorObj = expr.get("operator");
                String operator = operatorObj instanceof String ? (String) operatorObj : null;
                Object left = expr.get("left");
                Object right = expr.get("right");
                if ("AND".equals(operator) || "OR".equals(operator)) {
                    if (!isBooleanExpression(left) || !isBooleanExpression(right)) {
                        LOG.warn("IntervalJoin {} operands must be BOOLEAN.", operator);
                        return false;
                    }
                } else if (operator != null && COMPARISON_OPERATORS.contains(operator)) {
                    boolean leftBoolean = isBooleanExpression(left);
                    boolean rightBoolean = isBooleanExpression(right);
                    if (leftBoolean != rightBoolean) {
                        LOG.warn("IntervalJoin boolean comparison must have BOOLEAN operands on both sides.");
                        return false;
                    }
                } else if (isBooleanExpression(left) || isBooleanExpression(right)) {
                    LOG.warn("IntervalJoin binary operator {} does not support BOOLEAN operands.", operator);
                    return false;
                }
                return true;
            }
            case "UNARY": {
                Object operatorObj = expr.get("operator");
                String operator = operatorObj instanceof String ? (String) operatorObj : null;
                Object operand = expr.get("expr");
                if ("NOT".equals(operator)) {
                    if (!isBooleanExpression(operand)) {
                        LOG.warn("IntervalJoin NOT operand must be BOOLEAN.");
                        return false;
                    }
                } else if (isBooleanExpression(operand) || isBooleanType(expr.get("returnType"))) {
                    LOG.warn("IntervalJoin unary operator {} does not support BOOLEAN.", operator);
                    return false;
                }
                return true;
            }
            case "LITERAL": {
                if (isBooleanType(expr.get("dataType"))
                        && !Boolean.TRUE.equals(expr.get("isNull"))
                        && !(expr.get("value") instanceof Boolean)) {
                    LOG.warn("IntervalJoin BOOLEAN literal value must be a JSON boolean.");
                    return false;
                }
                return true;
            }
            case "FUNCTION": {
                Object nameObj = expr.get("function_name");
                String functionName = nameObj instanceof String ? (String) nameObj : null;
                Object argsObj = expr.get("arguments");
                List<?> args = argsObj instanceof List ? (List<?>) argsObj : Collections.emptyList();
                if ("CAST".equals(functionName) && args.size() == 1) {
                    boolean argBoolean = isBooleanExpression(args.get(0));
                    boolean returnBoolean = isBooleanType(expr.get("returnType"));
                    if ((argBoolean || returnBoolean) && !(argBoolean && returnBoolean)) {
                        LOG.warn("IntervalJoin BOOLEAN CAST is only supported as an identity cast.");
                        return false;
                    }
                    return true;
                }
                for (Object arg : args) {
                    if (isBooleanExpression(arg)
                            && (functionName == null
                                    || !SUPPORTED_BOOLEAN_ARG_FUNCTIONS.contains(functionName))) {
                        LOG.warn("IntervalJoin function {} does not support BOOLEAN arguments natively.",
                                functionName);
                        return false;
                    }
                }
                return true;
            }
            case "IN": {
                Object argsObj = expr.get("arguments");
                if (argsObj instanceof List && !((List<?>) argsObj).isEmpty()
                        && isBooleanExpression(((List<?>) argsObj).get(0))) {
                    LOG.warn("IntervalJoin IN over BOOLEAN is not supported natively.");
                    return false;
                }
                return true;
            }
            case "BETWEEN": {
                if (isBooleanExpression(expr.get("value"))) {
                    LOG.warn("IntervalJoin BETWEEN over BOOLEAN is not supported natively.");
                    return false;
                }
                return true;
            }
            case "MULTIPLE_AND_OR": {
                Object conditionsObj = expr.get("conditions");
                if (conditionsObj instanceof List) {
                    for (Object condition : (List<?>) conditionsObj) {
                        if (!isBooleanExpression(condition)) {
                            LOG.warn("IntervalJoin MULTIPLE_AND_OR conditions must be BOOLEAN.");
                            return false;
                        }
                    }
                }
                return true;
            }
            default:
                return true;
        }
    }

    private static boolean isBooleanExpression(Object node) {
        if (!(node instanceof Map)) {
            return false;
        }
        return isBooleanType(expressionTypeId((Map<?, ?>) node));
    }

    private static Object expressionTypeId(Map<?, ?> expr) {
        Object dataType = expr.get("dataType");
        return dataType != null ? dataType : expr.get("returnType");
    }

    private static boolean isBooleanType(Object typeId) {
        return RexTypeToIdMap.get("BOOLEAN").equals(typeId);
    }

    /**
     * Unified ordinary-column type policy shared by every join type.
     *
     * <p>Allow the shared whitelist plus DATE; reject DECIMAL, TIMESTAMP WITH TIME ZONE, INTERVAL,
     * nanosecond timestamps (p=9), and any type absent from the shared whitelist (DOUBLE, FLOAT,
     * SMALLINT/TINYINT, BINARY/VARBINARY, container types, ...).
     *
     * <p>The only extra allowance is {@code TIMESTAMP_WITH_LOCAL_TIME_ZONE(p)} with p in [0, 3] at
     * the time-column positions (left/right inputs and their output copies) so every Flink rowtime
     * attribute type is accepted without widening the shared whitelist or enabling LTZ(0/1/2) as a
     * regular data column.
     */
    private boolean validateIntervalJoinDataTypes(
            List<List<String>> dataTypesList, int leftTimeIndex, int rightTimeIndex) {
        if (dataTypesList == null || dataTypesList.contains(null)) {
            LOG.warn("IntervalJoin input/output types are missing");
            return false;
        }
        int leftFieldCount = dataTypesList.get(0).size();
        for (int listIndex = 0; listIndex < dataTypesList.size(); listIndex++) {
            List<String> dataTypes = dataTypesList.get(listIndex);
            for (int column = 0; column < dataTypes.size(); column++) {
                boolean isTimeColumn = isTimeColumnPosition(
                        listIndex, column, leftTimeIndex, rightTimeIndex, leftFieldCount);
                if (!isIntervalJoinDataTypeSupported(dataTypes.get(column), isTimeColumn)) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean isTimeColumnPosition(
            int listIndex, int column, int leftTimeIndex, int rightTimeIndex, int leftFieldCount) {
        // A negative index means "this input has no time column" (e.g. processing-time join).
        // Guard every comparison so a -1 can never alias a real column, in particular the
        // output position leftFieldCount + (-1) == leftFieldCount - 1.
        if (listIndex == 0) {
            return leftTimeIndex >= 0 && column == leftTimeIndex;
        }
        if (listIndex == 1) {
            return rightTimeIndex >= 0 && column == rightTimeIndex;
        }
        if (listIndex == 2) {
            return (leftTimeIndex >= 0 && column == leftTimeIndex)
                    || (rightTimeIndex >= 0 && column == leftFieldCount + rightTimeIndex);
        }
        return false;
    }

    private boolean isIntervalJoinDataTypeSupported(String originalType, boolean isTimeColumn) {
        if (originalType == null) {
            LOG.info("IntervalJoin null data type");
            return false;
        }
        String type = stripNotNull(originalType);

        if (type.matches("^VARCHAR\\([^)]*\\)$")) {
            type = "VARCHAR";
        }

        if (type.matches("^DECIMAL64\\([^)]*\\)$")) {
            type = "DECIMAL64";
        }

        if (type.matches("^DECIMAL128\\([^)]*\\)$")) {
            type = "DECIMAL128";
        }

        if (INTERVAL_JOIN_DENY_DATA_TYPE.contains(type)
                || INTERVAL_JOIN_NANOSECOND_TIMESTAMP.contains(type)
                || type.startsWith(TIMESTAMP_WITH_TIME_ZONE_PREFIX)
                || type.startsWith(INTERVAL_PREFIX)) {
            LOG.info("IntervalJoin unsupported data type: '{}' (original: '{}')",
                    type, originalType);
            return false;
        }

        boolean supported =
                SUPPORT_DATA_TYPE.contains(type)
                        || INTERVAL_JOIN_EXTRA_SUPPORT_DATA_TYPE.contains(type);
        if (!supported && isTimeColumn && type.matches(TIMESTAMP_LTZ_REGEX)) {
            supported = true;
        }
        if (!supported) {
            LOG.info("IntervalJoin unsupported data type: '{}' (original: '{}')",
                    type, originalType);
            return false;
        }
        return true;
    }

    private Integer getInteger(Object value) {
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return null;
    }

    private Long getLong(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        return null;
    }
}
