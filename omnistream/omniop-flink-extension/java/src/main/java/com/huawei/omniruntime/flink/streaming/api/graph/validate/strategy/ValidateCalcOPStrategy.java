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

import org.apache.flink.util.CollectionUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class ValidateCalcOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(ValidateCalcOPStrategy.class);
    private static final String DATETIME_PLUS_DAY_TIME = "datetime_plus_day_time";
    private static final String DATETIME_MINUS_DAY_TIME = "datetime_minus_day_time";

    // Calc 算子在 AbstractValidateOperatorStrategy 共享白名单之外额外接受的类型。
    // 注意：TIME 未加入——OmniOperator 的比较运算(codegen 类型分发与向量化签名)都无 TIME 支持，
    // 放进白名单会让 TIME 比较链下推 native 后崩溃或算错，必须回退 vanilla。
    private static final Set<String> CALC_EXTRA_SUPPORT_DATA_TYPE = new HashSet<>(Arrays.asList(
            "DOUBLE",
            "DATE",
            "CHAR",
            "MAP",
            "BINARY",
            "VARBINARY"));

    private static final Set<String> SUPPORT_BINARYOP_NAME = new HashSet<>(Arrays.asList(
            "OR",
            "AND",
            "ADD",
            "SUBTRACT",
            "MULTIPLY",
            "TRY_MULTIPLY",
            "DIVIDE",
            "MODULUS",
            "GREATER_THAN",
            "GREATER_THAN_OR_EQUAL",
            "LESS_THAN",
            "LESS_THAN_OR_EQUAL",
            "EQUAL",
            "NOT_EQUAL",
            "DATE_FORMAT",
            "count_char"));
    private static final Set<String> SUPPORT_UNARYOP_NAME = new HashSet<>(Arrays.asList("CAST", "NEGATION", "NOT", "POSITIVE"));

     /**
     * Calc-only type validation: shared whitelist plus CALC_EXTRA_SUPPORT_DATA_TYPE.
     */
    @Override
    public boolean validateDataTypes(List<List<String>> dataTypesList) {
        return dataTypesList.stream()
                .flatMap(List::stream)
                .allMatch(type -> {
                    type = stripNotNull(type);

                    if (type.matches("^VARCHAR\\([^)]*\\)$")) {
                        type = "VARCHAR";
                        LOG.info("converted to VARCHAR");
                    }

                    if (type.matches("^CHAR\\([^)]*\\)$")) {
                        type = "CHAR";
                        LOG.info("converted to CHAR");
                    }

                    if (type.matches("^BINARY\\([^)]*\\)$")) {
                        type = "BINARY";
                        LOG.info("converted to BINARY");
                    }

                    if (type.matches("^VARBINARY\\([^)]*\\)$")) {
                        type = "VARBINARY";
                        LOG.info("converted to VARBINARY");
                    }

                    if (type.matches("^DECIMAL64\\([^)]*\\)$")) {
                        type = "DECIMAL64";
                        LOG.info("converted to DECIMAL64");
                    }

                    if (type.matches("^DECIMAL128\\([^)]*\\)$")) {
                        type = "DECIMAL128";
                        LOG.info("converted to DECIMAL128");
                    }
                    if (!SUPPORT_DATA_TYPE.contains(type) && !CALC_EXTRA_SUPPORT_DATA_TYPE.contains(type)) {
                        LOG.info("The data type {} is not supported.", type);
                        return false;
                    }
                    return true;
                });
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        // check input/output fields.
        int inputSize = 0;
        List<String> inputTypes;
        if (operatorInfoMap.containsKey("inputTypes")) {
            inputTypes = (List<String>) operatorInfoMap.get("inputTypes");
            if (inputTypes == null) {
                return false;
            }
            inputSize = inputTypes.size();
        } else {
            LOG.info("Missing inputTypes field.");
            return false;
        }
        List<String> outputTypes;
        if (operatorInfoMap.containsKey("outputTypes")) {
            outputTypes = (List<String>) operatorInfoMap.get("outputTypes");
            if (CollectionUtil.isNullOrEmpty(outputTypes)) {
                return false;
            }
        } else {
            LOG.info("Missing outputTypes field.");
            return false;
        }

        // check indices
        List<Map<String, Object>> indicesList = (List<Map<String, Object>>) operatorInfoMap.get("indices");
        if (CollectionUtil.isNullOrEmpty(indicesList)) {
            return false;
        }
        // if any map in the indicesList is null or empty,this calc is not supported
        boolean support = indicesList.stream().noneMatch(CollectionUtil::isNullOrEmpty);
        if (!support) {
            return false;
        }

        // Projection pushdown can remove all source columns for a constant SELECT.
        if (inputSize == 0 && (operatorInfoMap.get("condition") != null
                || !indicesList.stream().allMatch(expr -> "LITERAL".equals(expr.get("exprType"))))) {
            return false;
        }
        for (Map<String, Object> indexmap : indicesList) {
            if (!validateCalcProjectionExpr(indexmap, inputSize)) {
                return false;
            }
        }

        // check condition
        if (operatorInfoMap.containsKey("condition")) {
            Map<String, Object> conditionMap = (Map<String, Object>) operatorInfoMap.get("condition");
            if ((conditionMap != null) && !validateCalcExpr(conditionMap, inputSize)) {
                return false;
            }
        }
        // check dataTypes
        return validateDataTypes(Collections.singletonList(inputTypes))
                && validateCalcOutputDataTypes(outputTypes);
    }

    private static boolean isIntervalOutputType(String type) {
        return type != null && type.matches("^INTERVAL(?: |_).*$");
    }

    private boolean validateCalcOutputDataTypes(List<String> outputTypes) {
        List<String> nonIntervalOutputTypes = outputTypes.stream()
                .filter(type -> !isIntervalOutputType(type))
                .collect(Collectors.toList());
        return validateDataTypes(Collections.singletonList(nonIntervalOutputTypes));
    }


    private static boolean validateCalcExprMaps(int inputSize, String operatorType, Object... exprMaps) {
        for (Object exprMap : exprMaps) {
            if (exprMap instanceof Map) {
                // recursive call validateCalcExpr
                if (!validateCalcExpr((Map<String, Object>) exprMap, inputSize)) {
                    return false;
                }
            } else {
                LOG.info("ERROR: Cannot parse the right expr in a expression: {}", operatorType);
                return false;
            }
        }
        return true;
    }

    private static boolean hasType(Object expression, Object typeId) {
        if (!(expression instanceof Map)) {
            return false;
        }
        Map<?, ?> expressionMap = (Map<?, ?>) expression;
        return typeId.equals(expressionMap.get("dataType")) || typeId.equals(expressionMap.get("returnType"));
    }

    private static boolean isIntervalTypeId(Object typeId) {
        return RexTypeToIdMap.get("INTERVAL_MONTH").equals(typeId)
                || RexTypeToIdMap.get("INTERVAL_DAY").equals(typeId);
    }

    private static boolean isIntervalTypedExpression(Map<String, Object> exprMap) {
        return isIntervalTypeId(exprMap.get("dataType"))
                || isIntervalTypeId(exprMap.get("returnType"));
    }

    private static boolean isIntervalLiteral(Object expression, Object typeId) {
        if (!(expression instanceof Map)) {
            return false;
        }
        Map<?, ?> literal = (Map<?, ?>) expression;
        return "LITERAL".equals(literal.get("exprType")) && isIntervalTypeId(typeId) && typeId.equals(literal.get("dataType"))
                && (Boolean.TRUE.equals(literal.get("isNull"))
                    || (Boolean.FALSE.equals(literal.get("isNull")) && literal.get("value") instanceof Number));
    }

    private static boolean validateIntervalCase(Map<String, Object> exprMap, int inputSize) {
        Object type = exprMap.get("returnType");
        if (!isIntervalTypeId(type) || !(exprMap.get("numOfCases") instanceof Integer)
                || !isIntervalLiteral(exprMap.get("else"), type)) {
            return false;
        }
        int count = (Integer) exprMap.get("numOfCases");
        for (int i = 1; i <= count; i++) {
            Object branch = exprMap.get("Case" + i);
            if (!(branch instanceof Map)) {
                return false;
            }
            Map<?, ?> clause = (Map<?, ?>) branch;
            Object condition = clause.get("when");
            if (!"WHEN".equals(clause.get("exprType")) || !type.equals(clause.get("returnType"))
                    || !isIntervalLiteral(clause.get("result"), type) || !(condition instanceof Map)
                    || !validateCalcExpr((Map<String, Object>) condition, inputSize)) {
                return false;
            }
        }
        return count > 0;
    }

    private static boolean validateCalcProjectionExpr(Map<String, Object> exprMap, int inputSize) {
        if (isIntervalTypedExpression(exprMap)) {
            if ("SWITCH_GENERAL".equals(exprMap.get("exprType"))) {
                return validateIntervalCase(exprMap, inputSize);
            }
            return isIntervalLiteral(exprMap, exprMap.get("dataType"));
        }
        return validateCalcExpr(exprMap, inputSize);
    }

    private static boolean validateTimestampDayTimeFunction(Map<String, Object> exprMap) {
        Object argumentsObject = exprMap.get("arguments");
        if (!(argumentsObject instanceof List)) {
            return false;
        }
        List<?> arguments = (List<?>) argumentsObject;
        if (arguments.size() != 2) {
            return false;
        }
        Object longId = RexTypeToIdMap.get("BIGINT");
        Object dateId = RexTypeToIdMap.get("INTEGER"); // DATE is encoded as epoch days.
        Object result = exprMap.get("returnType");
        boolean timestamp = hasType(arguments.get(0), longId) && longId.equals(result);
        boolean datePlus = DATETIME_PLUS_DAY_TIME.equals(exprMap.get("function_name"))
                && hasType(arguments.get(0), dateId) && (dateId.equals(result) || longId.equals(result));
        if (!timestamp && !datePlus) {
            return false;
        }
        if (!(arguments.get(1) instanceof Map)) {
            return false;
        }
        Map<?, ?> intervalLiteral = (Map<?, ?>) arguments.get(1);
        // value is an int-range interval-millis literal deserialized from JSON via
        // Jackson Map<String,Object>, which yields Integer not Long; accept any Number.
        return "LITERAL".equals(intervalLiteral.get("exprType"))
                && Boolean.FALSE.equals(intervalLiteral.get("isNull"))
                && RexTypeToIdMap.get("BIGINT").equals(intervalLiteral.get("dataType"))
                && intervalLiteral.get("value") instanceof Number;
    }

    /**
     * validateCalcExpr
     *
     * @param exprMap exprMap
     * @param inputSize inputSize
     * @return boolean result
     */
    public static boolean validateCalcExpr(Map<String, Object> exprMap, int inputSize) {
        if (!exprMap.containsKey("exprType")) {
            return false; // If any map doesn't contain "expr", return false
        }
        if (isIntervalTypedExpression(exprMap)) {
            LOG.info("INTERVAL is supported only as a top-level Calc literal projection.");
            return false;
        }
        String exprType = (String) exprMap.get("exprType");
        switch (exprType) {
            case "BINARY":
                String binaryOperatorType = (String) exprMap.get("operator");
                if (!SUPPORT_BINARYOP_NAME.contains(binaryOperatorType)) {
                    return false;
                }
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("left") || !exprMap.containsKey("right")) {
                    return false;
                }
                if (!RexTypeToIdMap.containsValue(exprMap.get("returnType"))) {
                    return false;
                }

                Object leftExpr = exprMap.get("left");
                if (leftExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) leftExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse the left expr in a binary expression: {}", binaryOperatorType);
                    return false;
                }
                Object rightExpr = exprMap.get("right");
                if (rightExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) rightExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse the right expr in a binary expression: {}", binaryOperatorType);
                    return false;
                }
                return true;
            case "UNARY":
                String unaryOperatorType = (String) exprMap.get("operator");
                if (!SUPPORT_UNARYOP_NAME.contains(unaryOperatorType)) {
                    return false;
                }
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("expr")) {
                    return false;
                }
                Object expr = exprMap.get("expr");
                if (expr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) expr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse expr in an unary expression: {}", unaryOperatorType);
                    return false;
                }

                if (!"NOT".equals(unaryOperatorType)) {
                    // we currently only deal with a fake CAST
                    LOG.info("WARNING: CAST/NEGATION might not be supported.");
                }
                return true;
            case "LITERAL":
                if (!exprMap.containsKey("dataType") || !exprMap.containsKey("isNull")) {
                    return false;
                }
                if (!RexTypeToIdMap.containsValue(exprMap.get("dataType"))) {
                    return false;
                }
                if (!(boolean) exprMap.get("isNull") && !exprMap.containsKey("value")) {
                    return false;
                }
                return true;
            case "FIELD_REFERENCE":
                if (!exprMap.containsKey("dataType") || !exprMap.containsKey("colVal")) {
                    return false;
                }
                if (!RexTypeToIdMap.containsValue(exprMap.get("dataType"))) {
                    return false;
                }
                Object colVal = exprMap.get("colVal");
                if (colVal instanceof Integer) {
                    if ((int) colVal < 0 || (int) colVal >= inputSize) {
                        LOG.info("Column value in a FIELD_REFERENCE is out of bound");
                        return false;
                    }
                } else {
                    LOG.info("Cannot parse column value in a FIELD_REFERENCE");
                    return false;
                }
                return true;
            case "SWITCH":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("numOfCases") || !exprMap.containsKey("input") || !exprMap.containsKey("else")) {
                    return false;
                }
                Object inputExpr = exprMap.get("input");
                if (inputExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) inputExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse the input expr in a CASE expression.");
                    return false;
                }
                Object elseExpr = exprMap.get("else");
                if (elseExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) elseExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse the else expr in a CASE expression.");
                    return false;
                }

                Object numOfCases = exprMap.get("numOfCases");
                if (numOfCases instanceof Integer) {
                    int num = (int) numOfCases;
                    for (int i = 1; i <= num; i++) {
                        String caseKey = "Case" + i;
                        if (!exprMap.containsKey(caseKey)) {
                            return false;
                        }
                        Object caseExpr = exprMap.get(caseKey);
                        if (caseExpr instanceof Map) {
                            if (!validateCaseExpr((Map<String, Object>) caseExpr, inputSize)) {
                                return false;
                            }
                        } else {
                            LOG.info("ERROR: Cannot parse the case expr in a CASE expression.");
                            return false;
                        }
                    }
                } else {
                    LOG.info("Cannot parse column numOfCases in a CASE expression");
                    return false;
                }
                return true;
            case "REGEX_EXTRACT":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("input") || !exprMap.containsKey("regex") || !exprMap.containsKey("extract_index")) {
                    return false;
                }
                if (!validateCalcExprMaps(inputSize, "REGEX_EXTRACT", exprMap.get("input"), exprMap.get("regex"), exprMap.get("extract_index"))) {
                    return false;
                }
                return true;
            case "SPLIT_INDEX":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("input") || !exprMap.containsKey("delimiter") || !exprMap.containsKey("extract_index")) {
                    return false;
                }
                if (!validateCalcExprMaps(inputSize, "SPLIT_INDEX", exprMap.get("input"), exprMap.get("delimiter"), exprMap.get("extract_index"))) {
                    return false;
                }
                return true;

            case "FUNCTION":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("exprType") || !exprMap.containsKey("function_name") || !exprMap.containsKey("arguments")) {
                    return false;
                }

                // Validate json_split function signature: 1 STRING argument, STRING return type
                Object functionNameObj = exprMap.get("function_name");
                if (!(functionNameObj instanceof String)) {
                    LOG.info("ERROR: function_name is not a string");
                    return false;
                }
                String functionName = (String) functionNameObj;
                if ((DATETIME_PLUS_DAY_TIME.equals(functionName)
                                || DATETIME_MINUS_DAY_TIME.equals(functionName))
                        && !validateTimestampDayTimeFunction(exprMap)) {
                    LOG.info("Invalid {} internal function signature.", functionName);
                    return false;
                }
                if ("json_split".equals(functionName)) {
                    Object argumentsObj = exprMap.get("arguments");
                    if (!(argumentsObj instanceof List)) {
                        LOG.info("ERROR: json_split arguments is not a list");
                        return false;
                    }
                    List<?> args = (List<?>) argumentsObj;
                    if (args.size() != 1) {
                        LOG.info("ERROR: json_split expects exactly 1 argument, but got {}", args.size());
                        return false;
                    }
                    // Validate return type is VARCHAR (15) or CHAR (16)
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 15 && retType != 16) { // 15=VARCHAR, 16=CHAR
                            LOG.info("ERROR: json_split expects STRING return type, but got typeId {}", retType);
                            return false;
                        }
                    }
                }

                if ("json_query".equals(functionName)) {
                    Object argumentsObj = exprMap.get("arguments");
                    if (!(argumentsObj instanceof List)) {
                        LOG.info("ERROR: json_query arguments is not a list");
                        return false;
                    }
                    List<?> args = (List<?>) argumentsObj;
                    if (args.size() != 2) {
                        LOG.info("ERROR: json_query expects exactly 2 arguments, but got {}", args.size());
                        return false;
                    }
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 15 && retType != 16) {
                            LOG.info("ERROR: json_query expects STRING return type, but got typeId {}", retType);
                            return false;
                        }
                    }
                    if (exprMap.containsKey("wrapperBehavior")
                            && !validateJsonQueryWrapper(exprMap.get("wrapperBehavior"))) {
                        return false;
                    }
                    if (exprMap.containsKey("emptyBehavior")
                            && !validateJsonQueryBehavior(exprMap.get("emptyBehavior"), "emptyBehavior")) {
                        return false;
                    }
                    if (exprMap.containsKey("errorBehavior")
                            && !validateJsonQueryBehavior(exprMap.get("errorBehavior"), "errorBehavior")) {
                        return false;
                    }
                }
                if ("current_timestamp".equals(functionName)) {
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 2) {
                            LOG.info("ERROR: current_timestamp expects LONG return type, but got typeId {}", retType);
                            return false;
                        }
                    }
                }

                if ("current_watermark".equalsIgnoreCase(functionName)) {
                    if (!"current_watermark".equals(functionName)) {
                        LOG.info("ERROR: current_watermark function name must use the native lowercase spelling");
                        return false;
                    }
                    Object argumentsObj = exprMap.get("arguments");
                    if (!(argumentsObj instanceof List) || !((List<?>) argumentsObj).isEmpty()) {
                        LOG.info("ERROR: current_watermark expects an empty arguments list");
                        return false;
                    }
                    if (!Integer.valueOf(2).equals(exprMap.get("returnType"))) {
                        LOG.info("ERROR: current_watermark expects LONG return type, but got {}",
                                exprMap.get("returnType"));
                        return false;
                    }
                }

                if ("date_add_days".equals(functionName)) {
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 2) {
                            LOG.info("ERROR: date_add_days expects LONG return type, but got typeId {}", retType);
                            return false;
                        }
                    }
                }

                if ("timestampadd".equals(functionName)) {
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 20) {
                            LOG.info("ERROR: timestampadd expects TIMESTAMP return type (20), but got typeId {}", retType);
                            return false;
                        }
                    }
                }

                if ("to_timestamp_ltz".equals(functionName)) {
                    Object returnTypeVal = exprMap.get("returnType");
                    if (returnTypeVal instanceof Integer) {
                        int retType = (Integer) returnTypeVal;
                        if (retType != 2) {
                            LOG.info("ERROR: to_timestamp_ltz expects LONG return type, but got typeId {}", retType);
                            return false;
                        }
                    }
                }

                return validateReturnTypeAndArguments(exprMap, inputSize);

            case "COALESCE":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("value1") || !exprMap.containsKey("value2")) {
                    return false;
                }
                if (!validateCalcExprMaps(inputSize, "COALESCE", exprMap.get("value1"), exprMap.get("value2"))) {
                    return false;
                }
                return true;

            case "SWITCH_GENERAL":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("numOfCases") || !exprMap.containsKey("else")) {
                    return false;
                }

                Object elseExpre = exprMap.get("else");
                if (elseExpre instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) elseExpre, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("ERROR: Cannot parse the else expr in a CASE expression.");
                    return false;
                }

                Object numOfCasesG = exprMap.get("numOfCases");
                if (numOfCasesG instanceof Integer) {
                    int num = (int) numOfCasesG;
                    for (int i = 1; i <= num; i++) {
                        String caseKey = "Case" + i;
                        if (!exprMap.containsKey(caseKey)) {
                            return false;
                        }
                        Object caseExpr = exprMap.get(caseKey);
                        if (caseExpr instanceof Map) {
                            if (!validateCaseExpr((Map<String, Object>) caseExpr, inputSize)) {
                                return false;
                            }
                        } else {
                            LOG.info("ERROR: Cannot parse the case expr in a CASE expression.");
                            return false;
                        }
                    }
                } else {
                    LOG.info("Cannot parse column numOfCases in a CASE expression");
                    return false;
                }
                return true;
            case "IS_NOT_NULL":
            case "IS_NULL":
                return validateReturnTypeAndArguments(exprMap, inputSize);
            case "SIMILAR_TO":
                Object similarValue = exprMap.get("value");
                Object similarPattern = exprMap.get("pattern");
                if (!exprMap.containsKey("returnType")
                        || !(similarValue instanceof Map)
                        || !(similarPattern instanceof Map)) {
                    LOG.info("SIMILAR_TO's value or pattern is not a map");
                    return false;
                }
                return validateCalcExpr((Map<String, Object>) similarValue, inputSize)
                        && validateCalcExpr((Map<String, Object>) similarPattern, inputSize);
            case "MULTIPLE_AND_OR":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("conditions")) {
                    return false;
                }
                Object conditions = exprMap.get("conditions");
                if (!(conditions instanceof List)) {
                    LOG.info("ERROR: Cannot parse the case expr in a CASE expression conditions.");
                    return false;
                }
                List<Map<String, Object>> conditionList = (List<Map<String, Object>>) conditions;
                for (Map<String, Object> condition : conditionList) {
                    if (!validateCalcExpr(condition, inputSize)) {
                        return false;
                    }
                }
                return true;
            case "IN":
                return validateReturnTypeAndArguments(exprMap, inputSize);
            case "BETWEEN":
                if (!exprMap.containsKey("returnType") || !exprMap.containsKey("value") || !exprMap.containsKey("lower_bound") || !exprMap.containsKey("upper_bound")) {
                    return false;
                }

                Object valueExpr = exprMap.get("value");
                if (valueExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) valueExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("BETWEEN's value is not a map");
                    return false;
                }

                Object lowerBoundExpr = exprMap.get("lower_bound");
                if (lowerBoundExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) lowerBoundExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("BETWEEN's lower_bound is not a map");
                    return false;
                }

                Object upperBoundExpr = exprMap.get("upper_bound");
                if (upperBoundExpr instanceof Map) {
                    // recursive call validateCalcExpr
                    if (!validateCalcExpr((Map<String, Object>) upperBoundExpr, inputSize)) {
                        return false;
                    }
                } else {
                    LOG.info("BETWEEN's upper_bound is not a map");
                    return false;
                }
                return true;
            case "PROCTIME" :
                return exprMap.containsKey("returnType")
                        && RexTypeToIdMap.get("TIMESTAMP_WITH_LOCAL_TIME_ZONE").equals(exprMap.get("returnType"));
            default:
                LOG.info("Invalid expr type: {}", exprType);
                return false; // Invalid expr type
        }
    }

    private static boolean validateReturnTypeAndArguments(Map<String, Object> exprMap, int inputSize) {
        if (!exprMap.containsKey("returnType") || !exprMap.containsKey("arguments")) {
            return false;
        }
        Object arguments = exprMap.get("arguments");
        if (!(arguments instanceof List)) {
            LOG.info("ERROR: Cannot parse the case expr in a CASE expression arguments.");
            return false;
        }
        List<Map<String, Object>> argumentList = (List<Map<String, Object>>) arguments;
        for (Map<String, Object> argument : argumentList) {
            if (!validateCalcExpr(argument, inputSize)) {
                return false;
            }
        }
        return true;
    }

    private static boolean validateCaseExpr(Map<String, Object> exprMap, int inputSize) {
        if (!exprMap.containsKey("exprType") || !exprMap.containsKey("returnType") || !exprMap.containsKey("when") || !exprMap.containsKey("result")) {
            return false;
        }
        Object whenExpr = exprMap.get("when");
        if (whenExpr instanceof Map) {
            // recursive call validateCalcExpr
            if (!validateCalcExpr((Map<String, Object>) whenExpr, inputSize)) {
                return false;
            }
        } else {
            LOG.info("ERROR: Cannot parse the when expr in a CASE expr");
            return false;
        }
        Object resultExpr = exprMap.get("result");
        if (resultExpr instanceof Map) {
            // recursive call validateCalcExpr
            if (!validateCalcExpr((Map<String, Object>) resultExpr, inputSize)) {
                return false;
            }
        } else {
            LOG.info("ERROR: Cannot parse the result expr in a CASE expr");
            return false;
        }
        return true;
    }

    private static boolean validateJsonQueryWrapper(Object wrapperObj) {
        if (!(wrapperObj instanceof Map)) {
            LOG.info("ERROR: json_query wrapperBehavior is not an object");
            return false;
        }
        Object wrapperType = ((Map<?, ?>) wrapperObj).get("type");
        if (!(wrapperType instanceof String)) {
            LOG.info("ERROR: json_query wrapperBehavior.type is invalid");
            return false;
        }

        String wrapperName = (String) wrapperType;
        if (!"WITHOUT_ARRAY".equalsIgnoreCase(wrapperName)
                && !"WITH_CONDITIONAL_ARRAY".equalsIgnoreCase(wrapperName)
                && !"WITH_UNCONDITIONAL_ARRAY".equalsIgnoreCase(wrapperName)) {
            LOG.info("ERROR: json_query wrapperBehavior {} is not supported", wrapperName);
            return false;
        }
        return true;
    }

    private static boolean validateJsonQueryBehavior(Object behaviorObj, String behaviorKey) {
        if (!(behaviorObj instanceof Map)) {
            LOG.info("ERROR: json_query {} is not an object", behaviorKey);
            return false;
        }
        Object behaviorType = ((Map<?, ?>) behaviorObj).get("type");
        if (!(behaviorType instanceof String)) {
            LOG.info("ERROR: json_query {}.type is invalid", behaviorKey);
            return false;
        }

        String behaviorName = (String) behaviorType;
        if (!"NULL".equalsIgnoreCase(behaviorName)
                && !"ERROR".equalsIgnoreCase(behaviorName)
                && !"EMPTY_ARRAY".equalsIgnoreCase(behaviorName)
                && !"EMPTY_OBJECT".equalsIgnoreCase(behaviorName)) {
            LOG.info("ERROR: json_query {} {} is not supported", behaviorKey, behaviorName);
            return false;
        }
        return true;
    }
}
