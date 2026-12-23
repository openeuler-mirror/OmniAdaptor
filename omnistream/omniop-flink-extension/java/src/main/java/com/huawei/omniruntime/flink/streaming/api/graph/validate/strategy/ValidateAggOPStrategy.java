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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ValidateAggOPStrategy extends AbstractValidateOperatorStrategy {

    private static final Logger LOG = LoggerFactory.getLogger(ValidateAggOPStrategy.class);

    private static final Set<String> SUPPORT_AGG_FUNCTION_NAME = new HashSet<>(Arrays.asList(
            "MAX",
            "AVG",
            "COUNT",
            "MIN",
            "SUM",
            "SUM0",
            "last_string_value_without_retract",
            "JSON_OBJECTAGG",
            "JSON_ARRAYAGG"));

    private static final String JSON_AGG_STRING_TYPE = "VARCHAR(2147483647)";

    // Original value/element types before Flink applies JSON_STRING.
    private static final Map<String, List<String>> SUPPORT_JSON_VALUE_INPUT_TYPES = new HashMap<>();

    private static final Map<String, List<String>> SUPPORT_AGG_FUNCTION_DATATYPE = new HashMap<>();

    static {
        SUPPORT_JSON_VALUE_INPUT_TYPES.put("JSON_OBJECTAGG", Arrays.asList("CHAR", "VARCHAR", "INTEGER", "NULL"));
        SUPPORT_JSON_VALUE_INPUT_TYPES.put("JSON_ARRAYAGG", Arrays.asList("BIGINT", "CHAR", "VARCHAR", "NULL"));

        SUPPORT_AGG_FUNCTION_DATATYPE.put("MAX", Arrays.asList("INTEGER", "BIGINT", "VARCHAR(2147483647)"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("AVG", Arrays.asList("INTEGER", "BIGINT"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("COUNT", Arrays.asList("INTEGER", "BIGINT", "VARCHAR(2147483647)"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("MIN", Arrays.asList("INTEGER", "BIGINT", "VARCHAR(2147483647)"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("SUM", Arrays.asList("INTEGER", "BIGINT"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("SUM0", Collections.singletonList("BIGINT"));
        SUPPORT_AGG_FUNCTION_DATATYPE.put("last_string_value_without_retract", Collections.singletonList("VARCHAR(2147483647)"));
    }

    private static final List<String> SUPPORT_GROUP_KEY_TYPES = Arrays.asList("BIGINT", "INTEGER", "VARCHAR(2147483647)");

    /**
     * Map the ON NULL-suffixed JSON aggregate names produced by the Flink planner back to their
     * base name so the native whitelist / per-function validation can match them. Only the
     * non-retract NULL/ABSENT variants are normalized; retract variants (e.g. *_RETRACT) are left
     * untouched so they fail the whitelist and fall back to Java.
     */
    private static String normalizeAggFunctionName(String functionName) {
        if ("JSON_OBJECTAGG_NULL_ON_NULL".equals(functionName)
                || "JSON_OBJECTAGG_ABSENT_ON_NULL".equals(functionName)) {
            return "JSON_OBJECTAGG";
        }
        if ("JSON_ARRAYAGG_NULL_ON_NULL".equals(functionName)
                || "JSON_ARRAYAGG_ABSENT_ON_NULL".equals(functionName)) {
            return "JSON_ARRAYAGG";
        }
        return functionName;
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        Map<String, Object> aggInfoListMap = (Map<String, Object>) operatorInfoMap.get("aggInfoList");
        List<Map<String, Object>> aggregateCalls = (ArrayList<Map<String, Object>>) aggInfoListMap.get("aggregateCalls");

        List<String> inputTypeList = (ArrayList<String>) operatorInfoMap.get("inputTypes");
        boolean inputTypesEmpty = CollectionUtil.isNullOrEmpty(inputTypeList);

        // Empty aggregateCalls with a non-empty grouping is a pure distinct/dedup
        // aggregate (e.g. the "GroupAggregate(groupBy=[sub_val], select=[sub_val])"
        // produced by Flink's IN (subquery) rewrite). The native GroupAggFunction
        // handles it naturally: no agg functions are initialized, the accumulator
        // arity is 0, and every distinct group key is emitted once (repeated keys
        // are suppressed by the value equaliser). Validate the group key types
        // below and fall through to the generic data-type check.
        if (CollectionUtil.isNullOrEmpty(aggregateCalls)) {
            List<Integer> grouping = (ArrayList<Integer>) operatorInfoMap.get("grouping");
            if (CollectionUtil.isNullOrEmpty(grouping)) {
                // No aggregate calls and no grouping keys: nothing meaningful to execute.
                LOG.info("validateVertexChainInfoForOmniTask aggregateCalls is empty and grouping is empty");
                return false;
            }
            if (inputTypesEmpty) {
                return false;
            }
            for (Integer groupKey : grouping) {
                String keyType = stripNotNull(inputTypeList.get(groupKey));
                if (!SUPPORT_GROUP_KEY_TYPES.contains(keyType)) {
                    LOG.info("The group key type {} is not supported.", keyType);
                    return false;
                }
            }
            return validateDataTypes(getDataTypes(operatorInfoMap, "inputTypes", "outputTypes"));
        }

        Set<Integer> distinctAggregateIndexes = new HashSet<>();
        List<Map<String, Object>> distinctInfos = (List<Map<String, Object>>) operatorInfoMap.get("distinctInfos");
        if (distinctInfos != null) {
            for (Map<String, Object> distinctInfo : distinctInfos) {
                distinctAggregateIndexes.addAll((List<Integer>) distinctInfo.get("aggIndexes"));
            }
        }
        for (int aggregateIndex = 0; aggregateIndex < aggregateCalls.size(); aggregateIndex++) {
            Map<String, Object> aggregateCallMap = aggregateCalls.get(aggregateIndex);
            String name = aggregateCallMap.get("name").toString();
            // Honor the fallback marker emitted by earlier planner versions.
            if ("INVALID".equals(aggregateCallMap.get("exprType"))) {
                LOG.info("Aggregate signature is outside the native type whitelist: {}", name);
                return false;
            }
            // aggCallName like "MAX($1)","AVG($2)","COUNT($1)"
            String functionName = name.substring(0, name.indexOf("("));
            // some name like "$SUM()" need to delete "$"
            if (functionName.contains("$")) {
                functionName = functionName.replace("$", "");
            }
            // Flink encodes the ON NULL clause into the aggregate name, e.g.
            // JSON_OBJECTAGG_NULL_ON_NULL / JSON_OBJECTAGG_ABSENT_ON_NULL. Normalize the
            // supported (non-retract) variants back to the base name for whitelist matching;
            // any other variant (incl. *_RETRACT) stays as-is and falls back to Java.
            functionName = normalizeAggFunctionName(functionName);
            if (!SUPPORT_AGG_FUNCTION_NAME.contains(functionName)) {
                LOG.info("validateVertexChainInfoForOmniTask not support aggCall is {}", name);
                return false;
            }
            List<Integer> argIndexes = (ArrayList<Integer>) aggregateCallMap.get("argIndexes");
            List<String> supportedJsonValueTypes = SUPPORT_JSON_VALUE_INPUT_TYPES.get(functionName);
            if (supportedJsonValueTypes != null) {
                if (!validateJsonAggregate(functionName, aggregateCallMap, inputTypeList, argIndexes,
                        supportedJsonValueTypes)) {
                    return false;
                }
            } else if (inputTypesEmpty || CollectionUtil.isNullOrEmpty(argIndexes)) {
                continue;
            } else {
                int argIndex = argIndexes.get(0);
                String argType = stripNotNull(inputTypeList.get(argIndex));
                List<String> supportDataTypes = SUPPORT_AGG_FUNCTION_DATATYPE.get(functionName);
                boolean varcharDistinctCount = distinctAggregateIndexes.contains(aggregateIndex)
                        && "COUNT".equals(functionName) && "VARCHAR".equals(normalizeDataType(argType));
                if (varcharDistinctCount && !"false".equals(String.valueOf(aggregateCallMap.get("consumeRetraction")))) {
                    LOG.info("VARCHAR COUNT DISTINCT does not support retract input.");
                    return false;
                }
                if (!varcharDistinctCount && !supportDataTypes.contains(argType)) {
                    LOG.info("The aggregate data type {} is not supported in aggregate function {}.",
                            argType, functionName);
                    return false;
                }
            }
            List<Integer> uniqueKeys = (ArrayList<Integer>) operatorInfoMap.get("grouping");
            if (!CollectionUtil.isNullOrEmpty(uniqueKeys) && !CollectionUtil.isNullOrEmpty(inputTypeList)) {
                for (int uniqueKey : uniqueKeys) {
                    String keyType = stripNotNull(inputTypeList.get(uniqueKey));
                    if (!SUPPORT_GROUP_KEY_TYPES.contains(keyType)) {
                        LOG.info("The group key type {} is not supported.", keyType);
                        return false;
                    }
                }
            }
        }

        // if function support,then validate dataTypes
        List<List<String>> dataTypesList = new ArrayList<>(getDataTypes(operatorInfoMap, "inputTypes", "outputTypes"));
        return validateDataTypes(dataTypesList);
    }

    private static boolean validateJsonAggregate(String functionName, Map<String, Object> aggregateCall,
            List<String> inputTypes, List<Integer> argIndexes, List<String> supportedValueInputTypes) {
        boolean objectAgg = "JSON_OBJECTAGG".equals(functionName);
        int argCount = objectAgg ? 2 : 1;
        if (CollectionUtil.isNullOrEmpty(inputTypes) || argIndexes == null || argIndexes.size() != argCount) {
            LOG.info("{} requires {} input arguments.", functionName, argCount);
            return false;
        }
        if (objectAgg && !JSON_AGG_STRING_TYPE.equals(inputTypes.get(argIndexes.get(0)))) {
            LOG.info("JSON_OBJECTAGG requires a VARCHAR key.");
            return false;
        }
        String physicalValueType = inputTypes.get(argIndexes.get(argCount - 1));
        if (!JSON_AGG_STRING_TYPE.equals(physicalValueType)) {
            LOG.info("{} requires a {} value from JSON_STRING, got {}.",
                    functionName, JSON_AGG_STRING_TYPE, physicalValueType);
            return false;
        }
        Object valueInputType = aggregateCall.get("jsonValueInputType");
        if (valueInputType == null) {
            LOG.info("{} requires the original value type (jsonValueInputType) for native execution.", functionName);
            return false;
        }
        if (!supportedValueInputTypes.contains(valueInputType)) {
            LOG.info("{} original value type {} is not supported.", functionName, valueInputType);
            return false;
        }
        return true;
    }
}
