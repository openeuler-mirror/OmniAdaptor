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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.Set;

public class ValidateRankOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(ValidateRankOPStrategy.class);

    // RetractableTopNFunction and FastTop1Function additionally accept DOUBLE and DATE. The
    // native implementations have explicit branches for both, unlike the native JOIN / AGG
    // paths which keep the shared whitelist (no DOUBLE/DATE):
    //   - sort comparison: SortKeyCmp::compareColumn handles OMNI_DATE32 / OMNI_DOUBLE;
    //   - output column copy: AbstractTopNFunction::createOutputBatch handles both;
    //   - retractable equaliser / sort-key projection: rowsEqual / projectSortKey handle both;
    //   - partition-key serialization: rowSerializerCenter/rowDeserializerCenter cover OMNI_DATE32.
    // Verified end to end by RetractableTopNFunctionTest.DateSortKey*. Both functions emit
    // output via AbstractTopNFunction::createOutputBatch. The append-only AppendOnlyTopNFunction
    // (copyColumn: LONG/TIMESTAMP/INT/BOOLEAN/VARCHAR only) supports neither DOUBLE nor DATE
    // output columns, so it keeps the shared whitelist and falls back to vanilla Flink.
    private static final Set<String> RANK_EXTRA_SUPPORT_DATA_TYPE = new HashSet<>(Arrays.asList("DOUBLE", "DATE"));

    private static final List<String> SUPPORT_GROUP_KEY_TYPES = Collections.singletonList("BIGINT");
    private static final List<String> SUPPORT_ORDER_BY_TYPES = Arrays.asList("BIGINT",
            "TIMESTAMP_WITHOUT_TIME_ZONE(3)");
    private static final List<String> SUPPORT_FUNCTIONS =
            Arrays.asList("AppendOnlyTopNFunction", "FastTop1Function", "AppendOnlyFirstNFunction", "RetractableTopNFunction",
                    "UpdatableTopNFunction");
    private static final Pattern RANK_RANGE_PATTERN = Pattern.compile("rankStart=(\\d+),\\s*rankEnd=(\\d+)");

    // RetractableTopNFunction / UpdatableTopNFunction share one key-type whitelist: partition
    // keys, sort keys and (for UpdatableTopNFunction) primary-key columns must be within the
    // native KeySelector / SortKeyCmp / getKey(RowData*) support set. Multi-column and mixed
    // asc/desc orders are allowed. Type strings are normalized (VARCHAR(n)->VARCHAR).
    // STRING is the literal alias of VARCHAR(2147483647) (native maps it to OMNI_VARCHAR).
    private static final List<String> SUPPORT_RANK_KEY_TYPES = Arrays.asList(
            "CHAR",
            "DATE",
            "BIGINT",
            "INTEGER",
            "VARCHAR",
            "STRING",
            "DOUBLE",
            "BOOLEAN",
            "TIME_WITHOUT_TIME_ZONE(0)",
            "TIMESTAMP_WITHOUT_TIME_ZONE(0)",
            "TIMESTAMP_WITHOUT_TIME_ZONE(1)",
            "TIMESTAMP_WITHOUT_TIME_ZONE(2)",
            "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)");

    private final boolean sortLimit;

    // SortLimit has a narrower type contract than general Rank. Do not inherit
    // Rank's DOUBLE support or broaden admission when Rank's whitelist changes.
    private static final Set<String> SUPPORT_SORT_LIMIT_TYPES = new HashSet<>(Arrays.asList(
            "INT", "INTEGER", "BIGINT", "BOOLEAN", "DATE", "CHAR", "VARCHAR", "STRING"));

    public ValidateRankOPStrategy() {
        this(false);
    }

    ValidateRankOPStrategy(boolean sortLimit) {
        this.sortLimit = sortLimit;
    }

    private boolean validateSortLimit(Map<String, Object> info, List<String> inputTypes,
                                      List<Integer> partitionKeys, List<Integer> sortFields,
                                      List<Boolean> ascending, String function) {
        if ("UpdatableTopNFunction".equals(function)) {
            LOG.info("SortLimit falls back to stock Flink: processFunction {} is not supported by OmniStream", function);
            return false;
        }
        Object outputTypes = info.get("outputTypes");
        if (inputTypes == null || !inputTypes.equals(outputTypes)) {
            LOG.info("SortLimit falls back to stock Flink: inputTypes and outputTypes must be identical, "
                    + "got {} and {}", inputTypes, outputTypes);
            return false;
        }
        if (partitionKeys == null || !partitionKeys.isEmpty()) {
            LOG.info("SortLimit falls back to stock Flink: partitionKey must be an empty list, got {}", partitionKeys);
            return false;
        }
        Object outputRankNumber = info.get("outputRankNumber");
        if (!Boolean.FALSE.equals(outputRankNumber)) {
            LOG.info("SortLimit falls back to stock Flink: outputRankNumber must be false, got {}", outputRankNumber);
            return false;
        }
        Object generateUpdateBefore = info.get("generateUpdateBefore");
        if (!(generateUpdateBefore instanceof Boolean)) {
            LOG.info("SortLimit falls back to stock Flink: generateUpdateBefore must be a boolean, got {}",
                    generateUpdateBefore);
            return false;
        }
        Object stateTtlEnabled = info.get("stateTtlEnabled");
        if (!Boolean.FALSE.equals(stateTtlEnabled)) {
            LOG.info("SortLimit falls back to stock Flink: stateTtlEnabled must be false, got {}", stateTtlEnabled);
            return false;
        }
        if (!validateSortLimitSortFields(sortFields, ascending, info.get("sortNullsIsLast"))
                || !validateSortLimitRankRange(info.get("rankRange"), function)) {
            return false;
        }
        for (int i = 0; i < inputTypes.size(); i++) {
            String type = inputTypes.get(i);
            if (!supportsSortLimitType(type)) {
                LOG.info("SortLimit falls back to stock Flink: type '{}' at input column index {} "
                        + "is not supported by OmniStream", type, i);
                return false;
            }
        }
        for (Integer index : sortFields) {
            if (index == null || index < 0 || index >= inputTypes.size()) {
                LOG.info("SortLimit falls back to stock Flink: sort field index {} is invalid for {} input columns",
                        index, inputTypes.size());
                return false;
            }
        }
        return validateFirstNFunction(info, inputTypes, sortFields, ascending);
    }

    private static boolean validateSortLimitSortFields(List<Integer> sortFields, List<Boolean> ascending,
                                                       Object nullsOrder) {
        if (sortFields == null || sortFields.isEmpty()) {
            LOG.info("SortLimit falls back to stock Flink: sortFieldIndices must contain at least one field");
            return false;
        }
        if (ascending == null || ascending.size() != sortFields.size() || ascending.contains(null)) {
            LOG.info("SortLimit falls back to stock Flink: sortAscendingOrders must contain one boolean "
                    + "per sort field, got {} for {} fields", ascending, sortFields.size());
            return false;
        }
        if (!(nullsOrder instanceof List)) {
            LOG.info("SortLimit falls back to stock Flink: sortNullsIsLast must be a list, got {}", nullsOrder);
            return false;
        }
        List<?> nullsIsLast = (List<?>) nullsOrder;
        if (nullsIsLast.size() != sortFields.size()
                || !nullsIsLast.stream().allMatch(Boolean.class::isInstance)) {
            LOG.info("SortLimit falls back to stock Flink: sortNullsIsLast must contain one boolean "
                    + "per sort field, got {} for {} fields", nullsIsLast, sortFields.size());
            return false;
        }
        return true;
    }

    private static boolean validateSortLimitRankRange(Object rankRange, String function) {
        Matcher range = rankRange instanceof String ? RANK_RANGE_PATTERN.matcher((String) rankRange) : null;
        if (range == null || !range.matches()) {
            LOG.info("SortLimit falls back to stock Flink: rankRange must be a constant range, got {}", rankRange);
            return false;
        }
        try {
            int start = Integer.parseInt(range.group(1));
            int end = Integer.parseInt(range.group(2));
            if (start < 1 || end < start) {
                LOG.info("SortLimit falls back to stock Flink: invalid rankRange {}", rankRange);
                return false;
            }
            if ("FastTop1Function".equals(function) && (start != 1 || end != 1)) {
                LOG.info("SortLimit falls back to stock Flink: FastTop1Function requires rankRange [1, 1], got {}",
                        rankRange);
                return false;
            }
        } catch (NumberFormatException e) {
            LOG.info("SortLimit falls back to stock Flink: rankRange is outside the 32-bit integer range, got {}",
                    rankRange);
            return false;
        }
        return true;
    }

    private static boolean supportsSortLimitType(String field) {
        String type = normalizeType(field);
        // Native temporal slots retain millisecond precision. Higher precision
        // must stay in Flink rather than silently lose fractional digits.
        return type != null && (SUPPORT_SORT_LIMIT_TYPES.contains(type)
                || type.matches("(TIME_WITHOUT_TIME_ZONE|TIMESTAMP_WITHOUT_TIME_ZONE"
                        + "|TIMESTAMP_WITH_LOCAL_TIME_ZONE)\\([0-3]\\)"));
    }

    /**
     * Rank-scoped data-type validation: shared whitelist plus the createOutputBatch-function
     * extras (DOUBLE/DATE) when {@code allowRankExtraTypes} is true.
     */
    private boolean validateDataTypes(List<List<String>> dataTypesList, boolean allowRankExtraTypes) {
        return dataTypesList.stream()
                .flatMap(List::stream)
                .allMatch(type -> {
                    String originalType = type;
                    type = stripNotNull(type);

                    if (type.matches("^VARCHAR\\([^)]*\\)$")) {
                        type = "VARCHAR";
                    }

                    if (type.matches("^DECIMAL64\\([^)]*\\)$")) {
                        type = "DECIMAL64";
                    }

                    if (type.matches("^DECIMAL128\\([^)]*\\)$")) {
                        type = "DECIMAL128";
                    }

                    if (!SUPPORT_DATA_TYPE.contains(type)
                            && !(allowRankExtraTypes && RANK_EXTRA_SUPPORT_DATA_TYPE.contains(type))) {
                        LOG.info("Unsupported data type: '{}' (original: '{}')", type, originalType);
                        return false;
                    }
                    return true;
                });
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        List<String> inputTypeList = (ArrayList<String>) operatorInfoMap.get("inputTypes");
        List<Integer> partitionKeys = (ArrayList<Integer>) operatorInfoMap.get("partitionKey");

        Object rankFunctionObj = operatorInfoMap.get("processFunction");
        String rankFunction = null;
        if (rankFunctionObj instanceof String) {
            rankFunction = (String) rankFunctionObj;
        } else {
            if (sortLimit) {
                LOG.info("SortLimit falls back to stock Flink: processFunction must be a string, got {}",
                        rankFunctionObj);
            }
            return false;
        }
        List<Boolean> sortAscendingOrders = (ArrayList<Boolean>) operatorInfoMap.get("sortAscendingOrders");
        List<Integer> sortFieldIds = (ArrayList<Integer>) operatorInfoMap.get("sortFieldIndices");

        // Rank 子算子: FirstN / Top1 / TopN
        if (!SUPPORT_FUNCTIONS.contains(rankFunction)) {
            if (sortLimit) {
                LOG.info("SortLimit falls back to stock Flink: processFunction {} is not supported by OmniStream",
                        rankFunction);
            }
            return false;
        }

        if (sortLimit) {
            return validateSortLimit(operatorInfoMap, inputTypeList, partitionKeys,
                    sortFieldIds, sortAscendingOrders, rankFunction);
        }
        if (CollectionUtil.isNullOrEmpty(partitionKeys) || CollectionUtil.isNullOrEmpty(inputTypeList)) {
            LOG.info("failed inside isNull or empty check");
            return false;
        }

        if ("RetractableTopNFunction".equals(rankFunction) || "UpdatableTopNFunction".equals(rankFunction)) {
            // General Rank on an updating changelog (RetractableTopNFunction) or on the
            // UpdateFastStrategy append-only/upsert stream (UpdatableTopNFunction). Both
            // share the native KeySelector / SortKeyCmp type support set, so they use the
            // same partition-key and sort-key type validation.
            if (!validateRetractableTopNFunction(operatorInfoMap, inputTypeList, partitionKeys)) {
                return false;
            }
            // RetractableTopNFunction and UpdatableTopNFunction emit output through
            // AbstractTopNFunction::createOutputBatch, which has no DECIMAL64/DECIMAL128
            // copy branch, and RetractableTopNFunction's rowsEqual has no DECIMAL64
            // equaliser branch. Both therefore throw at runtime ("Unsupported column type"
            // / "unsupported equaliser column type") even though the shared data-type
            // whitelist (SUPPORT_DATA_TYPE) accepts DECIMAL. Reject DECIMAL input/output
            // here so such plans fall back to vanilla Flink instead of passing validation
            // and crashing natively. Scoped to these two functions on purpose: the other
            // rank functions keep their current behaviour.
            if (!validateNoDecimalTypes(operatorInfoMap)) {
                return false;
            }
            // UpdatableTopNFunction also projects the primary-key (unique-key) columns at
            // runtime; validate them so unsupported types fall back to Flink instead of
            // crashing in the native key selector.
            if ("UpdatableTopNFunction".equals(rankFunction)
                    && !validateUpdatablePrimaryKeys(operatorInfoMap, inputTypeList)) {
                return false;
            }
        } else {
            // AppendOnlyTopNFunction / FastTop1Function (append-only input): strict shape.
            if (partitionKeys.size() > 1) {
                return false;
            }

            for (int partitionKey : partitionKeys) {
                String keyType = stripNotNull(inputTypeList.get(partitionKey));
                if (!SUPPORT_GROUP_KEY_TYPES.contains(keyType)) {
                    LOG.info("failed inside group key type check {} ", keyType);
                    return false;
                }
            }

            if (!validateTop1Function(operatorInfoMap, inputTypeList, sortFieldIds)) {
                return false;
            }

            if (!validateTopNFunction(operatorInfoMap, inputTypeList, sortFieldIds, sortAscendingOrders)) {
                return false;
            }
        }

        if (!validateFirstNFunction(operatorInfoMap, inputTypeList, sortFieldIds, sortAscendingOrders)) {
            return false;
        }

        // if function support,then validate dataTypes
        List<List<String>> dataTypesList = new ArrayList<>(getDataTypes(operatorInfoMap, "inputTypes", "outputTypes"));
        LOG.info("Otherwise failed for dataTypes");
        // DOUBLE/DATE extras are safe only for functions whose output is built by
        // AbstractTopNFunction::createOutputBatch (RetractableTopNFunction, FastTop1Function);
        // AppendOnlyTopNFunction uses copyColumn (LONG/TIMESTAMP/INT/BOOLEAN/VARCHAR only) and
        // would crash on DOUBLE/DATE output columns.
        return validateDataTypes(dataTypesList, !"AppendOnlyTopNFunction".equals(rankFunction));
    }

    /**
     * Validates a general Rank handled by RetractableTopNFunction: partition key and sort key
     * column types must be within the native KeySelector / SortKeyCmp support set.
     */
    private boolean validateRetractableTopNFunction(Map<String, Object> operatorInfoMap, List<String> inputTypeList,
                                                    List<Integer> partitionKeys) {
        for (int partitionKey : partitionKeys) {
            String keyType = normalizeType(inputTypeList.get(partitionKey));
            if (!SUPPORT_RANK_KEY_TYPES.contains(keyType)) {
                LOG.info("failed inside retractable partition key type check {} ", keyType);
                return false;
            }
        }
        List<Integer> sortFieldIds = (ArrayList<Integer>) operatorInfoMap.get("sortFieldIndices");
        if (CollectionUtil.isNullOrEmpty(sortFieldIds)) {
            // The streaming-Limit degenerate shape (empty sort key) is validated by
            // ValidateLimitOPStrategy; a general Rank always has sort fields. Allow it
            // defensively since the native implementation handles the degenerate case.
            return true;
        }
        for (int sortId : sortFieldIds) {
            String sortType = normalizeType(inputTypeList.get(sortId));
            if (!SUPPORT_RANK_KEY_TYPES.contains(sortType)) {
                LOG.info("failed inside retractable sort key type check {} ", sortType);
                return false;
            }
        }
        return true;
    }

    /**
     * Rejects DECIMAL columns for RetractableTopNFunction / UpdatableTopNFunction. The native
     * output builder (AbstractTopNFunction::createOutputBatch) has no DECIMAL64/DECIMAL128
     * branch and RetractableTopNFunction's rowsEqual has no DECIMAL64 branch, so a plan that
     * passes validation would crash once a DECIMAL column is emitted or compared. Returning
     * false hands the operator back to vanilla Flink.
     */
    private boolean validateNoDecimalTypes(Map<String, Object> operatorInfoMap) {
        List<List<String>> dataTypesList =
                new ArrayList<>(getDataTypes(operatorInfoMap, "inputTypes", "outputTypes"));
        for (List<String> dataTypes : dataTypesList) {
            if (dataTypes == null) {
                continue;
            }
            for (String originalType : dataTypes) {
                String type = stripNotNull(originalType);
                if (type == null) {
                    continue;
                }
                if (type.matches("^DECIMAL64(\\([^)]*\\))?$") || type.matches("^DECIMAL128(\\([^)]*\\))?$")) {
                    LOG.info("Rank native output/equaliser does not support DECIMAL type: '{}'", originalType);
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Validates the primary-key (unique-key) columns of UpdatableTopNFunction. The native row-key
     * selector (KeySelector::getKey(RowData*)) projects these columns at runtime and only handles
     * the {@link #SUPPORT_RANK_KEY_TYPES} set, so reject anything else up front.
     */
    private boolean validateUpdatablePrimaryKeys(Map<String, Object> operatorInfoMap, List<String> inputTypeList) {
        Object primaryKeysObj = operatorInfoMap.get("primaryKeys");
        if (!(primaryKeysObj instanceof List) || ((List<?>) primaryKeysObj).isEmpty()) {
            LOG.info("failed inside updatable primary keys missing/empty check");
            return false;
        }
        for (Object keyObj : (List<?>) primaryKeysObj) {
            if (!(keyObj instanceof Integer)) {
                return false;
            }
            int col = (Integer) keyObj;
            if (col < 0 || col >= inputTypeList.size()) {
                return false;
            }
            String keyType = normalizeType(inputTypeList.get(col));
            if (!SUPPORT_RANK_KEY_TYPES.contains(keyType)) {
                LOG.info("failed inside updatable primary key type check {} ", keyType);
                return false;
            }
        }
        return true;
    }

    /** Normalizes a type string for whitelist matching: strips NOT NULL and VARCHAR(n)/CHAR(n). */
    private static String normalizeType(String type) {
        String normalized = stripNotNull(type);
        if (normalized == null) {
            return null;
        }
        if (normalized.matches("^VARCHAR\\([^)]*\\)$")) {
            return "VARCHAR";
        }
        if (normalized.matches("^CHAR\\([^)]*\\)$")) {
            return "CHAR";
        }
        return normalized;
    }

    private boolean validateTop1Function(Map<String, Object> operatorInfoMap, List<String> inputTypeList,
                                         List<Integer> sortFieldIds) {
        // TOP1
        if (!operatorInfoMap.get("processFunction").equals("FastTop1Function")) {
            return true;
        }

        if (sortFieldIds.size() > 2) {
            return false;
        }
        for (int sortId : sortFieldIds) {
            if (!SUPPORT_ORDER_BY_TYPES.contains(stripNotNull(inputTypeList.get(sortId)))) {
                return false;
            }
        }

        return true;
    }

    private boolean validateTopNFunction(Map<String, Object> operatorInfoMap, List<String> inputTypeList,
                                         List<Integer> sortFieldIds, List<Boolean> sortAscendingOrders) {
        // TOP N  more strict condition
        if (!operatorInfoMap.get("processFunction").equals("AppendOnlyTopNFunction")) {
            return true;
        }

        return sortFieldIds.size() <= 1 && stripNotNull(inputTypeList.get(sortFieldIds.get(0))).equals("BIGINT")
                && !sortAscendingOrders.get(0);
    }

    private boolean validateFirstNFunction(Map<String, Object> operatorInfoMap, List<String> inputTypeList,
                                           List<Integer> sortFieldIds, List<Boolean> sortAscendingOrders) {
        if (!operatorInfoMap.get("processFunction").equals("AppendOnlyFirstNFunction")) {
            return true;
        }
        Object rankRangeObj = operatorInfoMap.get("rankRange");
        if (!(rankRangeObj instanceof String)) {
            LOG.info("validate AppendOnlyFirstNFunction missing constant rankRange");
            return false;
        }
        String rankRange = (String) rankRangeObj;
        Matcher matcher = RANK_RANGE_PATTERN.matcher(rankRange);
        if (!matcher.matches()) {
            LOG.info("validate AppendOnlyFirstNFunction only supports constant rankRange, got {}", rankRange);
            return false;
        }
        long rankStart;
        long rankEnd;
        try {
            rankStart = Long.parseLong(matcher.group(1));
            rankEnd = Long.parseLong(matcher.group(2));
        } catch (NumberFormatException exception) {
            LOG.info("validate AppendOnlyFirstNFunction unparsable rankRange {}", rankRange);
            return false;
        }
        if (rankStart < 1 || rankEnd < rankStart || rankEnd == Long.MAX_VALUE) {
            LOG.info("validate AppendOnlyFirstNFunction invalid or unbounded rank range {}", rankRange);
            return false;
        }
        if (CollectionUtil.isNullOrEmpty(sortFieldIds) || CollectionUtil.isNullOrEmpty(sortAscendingOrders)
                || sortFieldIds.size() != 1 || sortAscendingOrders.size() < 1) {
            LOG.info("validate AppendOnlyFirstNFunction requires a single sort field");
            return false;
        }
        if (!Boolean.TRUE.equals(sortAscendingOrders.get(0))) {
            LOG.info("validate AppendOnlyFirstNFunction requires ascending proctime order");
            return false;
        }
        int sortId = sortFieldIds.get(0);
        if (sortId < 0 || sortId >= inputTypeList.size()) {
            LOG.info("validate AppendOnlyFirstNFunction sort index {} out of bound", sortId);
            return false;
        }
        String sortType = stripNotNull(inputTypeList.get(sortId));
        if (sortType == null || !sortType.startsWith("TIMESTAMP_WITH_LOCAL_TIME_ZONE")) {
            LOG.info("validate AppendOnlyFirstNFunction sort type {} is not proctime", sortType);
            return false;
        }
        return true;
    }
}
