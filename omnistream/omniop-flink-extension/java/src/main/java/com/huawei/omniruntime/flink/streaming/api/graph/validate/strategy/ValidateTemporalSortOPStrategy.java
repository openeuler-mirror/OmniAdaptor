/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** Admission control for Flink's time-ascending, insert-only temporal sort. */
public class ValidateTemporalSortOPStrategy extends AbstractValidateOperatorStrategy {
    private static final List<String> SECONDARY_TYPES = Arrays.asList(
        "INT", "INTEGER", "BIGINT", "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)", "VARCHAR");
    private static final List<String> ROWTIME_TYPES =
        Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)");

    @Override
    public boolean validateDataTypes(List<List<String>> dataTypesList) {
        if (!super.validateDataTypes(dataTypesList)) {
            return false;
        }
        // Native buffers and emits temporal fields as int64 millisecond values.
        // Narrow the shared whitelist (which includes TIMESTAMP(9)) only for TemporalSort.
        return dataTypesList.stream()
                .flatMap(List::stream)
                .map(AbstractValidateOperatorStrategy::stripNotNull)
                .allMatch(type -> !type.startsWith("TIME")
                        || type.matches("(TIME_WITHOUT_TIME_ZONE|TIMESTAMP_WITHOUT_TIME_ZONE|"
                                + "TIMESTAMP_WITH_LOCAL_TIME_ZONE)\\([0-3]\\)"));
    }

    @SuppressWarnings("unchecked")
    @Override
    public boolean executeValidateOperator(Map<String, Object> info) {
        Object mode = info.get("timeMode");
        List<String> input = (List<String>) info.get("inputTypes");
        List<Integer> fields = (List<Integer>) info.get("sortFieldIndices");
        List<Boolean> ascending = (List<Boolean>) info.get("sortAscendingOrders");
        List<Boolean> nullsLast = (List<Boolean>) info.get("sortNullsIsLast");
        if (!(mode instanceof String) || input == null || fields == null || ascending == null || nullsLast == null)
            return false;
        if (fields.size() != ascending.size() || fields.size() != nullsLast.size())
            return false;
        if (!"rowtime".equals(mode) && !"proctime".equals(mode))
            return false;
        if ("proctime".equals(mode) && fields.isEmpty())
            return false;
        if ("rowtime".equals(mode)) {
            Object index = info.get("rowTimeIndex");
            if (!(index instanceof Integer) || (Integer) index < 0 || (Integer) index >= input.size()
                || !ROWTIME_TYPES.contains(stripNotNull(input.get((Integer) index))))
                return false;
        }
        for (Integer field : fields)
            if (field == null || field < 0 || field >= input.size()
                || !SECONDARY_TYPES.contains(normalize(input.get(field))))
                return false;
        return validateDataTypes(new ArrayList<>(getDataTypes(info, "inputTypes", "outputTypes")));
    }
    private static String normalize(String type) {
        String value = stripNotNull(type);
        return value.matches("^VARCHAR\\([^)]*\\)$") ? "VARCHAR" : value;
    }
}
