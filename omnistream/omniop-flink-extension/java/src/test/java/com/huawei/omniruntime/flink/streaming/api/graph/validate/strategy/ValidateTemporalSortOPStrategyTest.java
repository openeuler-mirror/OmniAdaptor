/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class ValidateTemporalSortOPStrategyTest {
    private Map<String, Object> description(String secondary) {
        Map<String, Object> info = new HashMap<>();
        info.put("inputTypes", Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL", secondary));
        info.put("outputTypes", info.get("inputTypes"));
        info.put("timeMode", "rowtime"); info.put("rowTimeIndex", 0);
        info.put("sortFieldIndices", Collections.singletonList(1));
        info.put("sortAscendingOrders", Collections.singletonList(false));
        info.put("sortNullsIsLast", Collections.singletonList(true));
        return info;
    }
    @Test void supportsPlannerTypesAndNullability() {
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        for (String type : Arrays.asList("INTEGER", "BIGINT NOT NULL", "VARCHAR(2000)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)"))
            assertTrue(strategy.executeValidateOperator(description(type)), type);
    }
    @Test void rejectsUnsupportedTypesAndMalformedSortSpec() {
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        for (String type : Arrays.asList("DOUBLE", "DECIMAL64(10,2)", "ARRAY<INTEGER>"))
            assertFalse(strategy.executeValidateOperator(description(type)), type);
        Map<String, Object> info = description("BIGINT");
        info.put("sortNullsIsLast", Collections.emptyList());
        assertFalse(strategy.executeValidateOperator(info));
    }
    @Test void allowsTimeOnlyRowtimeButRejectsTimeOnlyProctime() {
        Map<String, Object> info = description("BIGINT");
        for (String key : Arrays.asList("sortFieldIndices", "sortAscendingOrders", "sortNullsIsLast"))
            info.put(key, Collections.emptyList());
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        assertTrue(strategy.executeValidateOperator(info));
        info.put("timeMode", "proctime");
        assertFalse(strategy.executeValidateOperator(info));
    }
    @Test void supportsTimeAndLongVarcharPayloadsButRejectsTimeSortKeys() {
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        for (String type : Arrays.asList("TIME_WITHOUT_TIME_ZONE(0)", "TIME_WITHOUT_TIME_ZONE(1)",
                "TIME_WITHOUT_TIME_ZONE(2)", "TIME_WITHOUT_TIME_ZONE(3)", "VARCHAR(3000)")) {
            Map<String, Object> info = description("INTEGER");
            info.put("inputTypes", Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", "INTEGER", type));
            info.put("outputTypes", info.get("inputTypes"));
            assertTrue(strategy.executeValidateOperator(info), type);
            info.put("timeMode", "proctime");
            assertTrue(strategy.executeValidateOperator(info), type);
        }
        assertFalse(strategy.executeValidateOperator(description("TIME_WITHOUT_TIME_ZONE(3)")));
    }

    @Test
    void rejectsHighPrecisionTemporalPayloads() {
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        for (String mode : Arrays.asList("rowtime", "proctime")) {
            for (String type : Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(9)",
                    "TIMESTAMP_WITHOUT_TIME_ZONE(4)", "TIMESTAMP_WITHOUT_TIME_ZONE(6)",
                    "TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)", "TIME_WITHOUT_TIME_ZONE(9)")) {
                for (String suffix : Arrays.asList("", " NOT NULL")) {
                    Map<String, Object> info = payloadDescription(mode, type + suffix);
                    assertFalse(strategy.executeValidateOperator(info), mode + ": " + type + suffix);

                    // Check output types independently of the input payload type.
                    info.put("inputTypes", payloadDescription(mode, "BIGINT").get("inputTypes"));
                    assertFalse(strategy.executeValidateOperator(info), "output: " + type + suffix);
                }
            }
        }
    }

    @Test
    void preservesSupportedMillisecondTemporalPayloads() {
        ValidateTemporalSortOPStrategy strategy = new ValidateTemporalSortOPStrategy();
        for (String mode : Arrays.asList("rowtime", "proctime")) {
            for (String type : Arrays.asList("TIME_WITHOUT_TIME_ZONE(0)", "TIME_WITHOUT_TIME_ZONE(1)",
                    "TIME_WITHOUT_TIME_ZONE(2)", "TIME_WITHOUT_TIME_ZONE(3)",
                    "TIMESTAMP_WITHOUT_TIME_ZONE(0)", "TIMESTAMP_WITHOUT_TIME_ZONE(1)",
                    "TIMESTAMP_WITHOUT_TIME_ZONE(2)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                    "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)")) {
                for (String suffix : Arrays.asList("", " NOT NULL")) {
                    assertTrue(strategy.executeValidateOperator(payloadDescription(mode, type + suffix)),
                            mode + ": " + type + suffix);
                }
            }
        }
    }

    private Map<String, Object> payloadDescription(String mode, String payloadType) {
        Map<String, Object> info = description("INTEGER");
        info.put("timeMode", mode);
        info.put("rowTimeIndex", "rowtime".equals(mode) ? 0 : -1);
        info.put("inputTypes", Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", "INTEGER", payloadType));
        info.put("outputTypes", info.get("inputTypes"));
        return info;
    }

    @Test void registersTemporalSortAlongsideUpstreamTableAggregate() {
        assertTrue(ValidateOperatorStrategyFactory.getStrategy("TemporalSort")
                instanceof ValidateTemporalSortOPStrategy);
        assertTrue(ValidateOperatorStrategyFactory.getStrategy("GroupTableAggregate")
                instanceof ValidateGroupTableAggOPStrategy);
    }
}
