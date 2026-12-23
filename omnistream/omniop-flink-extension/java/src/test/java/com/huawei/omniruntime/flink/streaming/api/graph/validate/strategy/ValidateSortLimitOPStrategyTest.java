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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateSortLimitOPStrategyTest {
    private final AbstractValidateOperatorStrategy strategy = ValidateOperatorStrategyFactory.getStrategy("SortLimit");

    private static Map<String, Object> description(String function, String type, String range) {
        Map<String, Object> info = new HashMap<>();
        info.put("inputTypes", new ArrayList<>(Arrays.asList(type, "VARCHAR(2147483647)", "BIGINT")));
        info.put("outputTypes", info.get("inputTypes"));
        info.put("partitionKey", new ArrayList<>());
        info.put("outputRankNumber", false);
        info.put("stateTtlEnabled", false);
        info.put("rankRange", range);
        info.put("generateUpdateBefore", true);
        info.put("processFunction", function);
        info.put("sortFieldIndices", new ArrayList<>(Arrays.asList(0, 1)));
        info.put("sortAscendingOrders", new ArrayList<>(Arrays.asList(true, false)));
        info.put("sortNullsIsLast", Arrays.asList(false, true));
        return info;
    }

    @Test
    void reusesRankFunctionsForGlobalSortLimit() {
        for (String function : Arrays.asList("AppendOnlyTopNFunction", "RetractableTopNFunction")) {
            assertTrue(strategy.executeValidateOperator(description(function, "TIME_WITHOUT_TIME_ZONE(3)",
                    "rankStart=2, rankEnd=3")));
        }
        assertTrue(strategy.executeValidateOperator(description("FastTop1Function", "BIGINT",
                "rankStart=1, rankEnd=1")));

        Map<String, Object> firstN = description("AppendOnlyFirstNFunction", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)",
                "rankStart=2, rankEnd=3");
        firstN.put("sortFieldIndices", new ArrayList<>(Collections.singletonList(0)));
        firstN.put("sortAscendingOrders", new ArrayList<>(Collections.singletonList(true)));
        firstN.put("sortNullsIsLast", Collections.singletonList(true));
        assertTrue(strategy.executeValidateOperator(firstN));
    }

    @Test
    void fallsBackForUnsupportedTypesInSortKeysAndPayloads() {
        List<String> unsupported = Arrays.asList("FLOAT", "DOUBLE", "DECIMAL(10,2)", "DECIMAL64(10,2)",
                "DECIMAL128(30,2)", "TINYINT", "SMALLINT", "BINARY(8)", "VARBINARY(8)", "BYTES",
                "ARRAY<INTEGER>", "MAP<INTEGER,INTEGER>", "ROW<f INTEGER>", "NULL",
                "TIMESTAMP_WITH_TIME_ZONE(3)", "TIME_WITHOUT_TIME_ZONE(4)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(6)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)");
        for (String function : Arrays.asList("FastTop1Function", "AppendOnlyTopNFunction",
                "RetractableTopNFunction")) {
            String range = "FastTop1Function".equals(function) ? "rankStart=1, rankEnd=1"
                    : "rankStart=1, rankEnd=3";
            for (String rejected : unsupported) {
                for (String type : Arrays.asList(rejected, rejected + " NOT NULL")) {
                    assertFalse(strategy.executeValidateOperator(description(function, type, range)));

                    // Keep sort keys supported: the rejected type is only a payload.
                    Map<String, Object> payload = description(function, "BIGINT", range);
                    payload.put("inputTypes", new ArrayList<>(Arrays.asList("BIGINT", "VARCHAR(2147483647)", type)));
                    payload.put("outputTypes", payload.get("inputTypes"));
                    assertFalse(strategy.executeValidateOperator(payload));
                }
            }
        }
        Map<String, Object> firstN = description("AppendOnlyFirstNFunction", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)",
                "rankStart=1, rankEnd=3");
        firstN.put("sortFieldIndices", new ArrayList<>(Collections.singletonList(0)));
        firstN.put("sortAscendingOrders", new ArrayList<>(Collections.singletonList(true)));
        firstN.put("sortNullsIsLast", Collections.singletonList(true));
        assertTrue(strategy.executeValidateOperator(firstN));
        for (String rejected : unsupported) {
            for (String type : Arrays.asList(rejected, rejected + " NOT NULL")) {
                firstN.put("inputTypes", new ArrayList<>(Arrays.asList("TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)", type)));
                firstN.put("outputTypes", firstN.get("inputTypes"));
                assertFalse(strategy.executeValidateOperator(firstN));
            }
        }
    }

    @Test
    void admitsOnlyRequestedTypeFamiliesWithSupportedTemporalPrecision() {
        List<String> supported = new ArrayList<>(Arrays.asList("INT", "INTEGER", "BIGINT", "BOOLEAN", "DATE",
                "CHAR(8)", "VARCHAR(2000)", "VARCHAR(2147483647)", "STRING"));
        for (int precision = 0; precision <= 3; ++precision) {
            for (String temporal : Arrays.asList("TIME_WITHOUT_TIME_ZONE", "TIMESTAMP_WITHOUT_TIME_ZONE",
                    "TIMESTAMP_WITH_LOCAL_TIME_ZONE")) {
                supported.add(temporal + "(" + precision + ")");
            }
        }
        for (String function : Arrays.asList("FastTop1Function", "AppendOnlyTopNFunction",
                "RetractableTopNFunction")) {
            String range = "FastTop1Function".equals(function) ? "rankStart=1, rankEnd=1"
                    : "rankStart=2, rankEnd=3";
            for (String accepted : supported) {
                for (String type : Arrays.asList(accepted, accepted + " NOT NULL")) {
                    assertTrue(strategy.executeValidateOperator(description(function, type, range)),
                            function + ": " + type);
                }
            }
        }
    }

    @Test
    void doesNotNarrowExistingPartitionedRankDoubleSupport() {
        Map<String, Object> rank = description("FastTop1Function", "BIGINT", "rankStart=1, rankEnd=1");
        rank.put("inputTypes", new ArrayList<>(Arrays.asList("BIGINT", "DOUBLE")));
        rank.put("outputTypes", rank.get("inputTypes"));
        rank.put("partitionKey", new ArrayList<>(Collections.singletonList(0)));
        rank.put("sortFieldIndices", new ArrayList<>(Collections.singletonList(0)));
        rank.put("sortAscendingOrders", new ArrayList<>(Collections.singletonList(false)));
        rank.put("sortNullsIsLast", Collections.singletonList(true));
        assertTrue(new ValidateRankOPStrategy().executeValidateOperator(rank));
        rank.put("partitionKey", new ArrayList<>());
        assertFalse(strategy.executeValidateOperator(rank));
    }

    @Test
    void fallsBackForUnsupportedRankSemantics() {
        assertFalse(strategy.executeValidateOperator(description("UpdatableTopNFunction", "INTEGER",
                "rankStart=1, rankEnd=3")));
        assertFalse(strategy.executeValidateOperator(description("AppendOnlyTopNFunction", "DOUBLE",
                "rankStart=2, rankEnd=3")));
        assertFalse(strategy.executeValidateOperator(description("FastTop1Function", "BIGINT",
                "rankStart=2, rankEnd=2")));
        assertFalse(strategy.executeValidateOperator(description("AppendOnlyTopNFunction", "BIGINT",
                "rankStart=1, rankEnd=2147483648")));
        Map<String, Object> ttl = description("RetractableTopNFunction", "BIGINT", "rankStart=1, rankEnd=3");
        ttl.put("stateTtlEnabled", true);
        assertFalse(strategy.executeValidateOperator(ttl));
    }
}
