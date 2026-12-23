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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link ValidateRankOPStrategy}. */
class ValidateRankOPStrategyTest {

    private final ValidateRankOPStrategy strategy = new ValidateRankOPStrategy();

    /**
     * The strategy implementation casts these description fields to {@link ArrayList}, so the
     * test must not use {@link Arrays#asList} (which returns Arrays$ArrayList). Real operator
     * descriptions are Jackson-deserialized into ArrayList.
     */
    @SafeVarargs
    private static <T> ArrayList<T> list(T... values) {
        return new ArrayList<>(Arrays.asList(values));
    }

    private static Map<String, Object> retractableDescription() {
        Map<String, Object> jsonMap = new HashMap<>();
        jsonMap.put("inputTypes", list("VARCHAR(2147483647)", "BIGINT", "INTEGER"));
        jsonMap.put("outputTypes", list("VARCHAR(2147483647)", "BIGINT", "INTEGER"));
        jsonMap.put("partitionKey", list(0));
        jsonMap.put("outputRankNumber", Boolean.FALSE);
        jsonMap.put("rankRange", "rankStart=1, rankEnd=3");
        jsonMap.put("generateUpdateBefore", Boolean.FALSE);
        jsonMap.put("processFunction", "RetractableTopNFunction");
        jsonMap.put("sortFieldIndices", list(2));
        jsonMap.put("sortAscendingOrders", list(true));
        jsonMap.put("sortNullsIsLast", list(true));
        return jsonMap;
    }

    private static Map<String, Object> updatableDescription() {
        Map<String, Object> jsonMap = retractableDescription();
        jsonMap.put("processFunction", "UpdatableTopNFunction");
        jsonMap.put("primaryKeys", list(1));
        return jsonMap;
    }

    @Test
    @DisplayName("Retractable/Updatable without DECIMAL pass validation")
    void testNoDecimalPasses() {
        assertTrue(strategy.executeValidateOperator(retractableDescription()));
        assertTrue(strategy.executeValidateOperator(updatableDescription()));
    }

    @Test
    @DisplayName("Retractable with DECIMAL input/output falls back (native has no DECIMAL branch)")
    void testRetractableDecimalRejected() {
        Map<String, Object> decimal64Input = retractableDescription();
        decimal64Input.put("inputTypes",
                list("VARCHAR(2147483647)", "BIGINT", "INTEGER", "DECIMAL64(10,2)"));
        assertFalse(strategy.executeValidateOperator(decimal64Input));

        Map<String, Object> decimal128Output = retractableDescription();
        decimal128Output.put("outputTypes",
                list("VARCHAR(2147483647)", "BIGINT", "INTEGER", "DECIMAL128(20,2)"));
        assertFalse(strategy.executeValidateOperator(decimal128Output));

        Map<String, Object> decimalWithNotNull = retractableDescription();
        decimalWithNotNull.put("inputTypes",
                list("VARCHAR(2147483647)", "BIGINT", "INTEGER", "DECIMAL64(10,2) NOT NULL"));
        assertFalse(strategy.executeValidateOperator(decimalWithNotNull));
    }

    @Test
    @DisplayName("Updatable with DECIMAL input/output falls back (native has no DECIMAL branch)")
    void testUpdatableDecimalRejected() {
        Map<String, Object> decimal64 = updatableDescription();
        decimal64.put("inputTypes",
                list("VARCHAR(2147483647)", "BIGINT", "INTEGER", "DECIMAL64(10,2)"));
        assertFalse(strategy.executeValidateOperator(decimal64));

        Map<String, Object> decimal128 = updatableDescription();
        decimal128.put("outputTypes",
                list("VARCHAR(2147483647)", "BIGINT", "INTEGER", "DECIMAL128(20,2)"));
        assertFalse(strategy.executeValidateOperator(decimal128));
    }
}
