/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * OmniAdaptor is licensed under Mulan PSL v2.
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateCalcOPStrategyDatetimeIntervalTest {
    private static final int INT_TYPE = 1;
    private static final int BIGINT_TYPE = 2;

    private static Map<String, Object> fieldRef(int typeId, int colVal) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "FIELD_REFERENCE");
        map.put("dataType", typeId);
        map.put("colVal", colVal);
        return map;
    }

    private static Map<String, Object> literal(int typeId, boolean isNull, Object value) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "LITERAL");
        map.put("dataType", typeId);
        map.put("isNull", isNull);
        if (!isNull) {
            map.put("value", value);
        }
        return map;
    }

    private static Map<String, Object> cast(int returnType, Map<String, Object> argument) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "FUNCTION");
        map.put("returnType", returnType);
        map.put("function_name", "CAST");
        map.put("arguments", new ArrayList<>(Arrays.asList(argument)));
        map.put("expr", argument);
        return map;
    }

    private static Map<String, Object> multiply(
            int returnType, Map<String, Object> left, Map<String, Object> right) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "BINARY");
        map.put("returnType", returnType);
        map.put("operator", "MULTIPLY");
        map.put("left", left);
        map.put("right", right);
        return map;
    }

    private static Map<String, Object> datetimePlusDayTime(Map<String, Object> intervalArg) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "FUNCTION");
        map.put("returnType", BIGINT_TYPE);
        map.put("function_name", "datetime_plus_day_time");
        List<Map<String, Object>> arguments = new ArrayList<>();
        arguments.add(fieldRef(BIGINT_TYPE, 0));
        arguments.add(intervalArg);
        map.put("arguments", arguments);
        return map;
    }

    @Test
    @DisplayName("literal day-time interval remains accepted")
    void literalIntervalPasses() {
        assertTrue(ValidateCalcOPStrategy.validateCalcExpr(
                datetimePlusDayTime(literal(BIGINT_TYPE, false, 1000L)), 1));
    }

    @Test
    @DisplayName("nullable day-time interval is accepted for native NULL propagation")
    void nullIntervalLiteralPasses() {
        assertTrue(ValidateCalcOPStrategy.validateCalcExpr(
                datetimePlusDayTime(literal(BIGINT_TYPE, true, null)), 1));
    }

    @Test
    @DisplayName("dynamic interval lowered to BIGINT multiply and CAST is accepted")
    void dynamicIntervalPasses() {
        Map<String, Object> interval = multiply(BIGINT_TYPE,
                literal(BIGINT_TYPE, false, 86400000L),
                cast(BIGINT_TYPE, fieldRef(INT_TYPE, 0)));
        assertTrue(ValidateCalcOPStrategy.validateCalcExpr(
                datetimePlusDayTime(interval), 1));
    }

    @Test
    @DisplayName("interval-typed argument is still rejected")
    void intervalTypedArgumentRejected() {
        assertFalse(ValidateCalcOPStrategy.validateCalcExpr(
                datetimePlusDayTime(literal(14, false, 1000L)), 1));
    }

    @Test
    @DisplayName("dynamic interval whose scalar type is not BIGINT is rejected")
    void nonBigintDynamicIntervalRejected() {
        Map<String, Object> interval = multiply(INT_TYPE,
                literal(INT_TYPE, false, 1),
                fieldRef(INT_TYPE, 0));
        assertFalse(ValidateCalcOPStrategy.validateCalcExpr(
                datetimePlusDayTime(interval), 1));
    }

    @Test
    @DisplayName("year-month dynamic interval passes the generic function validation")
    void yearMonthDynamicIntervalPasses() {
        Map<String, Object> interval = multiply(INT_TYPE,
                literal(INT_TYPE, false, 1),
                fieldRef(INT_TYPE, 0));
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("exprType", "FUNCTION");
        map.put("returnType", BIGINT_TYPE);
        map.put("function_name", "datetime_plus_year_month");
        List<Map<String, Object>> arguments = new ArrayList<>();
        arguments.add(fieldRef(BIGINT_TYPE, 0));
        arguments.add(interval);
        map.put("arguments", arguments);
        assertTrue(ValidateCalcOPStrategy.validateCalcExpr(map, 1));
    }
}
