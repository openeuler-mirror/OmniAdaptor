/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package org.apache.flink.table.planner.plan.nodes.exec.util;

import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class RexNodeUtilDatetimePlusTest {
    private final RelDataTypeFactory typeFactory =
            new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    private final RexBuilder builder = new RexBuilder(typeFactory);
    private final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    private final RelDataType bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    private final RelDataType timestamp3 = typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3);
    private final RelDataType time3 = typeFactory.createSqlType(SqlTypeName.TIME, 3);
    private final RelDataType dateType = typeFactory.createSqlType(SqlTypeName.DATE);

    private RexNode interval(TimeUnit unit, long internalValue) {
        return builder.makeIntervalLiteral(BigDecimal.valueOf(internalValue),
                new SqlIntervalQualifier(unit, null, SqlParserPos.ZERO));
    }

    private RexCall plus(RelDataType resultType, RexNode left, RexNode right) {
        return (RexCall) builder.makeCall(resultType, SqlStdOperatorTable.PLUS,
                Arrays.asList(left, right));
    }

    private RexCall times(RelDataType resultType, RexNode left, RexNode right) {
        return (RexCall) builder.makeCall(resultType, SqlStdOperatorTable.MULTIPLY,
                Arrays.asList(left, right));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) {
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> args(Map<String, Object> expr) {
        return (List<Map<String, Object>>) expr.get("arguments");
    }

    private RexNode dynamicDayTimeCount(int index) {
        return builder.makeInputRef(intType, index);
    }

    private static int countMultiplyOperator(Object value) {
        if (value instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) value;
            int count = "MULTIPLY".equals(map.get("operator")) ? 1 : 0;
            for (Object child : map.values()) {
                count += countMultiplyOperator(child);
            }
            return count;
        }
        if (value instanceof Iterable) {
            int count = 0;
            for (Object child : (Iterable<?>) value) {
                count += countMultiplyOperator(child);
            }
            return count;
        }
        return 0;
    }

    @Test
    public void timestampPlusDynamicDayTimeIntervalLowersToScalarMultiply() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);
        RexNode count = dynamicDayTimeCount(0);
        RexNode intervalTimes = times(day.getType(), day, count);
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), intervalTimes);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        assertEquals("datetime_plus_day_time", json.get("function_name"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), json.get("returnType"));
        List<Map<String, Object>> arguments = args(json);
        assertEquals(2, arguments.size());

        Map<String, Object> intervalMap = arguments.get(1);
        assertEquals("BINARY", intervalMap.get("exprType"));
        assertEquals("MULTIPLY", intervalMap.get("operator"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), intervalMap.get("returnType"));
        Map<String, Object> left = map(intervalMap.get("left"));
        assertEquals("LITERAL", left.get("exprType"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), left.get("dataType"));
        assertEquals(86400000L, ((Number) left.get("value")).longValue());
        Map<String, Object> right = map(intervalMap.get("right"));
        assertEquals("FUNCTION", right.get("exprType"));
        assertEquals("CAST", right.get("function_name"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), right.get("returnType"));
    }

    @Test
    public void bigintCountIsNotWrappedInRedundantCast() {
        RexNode second = interval(TimeUnit.SECOND, 1000L);
        RexNode count = builder.makeInputRef(bigintType, 0);
        RexNode intervalTimes = times(second.getType(), second, count);
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), intervalTimes);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        Map<String, Object> intervalMap = args(json).get(1);
        assertEquals("BINARY", intervalMap.get("exprType"));
        assertEquals("MULTIPLY", intervalMap.get("operator"));
        Map<String, Object> right = map(intervalMap.get("right"));
        assertEquals("FIELD_REFERENCE", right.get("exprType"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), right.get("dataType"));
    }

    @Test
    public void numericOnLeftIsAlsoLowered() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);
        RexNode count = dynamicDayTimeCount(0);
        RexNode intervalTimes = times(day.getType(), count, day);
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), intervalTimes);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        Map<String, Object> intervalMap = args(json).get(1);
        assertEquals("BINARY", intervalMap.get("exprType"));
        assertEquals("MULTIPLY", intervalMap.get("operator"));
        assertEquals("LITERAL", map(intervalMap.get("left")).get("exprType"));
    }

    @Test
    public void yearMonthDynamicIntervalLowersToIntMultiply() {
        RexNode month = interval(TimeUnit.MONTH, 1L);
        RexNode count = dynamicDayTimeCount(0);
        RexNode intervalTimes = times(month.getType(), month, count);
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), intervalTimes);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        assertEquals("datetime_plus_year_month", json.get("function_name"));
        Map<String, Object> intervalMap = args(json).get(1);
        assertEquals("BINARY", intervalMap.get("exprType"));
        assertEquals("MULTIPLY", intervalMap.get("operator"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("INT"), intervalMap.get("returnType"));
        Map<String, Object> left = map(intervalMap.get("left"));
        assertEquals("LITERAL", left.get("exprType"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("INT"), left.get("dataType"));
        assertEquals(1, ((Number) left.get("value")).intValue());
        Map<String, Object> right = map(intervalMap.get("right"));
        assertEquals("FIELD_REFERENCE", right.get("exprType"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("INT"), right.get("dataType"));
    }

    @Test
    public void dateAndTimeDynamicIntervalsAreSupported() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);
        RexNode intervalTimes = times(day.getType(), day, dynamicDayTimeCount(0));

        RexCall datePlus = plus(dateType, builder.makeInputRef(dateType, 1), intervalTimes);
        Map<String, Object> dateJson = RexNodeUtil.buildJsonMap(datePlus);
        assertEquals("FUNCTION", dateJson.get("exprType"));
        assertEquals("datetime_plus_day_time", dateJson.get("function_name"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("INT"), dateJson.get("returnType"));

        RexCall timePlus = plus(time3, builder.makeInputRef(time3, 1), intervalTimes);
        Map<String, Object> timeJson = RexNodeUtil.buildJsonMap(timePlus);
        assertEquals("BINARY", timeJson.get("exprType"));
        assertEquals("MODULUS", timeJson.get("operator"));
        assertEquals(1, countMultiplyOperator(timeJson));

        RexNode month = interval(TimeUnit.MONTH, 1L);
        RexNode monthTimes = times(month.getType(), month, dynamicDayTimeCount(0));
        RexCall timeMonthPlus = plus(time3, builder.makeInputRef(time3, 1), monthTimes);
        Map<String, Object> timeMonthJson = RexNodeUtil.buildJsonMap(timeMonthPlus);
        assertEquals("FUNCTION", timeMonthJson.get("exprType"));
        assertEquals("time_plus_year_month", timeMonthJson.get("function_name"));
    }

    @Test
    public void nullIntervalLiteralStaysTranslatable() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);
        RexNode nullInterval = builder.makeNullLiteral(day.getType());
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), nullInterval);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        assertEquals("datetime_plus_day_time", json.get("function_name"));
        Map<String, Object> intervalMap = args(json).get(1);
        assertEquals("LITERAL", intervalMap.get("exprType"));
        assertTrue(Boolean.TRUE.equals(intervalMap.get("isNull")));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("BIGINT"), intervalMap.get("dataType"));
    }

    @Test
    public void negatedIntervalLiteralIsNegated() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);
        RexNode negative = builder.makeCall(day.getType(), SqlStdOperatorTable.UNARY_MINUS,
                Collections.singletonList(day));
        RexCall expr = plus(timestamp3, builder.makeInputRef(timestamp3, 1), negative);

        Map<String, Object> json = RexNodeUtil.buildJsonMap(expr);
        assertEquals("FUNCTION", json.get("exprType"));
        Map<String, Object> intervalMap = args(json).get(1);
        assertEquals("LITERAL", intervalMap.get("exprType"));
        assertEquals(-86400000L, ((Number) intervalMap.get("value")).longValue());
    }

    @Test
    public void unsupportedIntervalFormsStayInvalid() {
        RexNode day = interval(TimeUnit.DAY, 86400000L);

        RexNode intervalRef = new RexInputRef(0, day.getType());
        RexCall intervalColumnPlus = plus(timestamp3,
                builder.makeInputRef(timestamp3, 1), intervalRef);
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(intervalColumnPlus).get("exprType"));

        RexNode doubleCount = builder.makeInputRef(
                typeFactory.createSqlType(SqlTypeName.DOUBLE), 0);
        RexNode doubleTimes = times(day.getType(), day, doubleCount);
        RexCall doublePlus = plus(timestamp3,
                builder.makeInputRef(timestamp3, 1), doubleTimes);
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(doublePlus).get("exprType"));

        RexNode nullLiteral = builder.makeNullLiteral(
                typeFactory.createSqlType(SqlTypeName.DOUBLE));
        RexCall invalidNumericPlus = plus(timestamp3, builder.makeInputRef(timestamp3, 1),
                times(day.getType(), day, nullLiteral));
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(invalidNumericPlus).get("exprType"));
        assertFalse(RexNodeUtil.buildJsonMap(intervalColumnPlus).containsKey("function_name"));
        assertNotNull(RexNodeUtil.buildJsonMap(intervalColumnPlus).get("exprType"));
    }
}
