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

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Sarg;
import org.apache.flink.calcite.shaded.com.google.common.collect.ImmutableRangeSet;
import org.apache.flink.calcite.shaded.com.google.common.collect.Range;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ExpressionTypeWhitelistTest {
    private final FlinkTypeFactory types = new FlinkTypeFactory(
            Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    private final RexBuilder builder = new RexBuilder(types);
    private final RelDataType bool = types.createSqlType(SqlTypeName.BOOLEAN);
    private final RelDataType integer = types.createSqlType(SqlTypeName.INTEGER);
    private final RelDataType bigint = types.createSqlType(SqlTypeName.BIGINT);
    private final RelDataType doubleType = types.createSqlType(SqlTypeName.DOUBLE);
    private final RelDataType string = types.createSqlType(SqlTypeName.VARCHAR, VarCharType.MAX_LENGTH);

    @Test
    public void comparisonUsesLogicalTypeAndTimestampPrecision() {
        assertNotEqualUsesNegatedEquality(integer);
        assertExpression("BINARY", compare(SqlStdOperatorTable.LESS_THAN, types.createSqlType(SqlTypeName.TIMESTAMP, 3)));
        assertNotEqualUsesNegatedEquality(types.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3));
        assertExpression("INVALID", compare(SqlStdOperatorTable.LESS_THAN, doubleType));
        assertExpression("INVALID", compare(SqlStdOperatorTable.NOT_EQUALS, doubleType));
        assertExpression("INVALID", compare(SqlStdOperatorTable.NOT_EQUALS, types.createSqlType(SqlTypeName.CHAR, 9)));
        assertExpression("INVALID", compare(SqlStdOperatorTable.NOT_EQUALS, types.createSqlType(SqlTypeName.DATE)));
        assertExpression("INVALID", compare(SqlStdOperatorTable.NOT_EQUALS, types.createSqlType(SqlTypeName.TIMESTAMP, 9)));
        for (int precision = 0; precision <= 3; precision++) {
            assertExpression("INVALID", compare(SqlStdOperatorTable.NOT_EQUALS,
                    types.createSqlType(SqlTypeName.TIME, precision)));
        }
    }

    @Test
    public void castToStringRejectsOnlyTheUnsupportedSignaturesInScope() {
        RexCall boolToString = call(string, SqlStdOperatorTable.CAST, input(bool));
        assertEquals("flink_boolean_to_string", RexNodeUtil.buildJsonMap(boolToString).get("function_name"));
        assertTrue(ExpressionTypeWhitelist.supportsScalarCall(call(string, SqlStdOperatorTable.CAST,
                input(types.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3)))));
        assertExpression("INVALID", call(string, SqlStdOperatorTable.CAST,
                input(types.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6))));
        assertExpression("FUNCTION", call(string, SqlStdOperatorTable.CAST, input(integer)));
        assertTrue(ExpressionTypeWhitelist.supportsScalarCall(
                call(types.createSqlType(SqlTypeName.CHAR, 5), SqlStdOperatorTable.CAST, input(bool))));

        RexCall concatWs = call(string, FlinkSqlOperatorTable.CONCAT_WS, builder.makeLiteral("|"), boolToString);
        RexCall concat = call(string, SqlStdOperatorTable.CONCAT, boolToString, builder.makeLiteral("-"));
        assertBooleanToStringArgument(concatWs, 1);
        assertBooleanToStringArgument(concat, 0);
    }

    @Test
    public void roundDistinguishesNumericTypesAndArity() {
        RexNode scale = builder.makeExactLiteral(BigDecimal.valueOf(2), integer);
        assertExpression("FUNCTION", call(integer, FlinkSqlOperatorTable.ROUND, input(integer), scale));
        assertExpression("FUNCTION", call(doubleType, FlinkSqlOperatorTable.ROUND, input(doubleType), scale));
        assertExpression("FUNCTION", call(bigint, FlinkSqlOperatorTable.ROUND, input(bigint)));
        assertExpression("INVALID", call(bigint, FlinkSqlOperatorTable.ROUND, input(bigint), scale));
        for (int precision : new int[]{18, 38}) {
            RelDataType decimal = types.createSqlType(SqlTypeName.DECIMAL, precision, 4);
            assertExpression("FUNCTION", call(decimal, FlinkSqlOperatorTable.ABS, input(decimal)));
            assertExpression("INVALID", call(decimal, FlinkSqlOperatorTable.ROUND, input(decimal), scale));
        }
    }

    @Test
    public void temporalCallsUseThePilotSignatures() {
        Map<String, Object> noArg = RexNodeUtil.buildJsonMap(call(bigint, FlinkSqlOperatorTable.UNIX_TIMESTAMP));
        assertEquals("flink_unix_timestamp", noArg.get("function_name"));
        assertTrue(((List<?>) noArg.get("arguments")).isEmpty());
        assertExpression("INVALID", call(bigint, FlinkSqlOperatorTable.UNIX_TIMESTAMP, input(bigint)));
        assertTrue(ExpressionTypeWhitelist.supportsScalarCall(
                call(bigint, FlinkSqlOperatorTable.UNIX_TIMESTAMP, input(string))));
        assertTrue(ExpressionTypeWhitelist.supportsScalarCall(call(bigint, FlinkSqlOperatorTable.UNIX_TIMESTAMP,
                input(string), builder.makeLiteral("yyyy-MM-dd HH:mm:ss"))));
        RexNode timestamp = input(types.createSqlType(SqlTypeName.TIMESTAMP, 0));
        assertEquals("flink_date_format", RexNodeUtil.buildJsonMap(call(string, FlinkSqlOperatorTable.DATE_FORMAT,
                timestamp, builder.makeLiteral("yyyy-MM-dd"))).get("function_name"));
        assertExpression("FUNCTION", call(string, FlinkSqlOperatorTable.DATE_FORMAT,
                timestamp, builder.makeLiteral("HH")));
        assertExpression("FUNCTION", call(string, FlinkSqlOperatorTable.DATE_FORMAT,
                timestamp, builder.makeNullLiteral(string)));
        assertExpression("INVALID", call(string, FlinkSqlOperatorTable.DATE_FORMAT, timestamp, input(string)));
        assertExpression("INVALID", call(string, FlinkSqlOperatorTable.DATE_FORMAT,
                timestamp, builder.makeLiteral("yyyy-MM-dd HH:mm:ss")));
    }

    @Test
    public void searchPreservesTheExclusiveUpperBoundInBidPriceFilters() {
        RexNode interval = builder.makeSearchArgumentLiteral(Sarg.of(false, ImmutableRangeSet.of(
                Range.closedOpen(BigDecimal.valueOf(10000), BigDecimal.valueOf(1000000)))), integer);
        Map<String, Object> range = RexNodeUtil.buildJsonMap(
                call(bool, SqlStdOperatorTable.SEARCH, input(bigint), interval));
        assertEquals("AND", range.get("operator"));
        assertEquals("GREATER_THAN_OR_EQUAL", ((Map<?, ?>) range.get("left")).get("operator"));
        assertEquals("LESS_THAN", ((Map<?, ?>) range.get("right")).get("operator"));
    }

    @Test
    public void doubleArithmeticCastsTheDecimalOperand() {
        RelDataType decimal = types.createSqlType(SqlTypeName.DECIMAL, 8, 1);
        RexNode value = builder.makeExactLiteral(new BigDecimal("1000000.0"), decimal);
        Map<String, Object> expression = RexNodeUtil.buildJsonMap(
                call(doubleType, SqlStdOperatorTable.DIVIDE, input(doubleType), value));
        assertEquals("DIVIDE", expression.get("operator"));
        Map<?, ?> right = (Map<?, ?>) expression.get("right");
        assertEquals("flink_decimal_to_double", right.get("function_name"));
        Map<?, ?> scale = (Map<?, ?>) ((List<?>) right.get("arguments")).get(1);
        assertEquals(1, scale.get("value"));
        assertEquals(RexNodeUtil.RexTypeToIdMap.get("DOUBLE"), right.get("returnType"));
    }

    @Test
    public void jsonValueRequiresACharacterDocumentForNativeExecution() {
        RexNode path = builder.makeLiteral("$.a");
        assertExpression("FUNCTION", call(string, FlinkSqlOperatorTable.JSON_VALUE, input(string), path));
        assertExpression("INVALID", call(string, FlinkSqlOperatorTable.JSON_VALUE,
                input(types.createSqlType(SqlTypeName.DECIMAL, 18, 2)), path));
        assertExpression("INVALID", call(string, FlinkSqlOperatorTable.JSON_VALUE,
                input(types.createSqlType(SqlTypeName.TIMESTAMP, 9)), path));
    }

    private RexCall compare(SqlOperator operator, RelDataType type) {
        return call(bool, operator, input(type), builder.makeInputRef(type, 1));
    }

    private RexNode input(RelDataType type) {
        return builder.makeInputRef(type, 0);
    }

    private RexCall call(RelDataType result, SqlOperator operator, RexNode... operands) {
        return (RexCall) builder.makeCall(result, operator, Arrays.asList(operands));
    }

    private static void assertExpression(String expected, RexCall call) {
        assertEquals(call.toString(), expected, RexNodeUtil.buildJsonMap(call).get("exprType"));
    }

    private void assertNotEqualUsesNegatedEquality(RelDataType type) {
        Map<String, Object> expression = RexNodeUtil.buildJsonMap(compare(SqlStdOperatorTable.NOT_EQUALS, type));
        assertEquals("UNARY", expression.get("exprType"));
        assertEquals("NOT", expression.get("operator"));
        assertEquals("EQUAL", ((Map<?, ?>) expression.get("expr")).get("operator"));
    }

    private static void assertBooleanToStringArgument(RexCall call, int index) {
        List<?> arguments = (List<?>) RexNodeUtil.buildJsonMap(call).get("arguments");
        assertEquals("flink_boolean_to_string", ((Map<?, ?>) arguments.get(index)).get("function_name"));
    }
}
