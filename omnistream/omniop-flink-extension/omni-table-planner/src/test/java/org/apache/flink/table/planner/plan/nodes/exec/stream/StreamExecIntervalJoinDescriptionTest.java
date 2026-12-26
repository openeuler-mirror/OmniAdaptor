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

package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.spec.IntervalJoinSpec;
import org.apache.flink.table.planner.plan.nodes.exec.spec.JoinSpec;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.CharType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.util.jackson.JacksonMapperFactory;

import org.junit.Test;

import java.lang.reflect.Method;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Serialization-level regression tests for {@link StreamExecIntervalJoin#getExtraDescription}.
 *
 * <p>The native interval-join filter codegen requires BOOLEAN non-equi operands to keep
 * {@code dataType=BOOLEAN(4)} and boolean literals to keep a JSON boolean value. Rewriting them to
 * INT (dataType=1 / value 0/1) produces ill-typed LLVM IR for AND/OR/NOT and crashes the JIT.
 */
public class StreamExecIntervalJoinDescriptionTest {

    private static final int BOOLEAN_TYPE_ID = 4;
    private static final int LEFT_BOOL_INDEX = 2;
    private static final int RIGHT_BOOL_INDEX = 7;

    @Test
    public void testBooleanLogicalFieldsKeepBooleanType() throws Exception {
        RexBuilder rexBuilder = new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT));
        RelDataType booleanType = rexBuilder.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN);
        RexInputRef rightBoolean = rexBuilder.makeInputRef(booleanType, RIGHT_BOOL_INDEX);
        RexInputRef leftBoolean = rexBuilder.makeInputRef(booleanType, LEFT_BOOL_INDEX);
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.OR, rightBoolean, leftBoolean);

        JsonNode nonEqui = nonEquiCondition(condition);
        assertEquals("BINARY", nonEqui.get("exprType").asText());
        assertEquals("OR", nonEqui.get("operator").asText());
        assertEquals(BOOLEAN_TYPE_ID, nonEqui.get("returnType").asInt());

        JsonNode left = nonEqui.get("left");
        assertEquals("FIELD_REFERENCE", left.get("exprType").asText());
        assertEquals(BOOLEAN_TYPE_ID, left.get("dataType").asInt());
        assertEquals(RIGHT_BOOL_INDEX, left.get("colVal").asInt());

        JsonNode right = nonEqui.get("right");
        assertEquals("FIELD_REFERENCE", right.get("exprType").asText());
        assertEquals(BOOLEAN_TYPE_ID, right.get("dataType").asInt());
        assertEquals(LEFT_BOOL_INDEX, right.get("colVal").asInt());
    }

    @Test
    public void testBooleanLiteralKeepsBooleanValue() throws Exception {
        RexBuilder rexBuilder = new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT));
        RelDataType booleanType = rexBuilder.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN);
        RexInputRef leftBoolean = rexBuilder.makeInputRef(booleanType, LEFT_BOOL_INDEX);
        RexNode trueLiteral = rexBuilder.makeLiteral(true);
        RexNode condition = rexBuilder.makeCall(SqlStdOperatorTable.OR, leftBoolean, trueLiteral);

        JsonNode nonEqui = nonEquiCondition(condition);
        assertEquals("BINARY", nonEqui.get("exprType").asText());
        assertEquals("OR", nonEqui.get("operator").asText());
        assertEquals(BOOLEAN_TYPE_ID, nonEqui.get("returnType").asInt());

        JsonNode left = nonEqui.get("left");
        assertEquals("FIELD_REFERENCE", left.get("exprType").asText());
        assertEquals(BOOLEAN_TYPE_ID, left.get("dataType").asInt());
        assertEquals(LEFT_BOOL_INDEX, left.get("colVal").asInt());

        JsonNode literal = nonEqui.get("right");
        assertEquals("LITERAL", literal.get("exprType").asText());
        assertEquals(BOOLEAN_TYPE_ID, literal.get("dataType").asInt());
        assertFalse(literal.get("isNull").asBoolean());
        assertTrue(literal.get("value").isBoolean());
        assertTrue(literal.get("value").asBoolean());
    }

    private static JsonNode nonEquiCondition(RexNode condition) throws Exception {
        RowType leftType =
                RowType.of(
                        new LogicalType[] {
                            new IntType(),
                            new BigIntType(),
                            new BooleanType(),
                            new CharType(1),
                            new TimestampType(3)
                        },
                        new String[] {"c_int_a", "c_bigint_a", "c_boolean_a", "c_char_a", "ts_eval"});
        RowType rightType =
                RowType.of(
                        new LogicalType[] {
                            new IntType(),
                            new BigIntType(),
                            new BooleanType(),
                            new CharType(1),
                            new VarCharType(2147483647),
                            new TimestampType(3)
                        },
                        new String[] {
                            "c_int_b", "c_bigint_a", "c_boolean_b", "c_char_b", "c_string_b", "ts_eval"
                        });

        int leftCount = leftType.getFieldCount();
        int rightCount = rightType.getFieldCount();
        LogicalType[] outputTypes = new LogicalType[leftCount + rightCount];
        String[] outputNames = new String[leftCount + rightCount];
        for (int i = 0; i < leftCount; i++) {
            outputTypes[i] = leftType.getTypeAt(i);
            outputNames[i] = leftType.getFieldNames().get(i);
        }
        for (int i = 0; i < rightCount; i++) {
            outputTypes[leftCount + i] = rightType.getTypeAt(i);
            outputNames[leftCount + i] = rightType.getFieldNames().get(i) + "_right";
        }
        RowType outputType = RowType.of(outputTypes, outputNames);

        JoinSpec joinSpec =
                new JoinSpec(
                        FlinkJoinType.INNER,
                        new int[] {1},
                        new int[] {1},
                        new boolean[] {true},
                        condition);
        IntervalJoinSpec.WindowBounds windowBounds =
                new IntervalJoinSpec.WindowBounds(true, -21600000L, 43200000L, 4, 5);
        IntervalJoinSpec intervalJoinSpec = new IntervalJoinSpec(joinSpec, windowBounds);
        StreamExecIntervalJoin node =
                new StreamExecIntervalJoin(
                        new Configuration(),
                        intervalJoinSpec,
                        InputProperty.DEFAULT,
                        InputProperty.DEFAULT,
                        outputType,
                        "IntervalJoin[10]");

        Method method =
                StreamExecIntervalJoin.class.getDeclaredMethod(
                        "getExtraDescription",
                        String.class,
                        RowType.class,
                        RowType.class,
                        JoinSpec.class,
                        IntervalJoinSpec.WindowBounds.class);
        method.setAccessible(true);
        String json =
                (String)
                        method.invoke(
                                node, "IntervalJoin[10]", leftType, rightType, joinSpec, windowBounds);
        ObjectMapper objectMapper = JacksonMapperFactory.createObjectMapper();
        JsonNode description = objectMapper.readTree(json);
        return description.get("joinFunction").get("nonEquiCondition");
    }
}
