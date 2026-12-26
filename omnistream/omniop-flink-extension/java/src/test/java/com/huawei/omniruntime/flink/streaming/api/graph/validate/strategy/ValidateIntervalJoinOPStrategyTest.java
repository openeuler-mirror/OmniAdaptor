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

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link ValidateIntervalJoinOPStrategy}.
 *
 * <p>The strategy now mirrors {@link ValidateWindowJoinOPStrategy}: equi keys use the shared
 * {@code validateJoinKeyType} policy, the non-equi shape is strict BINARY + BOOLEAN delegated to
 * the Calc validator, and ordinary columns use the WindowJoin inner/outer type policy.
 */
class ValidateIntervalJoinOPStrategyTest {

    private static final ValidateIntervalJoinOPStrategy STRATEGY =
            new ValidateIntervalJoinOPStrategy();

    private static Map<String, Object> field(int dataType, int colVal) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "FIELD_REFERENCE");
        m.put("dataType", dataType);
        m.put("colVal", colVal);
        return m;
    }

    private static Map<String, Object> literal(int dataType, Object value) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "LITERAL");
        m.put("dataType", dataType);
        m.put("isNull", value == null);
        if (value != null) {
            m.put("value", value);
        }
        return m;
    }

    private static Map<String, Object> binary(
            String operator, int returnType, Object left, Object right) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "BINARY");
        m.put("operator", operator);
        m.put("returnType", returnType);
        m.put("left", left);
        m.put("right", right);
        return m;
    }

    private static Map<String, Object> comparison(
            String op, int dataType, Object left, Object right) {
        return binary(op, 4, left, right);
    }

    private static Map<String, Object> comparison(
            String op, int dataType, int leftCol, int rightCol) {
        return comparison(op, dataType, field(dataType, leftCol), field(dataType, rightCol));
    }

    private static Map<String, Object> logical(String op, Object left, Object right) {
        return binary(op, 4, left, right);
    }

    private static Map<String, Object> logicalNot(Object expr) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "UNARY");
        m.put("returnType", 4);
        m.put("operator", "NOT");
        m.put("expr", expr);
        return m;
    }

    private static Map<String, Object> function(String name, int returnType, Object... args) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "FUNCTION");
        m.put("returnType", returnType);
        m.put("function_name", name);
        m.put("arguments", new ArrayList<>(Arrays.asList(args)));
        return m;
    }

    private static Map<String, Object> inCondition(Object value, Object... args) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "IN");
        m.put("returnType", 4);
        List<Object> arguments = new ArrayList<>();
        arguments.add(value);
        arguments.addAll(Arrays.asList(args));
        m.put("arguments", arguments);
        return m;
    }

    private static Map<String, Object> betweenCondition(Object value, Object lower, Object upper) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exprType", "BETWEEN");
        m.put("returnType", 4);
        m.put("value", value);
        m.put("lower_bound", lower);
        m.put("upper_bound", upper);
        return m;
    }

    private static Map<String, Object> baseDescription() {
        Map<String, Object> m = new HashMap<>();
        m.put("operator", "RowTimeIntervalJoin");
        m.put("isEventTime", Boolean.TRUE);
        m.put("joinType", "LeftOuterJoin");
        List<String> inputs = new ArrayList<>(
                Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", "BIGINT", "INTEGER"));
        List<String> outputs = new ArrayList<>(inputs);
        outputs.addAll(inputs);
        m.put("leftInputTypes", new ArrayList<>(inputs));
        m.put("rightInputTypes", new ArrayList<>(inputs));
        m.put("outputTypes", outputs);
        m.put("leftJoinKey", Collections.singletonList(1));
        m.put("rightJoinKey", Collections.singletonList(1));
        m.put("leftTimeIndex", 0);
        m.put("rightTimeIndex", 0);
        m.put("leftLowerBound", -10L);
        m.put("leftUpperBound", 20L);
        setJoinFunctionCondition(m, comparison("LESS_THAN", 1, 2, 5));
        return m;
    }

    private static void setJoinFunctionCondition(Map<String, Object> m, Object condition) {
        Map<String, Object> joinFunction = new HashMap<>();
        joinFunction.put("nonEquiCondition", condition);
        joinFunction.put("filterNulls", Collections.singletonList(true));
        m.put("joinFunction", joinFunction);
    }

    private static Map<String, Object> descriptionWithKey(String keyType) {
        Map<String, Object> m = baseDescription();
        List<String> left = new ArrayList<>(
                Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", keyType, "INTEGER"));
        List<String> right = new ArrayList<>(left);
        List<String> outputs = new ArrayList<>(left);
        outputs.addAll(right);
        m.put("leftInputTypes", left);
        m.put("rightInputTypes", right);
        m.put("outputTypes", outputs);
        m.put("leftJoinKey", Collections.singletonList(1));
        m.put("rightJoinKey", Collections.singletonList(1));
        return m;
    }

    private static void setNonEquiColumn(
            Map<String, Object> m, String physicalType, int dataType) {
        List<String> left = new ArrayList<>(
                Arrays.asList("TIMESTAMP_WITHOUT_TIME_ZONE(3)", "BIGINT", physicalType));
        List<String> right = new ArrayList<>(left);
        List<String> outputs = new ArrayList<>(left);
        outputs.addAll(right);
        m.put("leftInputTypes", left);
        m.put("rightInputTypes", right);
        m.put("outputTypes", outputs);
        setJoinFunctionCondition(m, comparison("LESS_THAN", dataType, 2, 5));
    }

    private static Map<String, Object> descriptionFor(
            String joinType, String physicalType, int dataType) {
        Map<String, Object> m = baseDescription();
        m.put("joinType", joinType);
        setNonEquiColumn(m, physicalType, dataType);
        return m;
    }

    private static Map<String, Object> descriptionWithTimeType(String timeType) {
        Map<String, Object> m = baseDescription();
        List<String> left = new ArrayList<>(Arrays.asList(timeType, "BIGINT", "INTEGER"));
        List<String> right = new ArrayList<>(left);
        List<String> outputs = new ArrayList<>(left);
        outputs.addAll(right);
        m.put("leftInputTypes", left);
        m.put("rightInputTypes", right);
        m.put("outputTypes", outputs);
        m.put("leftTimeIndex", 0);
        m.put("rightTimeIndex", 0);
        return m;
    }

    // ---------------------------------------------------------------------
    // Equi keys: shared validateJoinKeyType policy {INTEGER, BIGINT, VARCHAR}.
    // ---------------------------------------------------------------------

    @Test
    @DisplayName("equi keys are limited to INTEGER, BIGINT and VARCHAR")
    void testEquiKeyTypes() {
        for (String keyType : Arrays.asList(
                "INTEGER",
                "BIGINT",
                "BIGINT NOT NULL",
                "VARCHAR(9)",
                "VARCHAR(2147483647)",
                "VARCHAR(9) NOT NULL")) {
            assertTrue(
                    STRATEGY.executeValidateOperator(descriptionWithKey(keyType)),
                    "expected supported key type: " + keyType);
        }

        for (String keyType : Arrays.asList(
                "INT",
                "STRING",
                "CHAR",
                "CHAR(1)",
                "BOOLEAN",
                "DATE",
                "TIME_WITHOUT_TIME_ZONE(3)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)",
                "DECIMAL64(10,2)",
                "DECIMAL128(38,10)")) {
            assertFalse(
                    STRATEGY.executeValidateOperator(descriptionWithKey(keyType)),
                    "expected fallback for key type: " + keyType);
        }
    }

    // ---------------------------------------------------------------------
    // Non-equi: covered column types.
    // ---------------------------------------------------------------------

    @Test
    @DisplayName("non-equi supports the covered column types")
    void acceptsWhitelistedTypes() {
        Object[][] cases = {
            {"INTEGER", 1},
            {"BIGINT", 2},
            {"VARCHAR(2147483647)", 15},
            {"STRING", 15},
            {"CHAR", 15},
            {"BOOLEAN", 1},
            {"BOOLEAN", 4},
            {"DATE", 1},
            {"TIME_WITHOUT_TIME_ZONE(3)", 2},
            {"TIMESTAMP_WITHOUT_TIME_ZONE(3)", 2},
            {"TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)", 2}
        };
        for (Object[] c : cases) {
            Map<String, Object> m = baseDescription();
            setNonEquiColumn(m, (String) c[0], (Integer) c[1]);
            assertTrue(
                    STRATEGY.executeValidateOperator(m),
                    "expected supported non-equi type: " + c[0]);
        }
    }

    @Test
    @DisplayName("ordinary-column policy is identical for every join type")
    void testColumnPolicySameForAllJoinTypes() {
        // RowTimeIntervalJoin is a single operator; inner/outer share one column policy.
        for (String joinType : Arrays.asList(
                "InnerJoin", "LeftOuterJoin", "RightOuterJoin", "FullOuterJoin")) {
            assertTrue(
                    STRATEGY.executeValidateOperator(descriptionFor(joinType, "DATE", 1)),
                    joinType + " should accept DATE");
            assertTrue(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)", 2)),
                    joinType + " should accept TIMESTAMP_LTZ(3)");
            assertFalse(
                    STRATEGY.executeValidateOperator(descriptionFor(joinType, "DOUBLE", 3)),
                    joinType + " should reject DOUBLE");
            assertFalse(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "DECIMAL64(10,2)", 6)),
                    joinType + " should reject DECIMAL64");
            assertFalse(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "DECIMAL128(38,10)", 7)),
                    joinType + " should reject DECIMAL128");
            // LTZ(0/1/2) are only allowed at the time-column position, not as ordinary columns.
            assertFalse(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)", 2)),
                    joinType + " should reject TIMESTAMP_LTZ(0) as an ordinary column");
            // Nanosecond timestamps must fall back.
            assertFalse(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "TIMESTAMP_WITHOUT_TIME_ZONE(9)", 2)),
                    joinType + " should reject TIMESTAMP(9)");
            assertFalse(
                    STRATEGY.executeValidateOperator(
                            descriptionFor(joinType, "TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)", 2)),
                    joinType + " should reject TIMESTAMP_LTZ(9)");
        }
    }

    @Test
    @DisplayName("time column accepts TIMESTAMP(p)/TIMESTAMP_LTZ(p) with p in [0,3]")
    void testTimeColumnTimestampPrecisionRange() {
        for (String timeType : Arrays.asList(
                "TIMESTAMP_WITHOUT_TIME_ZONE(0)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(1)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(2)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(1)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(2)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)")) {
            assertTrue(
                    STRATEGY.executeValidateOperator(descriptionWithTimeType(timeType)),
                    "expected supported time column: " + timeType);
        }

        for (String timeType : Arrays.asList(
                "TIMESTAMP_WITHOUT_TIME_ZONE(4)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(6)",
                "TIMESTAMP_WITHOUT_TIME_ZONE(9)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(4)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)",
                "TIMESTAMP_WITH_TIME_ZONE(3)")) {
            assertFalse(
                    STRATEGY.executeValidateOperator(descriptionWithTimeType(timeType)),
                    "expected fallback for time column: " + timeType);
        }
    }

    @Test
    @DisplayName("TIMESTAMP_LTZ(0/1/2) allowed only at the time-column position")
    void testLtzLowPrecisionOnlyAtTimeColumn() {
        for (String timeType : Arrays.asList(
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(1)",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE(2)")) {
            assertTrue(
                    STRATEGY.executeValidateOperator(descriptionWithTimeType(timeType)),
                    "expected supported time column: " + timeType);

            Map<String, Object> ordinaryColumn = baseDescription();
            setNonEquiColumn(ordinaryColumn, timeType, 2);
            assertFalse(
                    STRATEGY.executeValidateOperator(ordinaryColumn),
                    "expected fallback for ordinary column: " + timeType);
        }
    }

    @Test
    @DisplayName("column-vs-literal comparison accepted")
    void acceptsColumnLiteralComparison() {
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(
                m, comparison("GREATER_THAN_OR_EQUAL", 1, field(1, 2), literal(1, 7)));
        assertTrue(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("binary AND/OR accepted; top-level NOT falls back")
    void acceptsCompoundConditions() {
        Map<String, Object> and = baseDescription();
        setJoinFunctionCondition(
                and,
                logical(
                        "AND",
                        comparison("LESS_THAN", 1, 2, 5),
                        comparison("GREATER_THAN", 1, 2, 0)));
        assertTrue(STRATEGY.executeValidateOperator(and));

        Map<String, Object> or = baseDescription();
        setJoinFunctionCondition(
                or,
                logical(
                        "OR",
                        comparison("LESS_THAN", 1, 2, 5),
                        comparison("EQUAL", 1, field(1, 2), literal(1, 9))));
        assertTrue(STRATEGY.executeValidateOperator(or));

        Map<String, Object> not = baseDescription();
        setJoinFunctionCondition(not, logicalNot(comparison("LESS_THAN", 1, 2, 5)));
        assertFalse(STRATEGY.executeValidateOperator(not));
    }

    @Test
    @DisplayName("temporal precision greater than 3 rejected")
    void rejectsHighPrecisionTemporal() {
        for (String type : new String[] {
            "TIME_WITHOUT_TIME_ZONE(6)",
            "TIMESTAMP_WITHOUT_TIME_ZONE(6)",
            "TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)"
        }) {
            Map<String, Object> m = baseDescription();
            setNonEquiColumn(m, type, 2);
            assertFalse(STRATEGY.executeValidateOperator(m), "expected fallback for " + type);
        }
    }

    @Test
    @DisplayName("types outside the whitelist rejected")
    void rejectsUnsupportedTypes() {
        Object[][] cases = {
            {"FLOAT", 0},
            {"DOUBLE", 3},
            {"DECIMAL64(10,2)", 6},
            {"SMALLINT", 5},
            {"TINYINT", 5},
            {"BINARY(3)", 20},
            {"VARBINARY(3)", 20},
            {"ARRAY<INTEGER>", 0},
            {"MAP<INTEGER, INTEGER>", 0},
            {"ROW<f0 INTEGER>", 0},
            {"TIMESTAMP_WITH_TIME_ZONE(3)", 2}
        };
        for (Object[] c : cases) {
            Map<String, Object> m = baseDescription();
            setNonEquiColumn(m, (String) c[0], (Integer) c[1]);
            assertFalse(
                    STRATEGY.executeValidateOperator(m), "expected fallback for " + c[0]);
        }
    }

    @Test
    @DisplayName("arithmetic and CAST expression trees accepted")
    void acceptsArithmeticAndCast() {
        Map<String, Object> arithmeticCondition = baseDescription();
        Map<String, Object> leftPlusOne =
                binary("ADD", 1, field(1, 2), literal(1, 1));
        setJoinFunctionCondition(
                arithmeticCondition, comparison("LESS_THAN", 1, leftPlusOne, field(1, 5)));
        assertTrue(STRATEGY.executeValidateOperator(arithmeticCondition));

        Map<String, Object> castCondition = baseDescription();
        setJoinFunctionCondition(
                castCondition,
                comparison("LESS_THAN", 1, function("CAST", 2, field(1, 2)), field(1, 5)));
        assertTrue(STRATEGY.executeValidateOperator(castCondition));
    }

    @Test
    @DisplayName("LIKE is accepted nested in a binary condition; a top-level function falls back")
    void acceptsNestedFunction() {
        Map<String, Object> like = baseDescription();
        setNonEquiColumn(like, "VARCHAR(2147483647)", 15);
        setJoinFunctionCondition(
                like,
                logical(
                        "AND",
                        function("LIKE", 4, field(15, 2), literal(15, "k%")),
                        comparison("LESS_THAN", 15, 2, 5)));
        assertTrue(STRATEGY.executeValidateOperator(like));

        Map<String, Object> topLike = baseDescription();
        setNonEquiColumn(topLike, "VARCHAR(2147483647)", 15);
        setJoinFunctionCondition(topLike, function("LIKE", 4, field(15, 2), literal(15, "k%")));
        assertFalse(STRATEGY.executeValidateOperator(topLike));
    }

    @Test
    @DisplayName("top-level IN/BETWEEN fall back; nested IN/BETWEEN are accepted")
    void topLevelInAndBetweenFallBack() {
        Map<String, Object> in = baseDescription();
        setJoinFunctionCondition(in, inCondition(field(1, 2), literal(1, 5), literal(1, 7)));
        assertFalse(STRATEGY.executeValidateOperator(in));

        Map<String, Object> between = baseDescription();
        setJoinFunctionCondition(
                between, betweenCondition(field(1, 2), literal(1, 1), literal(1, 10)));
        assertFalse(STRATEGY.executeValidateOperator(between));

        Map<String, Object> nested = baseDescription();
        setJoinFunctionCondition(
                nested,
                logical(
                        "AND",
                        inCondition(field(1, 2), literal(1, 5), literal(1, 7)),
                        comparison("LESS_THAN", 1, 2, 5)));
        assertTrue(STRATEGY.executeValidateOperator(nested));
    }

    @Test
    @DisplayName("no function-name allowlist: unknown functions are accepted (may fail at runtime)")
    void acceptsUnknownFunctionNested() {
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(
                m,
                logical(
                        "AND",
                        function("definitely_not_registered", 4, field(1, 2), field(1, 5)),
                        comparison("LESS_THAN", 1, 2, 5)));
        assertTrue(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("function result outside the previous type set is now accepted")
    void acceptsFunctionProducingUnsupportedType() {
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(
                m, comparison("LESS_THAN", 1, function("sqrt", 3, field(1, 2)), field(1, 5)));
        assertTrue(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("arithmetic with non-integer operands is now accepted")
    void acceptsNonIntegerArithmetic() {
        Map<String, Object> m = baseDescription();
        setNonEquiColumn(m, "VARCHAR(2147483647)", 15);
        setJoinFunctionCondition(
                m,
                comparison(
                        "LESS_THAN",
                        15,
                        binary("ADD", 15, field(15, 2), field(15, 5)),
                        field(15, 5)));
        assertTrue(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("non-boolean top-level condition rejected")
    void rejectsNonBooleanTopLevel() {
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(m, binary("ADD", 1, field(1, 2), literal(1, 1)));
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("INVALID expression node rejected")
    void rejectsInvalidExpression() {
        Map<String, Object> invalid = new LinkedHashMap<>();
        invalid.put("exprType", "INVALID");
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(m, invalid);
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("JSON dataType is not cross-checked against the physical column type")
    void acceptsMismatchedFieldDataType() {
        Map<String, Object> m = baseDescription();
        setJoinFunctionCondition(m, comparison("LESS_THAN", 1, field(1, 2), field(2, 5)));
        assertTrue(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("known Calc type ids accepted for non-equi operands")
    void acceptsKnownTypeIdsForNonEqui() {
        for (int typeId : new int[] {6, 7, 3, 5, 2, 4}) {
            Map<String, Object> m = baseDescription();
            setJoinFunctionCondition(m, comparison("LESS_THAN", typeId, 2, 5));
            assertTrue(STRATEGY.executeValidateOperator(m), "dataTypeId: " + typeId);
        }
    }

    @Test
    @DisplayName("legacy top-level non-equi condition rejected")
    void rejectsLegacyTopLevelNonEquiCondition() {
        Map<String, Object> m = baseDescription();
        m.remove("joinFunction");
        m.put("nonEquiCondition", comparison("LESS_THAN", 1, 2, 5));
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("missing leftInputTypes falls back without throwing")
    void missingLeftInputTypesFallsBack() {
        Map<String, Object> m = baseDescription();
        m.remove("leftInputTypes");
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("missing rightInputTypes falls back without throwing")
    void missingRightInputTypesFallsBack() {
        Map<String, Object> m = baseDescription();
        m.remove("rightInputTypes");
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("missing outputTypes falls back without throwing")
    void missingOutputTypesFallsBack() {
        Map<String, Object> m = baseDescription();
        m.remove("outputTypes");
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    @Test
    @DisplayName("null type element falls back without throwing")
    void nullTypeElementFallsBack() {
        Map<String, Object> m = baseDescription();
        @SuppressWarnings("unchecked")
        List<String> outputs = (List<String>) m.get("outputTypes");
        outputs.add(null);
        assertFalse(STRATEGY.executeValidateOperator(m));
    }

    // ---------------------------------------------------------------------
    // BOOLEAN non-equi condition semantics (native i1 codegen contract).
    // ---------------------------------------------------------------------

    @Test
    @DisplayName("boolean logical and comparison conditions are accepted")
    void acceptsBooleanLogicalConditions() {
        Map<String, Object> orFields = baseDescription();
        setJoinFunctionCondition(orFields, logical("OR", field(4, 2), field(4, 5)));
        assertTrue(STRATEGY.executeValidateOperator(orFields));

        Map<String, Object> andMixed = baseDescription();
        setJoinFunctionCondition(
                andMixed,
                logical("AND", field(4, 2), comparison("LESS_THAN", 1, 2, 5)));
        assertTrue(STRATEGY.executeValidateOperator(andMixed));

        Map<String, Object> nestedNot = baseDescription();
        setJoinFunctionCondition(
                nestedNot, logical("OR", logicalNot(field(4, 2)), field(4, 5)));
        assertTrue(STRATEGY.executeValidateOperator(nestedNot));

        Map<String, Object> boolLiteral = baseDescription();
        setJoinFunctionCondition(boolLiteral, logical("OR", field(4, 2), literal(4, true)));
        assertTrue(STRATEGY.executeValidateOperator(boolLiteral));

        Map<String, Object> boolComparison = baseDescription();
        setJoinFunctionCondition(boolComparison, comparison("LESS_THAN", 4, 2, 5));
        assertTrue(STRATEGY.executeValidateOperator(boolComparison));
    }

    @Test
    @DisplayName("non-boolean logical operands and mixed boolean comparisons fall back")
    void rejectsNonBooleanLogicalOperands() {
        Map<String, Object> andInts = baseDescription();
        setJoinFunctionCondition(andInts, logical("AND", field(1, 2), field(1, 5)));
        assertFalse(STRATEGY.executeValidateOperator(andInts));

        Map<String, Object> orMixed = baseDescription();
        setJoinFunctionCondition(
                orMixed,
                logical("OR", comparison("LESS_THAN", 1, 2, 5), field(1, 5)));
        assertFalse(STRATEGY.executeValidateOperator(orMixed));

        Map<String, Object> notInt = baseDescription();
        setJoinFunctionCondition(
                notInt, logical("OR", logicalNot(field(1, 2)), field(4, 5)));
        assertFalse(STRATEGY.executeValidateOperator(notInt));

        Map<String, Object> mixedComparison = baseDescription();
        setJoinFunctionCondition(
                mixedComparison, comparison("LESS_THAN", 4, field(4, 2), field(1, 5)));
        assertFalse(STRATEGY.executeValidateOperator(mixedComparison));
    }

    @Test
    @DisplayName("boolean casts, IN/BETWEEN and unsupported boolean functions fall back")
    void rejectsUnsupportedBooleanExpressions() {
        Map<String, Object> boolToInt = baseDescription();
        setJoinFunctionCondition(
                boolToInt,
                comparison("LESS_THAN", 1, function("CAST", 1, field(4, 2)), field(1, 5)));
        assertFalse(STRATEGY.executeValidateOperator(boolToInt));

        Map<String, Object> intToBool = baseDescription();
        setJoinFunctionCondition(
                intToBool,
                comparison("EQUAL", 4, function("CAST", 4, field(1, 2)), field(4, 5)));
        assertFalse(STRATEGY.executeValidateOperator(intToBool));

        Map<String, Object> identityBoolCast = baseDescription();
        setJoinFunctionCondition(
                identityBoolCast,
                comparison("EQUAL", 4, function("CAST", 4, field(4, 2)), field(4, 5)));
        assertTrue(STRATEGY.executeValidateOperator(identityBoolCast));

        Map<String, Object> boolToString = baseDescription();
        setJoinFunctionCondition(
                boolToString,
                comparison(
                        "EQUAL",
                        15,
                        function("flink_boolean_to_string", 15, field(4, 2)),
                        literal(15, "true")));
        assertFalse(STRATEGY.executeValidateOperator(boolToString));

        Map<String, Object> boolIn = baseDescription();
        setJoinFunctionCondition(
                boolIn,
                logical(
                        "AND",
                        inCondition(field(4, 2), literal(4, true), literal(4, false)),
                        comparison("LESS_THAN", 1, 2, 5)));
        assertFalse(STRATEGY.executeValidateOperator(boolIn));

        Map<String, Object> boolBetween = baseDescription();
        setJoinFunctionCondition(
                boolBetween,
                logical(
                        "AND",
                        betweenCondition(field(4, 2), literal(4, false), literal(4, true)),
                        comparison("LESS_THAN", 1, 2, 5)));
        assertFalse(STRATEGY.executeValidateOperator(boolBetween));

        Map<String, Object> boolArithmetic = baseDescription();
        setJoinFunctionCondition(
                boolArithmetic,
                comparison(
                        "LESS_THAN",
                        1,
                        binary("ADD", 1, field(4, 2), literal(1, 1)),
                        field(1, 5)));
        assertFalse(STRATEGY.executeValidateOperator(boolArithmetic));
    }
}
