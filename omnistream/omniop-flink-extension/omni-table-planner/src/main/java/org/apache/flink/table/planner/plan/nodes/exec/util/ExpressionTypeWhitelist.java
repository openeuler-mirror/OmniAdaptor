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
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Type whitelist for expressions covered by the 1206 NS/NA pilot.
 *
 * <p>An absent entry keeps the existing validation. An empty list requires Flink execution.
 * Matching an entry still requires the existing native operator checks to pass.
 */
final class ExpressionTypeWhitelist {
    private static final Map<String, List<Predicate<RexCall>>> SCALAR_SIGNATURES = new HashMap<>();

    static {
        SCALAR_SIGNATURES.put("<>", Collections.singletonList(call ->
                matchesOperands(call, ExpressionTypeWhitelist::isEqualityType,
                        ExpressionTypeWhitelist::isEqualityType)));
        SCALAR_SIGNATURES.put("<", Collections.singletonList(call ->
                matchesOperands(call, ExpressionTypeWhitelist::isOrderingType,
                        ExpressionTypeWhitelist::isOrderingType)));
        SCALAR_SIGNATURES.put("ABS", Collections.singletonList(call ->
                matchesOperands(call, type -> hasType(type, SqlTypeName.INTEGER, SqlTypeName.BIGINT,
                        SqlTypeName.DOUBLE, SqlTypeName.DECIMAL, SqlTypeName.NULL))));
        SCALAR_SIGNATURES.put("ROUND", Arrays.asList(
                call -> call.getOperands().size() == 1,
                call -> matchesOperands(call,
                        type -> hasType(type, SqlTypeName.INTEGER, SqlTypeName.DOUBLE, SqlTypeName.NULL),
                        type -> hasType(type, SqlTypeName.INTEGER, SqlTypeName.NULL))));
        SCALAR_SIGNATURES.put("||", Collections.singletonList(call ->
                matchesOperands(call, ExpressionTypeWhitelist::isString, ExpressionTypeWhitelist::isString)));
        SCALAR_SIGNATURES.put("CONCAT_WS", Collections.singletonList(call ->
                !call.getOperands().isEmpty() && call.getOperands().stream()
                        .map(RexNode::getType).allMatch(ExpressionTypeWhitelist::isString)));
        SCALAR_SIGNATURES.put("CAST", Collections.singletonList(call ->
                // The pilot covers CAST AS STRING (unbounded VARCHAR).
                !isUnboundedVarchar(call.getType()) || matchesOperands(call, ExpressionTypeWhitelist::canCastToString)));
        SCALAR_SIGNATURES.put("DATE_FORMAT", Collections.singletonList(call ->
                matchesOperands(call, type -> isMillisecondTimestamp(type) || isTimestampLtz3(type),
                        ExpressionTypeWhitelist::isString)));
        SCALAR_SIGNATURES.put("UNIX_TIMESTAMP", Arrays.asList(
                call -> call.getOperands().isEmpty(),
                call -> matchesOperands(call, ExpressionTypeWhitelist::isString),
                call -> matchesOperands(call, ExpressionTypeWhitelist::isString, ExpressionTypeWhitelist::isString)));
    }

    private ExpressionTypeWhitelist() {
    }

    static boolean supportsScalarCall(RexCall call) {
        String name = call.getKind() == SqlKind.CAST
                ? "CAST" : call.getOperator().getName().toUpperCase(Locale.ROOT);
        List<Predicate<RexCall>> signatures = SCALAR_SIGNATURES.get(name);
        return signatures == null || signatures.stream().anyMatch(signature -> signature.test(call));
    }

    @SafeVarargs
    private static boolean matchesOperands(RexCall call, Predicate<RelDataType>... types) {
        List<RexNode> operands = call.getOperands();
        if (operands.size() != types.length) {
            return false;
        }
        for (int i = 0; i < types.length; i++) {
            if (!types[i].test(operands.get(i).getType())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isEqualityType(RelDataType type) {
        return isOrderingType(type) || type.getSqlTypeName() == SqlTypeName.BOOLEAN
                || isTimestampLtz3(type);
    }

    private static boolean isOrderingType(RelDataType type) {
        return hasType(type, SqlTypeName.BIGINT, SqlTypeName.INTEGER, SqlTypeName.VARCHAR,
                SqlTypeName.DECIMAL, SqlTypeName.NULL) || isMillisecondTimestamp(type);
    }

    private static boolean canCastToString(RelDataType type) {
        return isString(type) || isMillisecondTimestamp(type) || isTimestampLtz3(type)
                || hasType(type, SqlTypeName.BIGINT, SqlTypeName.INTEGER, SqlTypeName.DECIMAL,
                        SqlTypeName.DATE, SqlTypeName.DOUBLE, SqlTypeName.BOOLEAN);
    }

    private static boolean isTimestampLtz3(RelDataType type) {
        return type.getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE && type.getPrecision() == 3;
    }

    private static boolean isMillisecondTimestamp(RelDataType type) {
        return type.getSqlTypeName() == SqlTypeName.TIMESTAMP && type.getPrecision() >= 0 && type.getPrecision() <= 3;
    }

    private static boolean isString(RelDataType type) {
        return hasType(type, SqlTypeName.CHAR, SqlTypeName.VARCHAR, SqlTypeName.NULL);
    }

    private static boolean isUnboundedVarchar(RelDataType type) {
        return type.getSqlTypeName() == SqlTypeName.VARCHAR && type.getPrecision() == Integer.MAX_VALUE;
    }

    private static boolean hasType(RelDataType type, SqlTypeName... names) {
        return Arrays.asList(names).contains(type.getSqlTypeName());
    }
}
