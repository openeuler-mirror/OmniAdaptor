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

package org.apache.flink.table.planner.plan.nodes.exec.util;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.plan.nodes.exec.util.RexNodeUtil.SpecialExprType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Math/numeric special-expression registrations extracted from {@link RexNodeUtil}.
 *
 * <p>Functions that compute on binary floating-point inputs reuse
 * {@link RexNodeUtil#handleSimpleFunction} and convert DECIMAL operands using Flink's rules.
 */
final class MathExprHandlers {
    private static final Logger LOG = LoggerFactory.getLogger(MathExprHandlers.class);

    private MathExprHandlers() {
    }

    private static Map<String, Object> handleSign(RexCall call, List<RexNode> operands,
            Map<String, Object> json, SpecialExprType type) {
        Map<String, Object> function = RexNodeUtil.handleSimpleFunction(call, operands, json, type);
        if (operands.get(0).getType().getSqlTypeName() == SqlTypeName.DOUBLE) {
            function.put("function_name", "flink_sign");
        }
        return function;
    }

    /** Register operator names, native function names and handlers for all math expressions. */
    static void register() {
        RexNodeUtil.specialOperatorMap.put("ROUND", SpecialExprType.ROUND);
        RexNodeUtil.specialOperatorMap.put("GREATEST", SpecialExprType.GREATEST);
        RexNodeUtil.specialOperatorMap.put("LEAST", SpecialExprType.LEAST);
        RexNodeUtil.specialOperatorMap.put("SINH", SpecialExprType.SINH);
        RexNodeUtil.specialOperatorMap.put("COS", SpecialExprType.COS);
        RexNodeUtil.specialOperatorMap.put("COT", SpecialExprType.COT);
        RexNodeUtil.specialOperatorMap.put("ASIN", SpecialExprType.ASIN);
        RexNodeUtil.specialOperatorMap.put("ACOS", SpecialExprType.ACOS);
        RexNodeUtil.specialOperatorMap.put("ATAN", SpecialExprType.ATAN);
        RexNodeUtil.specialOperatorMap.put("ATAN2", SpecialExprType.ATAN2);
        RexNodeUtil.specialOperatorMap.put("COSH", SpecialExprType.COSH);
        RexNodeUtil.specialOperatorMap.put("DEGREES", SpecialExprType.DEGREES);
        RexNodeUtil.specialOperatorMap.put("SIGN", SpecialExprType.SIGN);
        RexNodeUtil.specialOperatorMap.put("SIN", SpecialExprType.SIN);
        RexNodeUtil.specialOperatorMap.put("TAN", SpecialExprType.TAN);
        RexNodeUtil.specialOperatorMap.put("TANH", SpecialExprType.TANH);
        RexNodeUtil.specialOperatorMap.put("RADIANS", SpecialExprType.RADIANS);
        RexNodeUtil.specialOperatorMap.put("PI", SpecialExprType.PI);
        RexNodeUtil.specialOperatorMap.put("E", SpecialExprType.E);
        RexNodeUtil.specialOperatorMap.put("RAND", SpecialExprType.RAND);
        RexNodeUtil.specialOperatorMap.put("RAND_INTEGER", SpecialExprType.RAND_INTEGER);
        RexNodeUtil.specialOperatorMap.put("TRUNCATE", SpecialExprType.TRUNCATE);
        RexNodeUtil.specialOperatorMap.put("FLOOR", SpecialExprType.FLOOR);
        RexNodeUtil.specialOperatorMap.put("CEIL", SpecialExprType.CEIL);
        RexNodeUtil.specialOperatorMap.put("CEILING", SpecialExprType.CEIL);
        RexNodeUtil.specialOperatorMap.put("EXP", SpecialExprType.EXP);
        RexNodeUtil.specialOperatorMap.put("LN", SpecialExprType.LN);
        RexNodeUtil.specialOperatorMap.put("ABS", SpecialExprType.ABS);
        RexNodeUtil.specialOperatorMap.put("POWER", SpecialExprType.POWER);
        RexNodeUtil.specialOperatorMap.put("LOG", SpecialExprType.LOG);
        RexNodeUtil.specialOperatorMap.put("LOG2", SpecialExprType.LOG2);
        RexNodeUtil.specialOperatorMap.put("LOG10", SpecialExprType.LOG10);

        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ROUND, "round");
        // "flink_" prefixed natives exist where Flink semantics diverge from Spark's:
        //   GREATEST/LEAST: Flink propagates NULL, Spark skips NULL arguments.
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.GREATEST, "flink_greatest");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LEAST, "flink_least");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SINH, "sinh");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.COS, "cos");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.COT, "cot");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ASIN, "asin");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ACOS, "acos");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ATAN, "atan");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ATAN2, "flink_atan2");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.COSH, "cosh");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.DEGREES, "flink_degrees");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SIGN, "sign");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SIN, "sin");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.TAN, "tan");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.TANH, "tanh");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.RADIANS, "radians");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.PI, "pi");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.E, "e");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.RAND, "flink_rand");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.RAND_INTEGER, "rand_integer");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.TRUNCATE, "truncate");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ABS, "abs");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.EXP, "exp");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LN, "ln");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.POWER, "power");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LOG, "flink_log");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LOG2, "flink_log2");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LOG10, "flink_log10");

        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ROUND, MathExprHandlers::handleRound);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.GREATEST, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LEAST, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SINH, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.COS, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.COT, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ASIN, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ACOS, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ATAN, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ATAN2, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.COSH, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.DEGREES, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SIGN, MathExprHandlers::handleSign);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SIN, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.TAN, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.TANH, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RADIANS, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.PI, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.E, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RAND, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RAND_INTEGER, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.TRUNCATE, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.FLOOR, MathExprHandlers::handleFloor);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.CEIL, MathExprHandlers::handleCeil);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.EXP, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LN, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ABS, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.POWER, MathExprHandlers::handleDoubleMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LOG, MathExprHandlers::handleLogMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LOG2, MathExprHandlers::handleLogMath);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LOG10, MathExprHandlers::handleLogMath);
    }

    static Map<String, Object> handleFloor(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        if (operands.size() == 1) {
            jsonMap.put("function_name", "floor");
            List<Map<String, Object>> floorArgList = new ArrayList<>();
            floorArgList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
            jsonMap.put("arguments", floorArgList);
        } else {
            jsonMap.put("function_name", "flink_floor_time");
            List<Map<String, Object>> floorTimeArgList = new ArrayList<>();
            floorTimeArgList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
            Map<String, Object> unitMap = RexNodeUtil.buildJsonMap(operands.get(1));
            unitMap.put("dataType", 15);
            unitMap.put("width", 2147483647);
            floorTimeArgList.add(unitMap);
            // TIMESTAMP_LTZ: Flink uses the session-timezone aware timestampFloor for
            // HOUR and the calendar units. Route to the _with_tz variant; the session
            // timezone is read from QueryConfig on the native side. MINUTE/SECOND keep
            // the plain arithmetic path.
            if (rexCall.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                    && isTzAwareUnit(RexNodeUtil.getSymbolLiteralName(operands.get(1)))) {
                jsonMap.put("function_name", "flink_floor_time_with_tz");
            }
            jsonMap.put("arguments", floorTimeArgList);
            if (rexCall.getType().getSqlTypeName() == SqlTypeName.TIME) {
                String flagFloor = RexNodeUtil.getSymbolLiteralName(operands.get(1));
                switch (flagFloor) {
                    case "DAY":
                    case "WEEK":
                    case "MONTH":
                    case "QUARTER":
                    case "YEAR":
                        jsonMap.put("exprType", "INVALID");
                        LOG.info("FLOOR function need HOUR, MINUTE or SECOND when use Time type");
                        break;
                    default:
                        break;
                }
            }
        }
        return jsonMap;
    }

    static Map<String, Object> handleCeil(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        if (operands.size() == 1) {
            jsonMap.put("function_name", "ceil");
            List<Map<String, Object>> ceilArgList = new ArrayList<>();
            ceilArgList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
            jsonMap.put("arguments", ceilArgList);
        } else {
            jsonMap.put("function_name", "flink_ceil_time");
            List<Map<String, Object>> ceilTimeArgList = new ArrayList<>();
            ceilTimeArgList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
            Map<String, Object> ceilMap = RexNodeUtil.buildJsonMap(operands.get(1));
            ceilMap.put("dataType", 15);
            ceilMap.put("width", 2147483647);
            ceilTimeArgList.add(ceilMap);
            // TIMESTAMP_LTZ: mirror Flink timestampCeil for HOUR and the calendar units.
            // The session timezone is read from QueryConfig on the native side.
            if (rexCall.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                    && isTzAwareUnit(RexNodeUtil.getSymbolLiteralName(operands.get(1)))) {
                jsonMap.put("function_name", "flink_ceil_time_with_tz");
            }
            jsonMap.put("arguments", ceilTimeArgList);
            if (rexCall.getType().getSqlTypeName() == SqlTypeName.TIME) {
                String flagCeil = RexNodeUtil.getSymbolLiteralName(operands.get(1));
                switch (flagCeil) {
                    case "DAY":
                    case "WEEK":
                    case "MONTH":
                    case "QUARTER":
                    case "YEAR":
                        jsonMap.put("exprType", "INVALID");
                        LOG.info("CEIL function need HOUR, MINUTE or SECOND when use Time type");
                        break;
                    default:
                        break;
                }
            }
        }
        return jsonMap;
    }

    /**
     * Units for which Flink's TIMESTAMP_LTZ FLOOR/CEIL applies the session timezone
     * (timestampFloor/timestampCeil). MINUTE/SECOND and finer use plain arithmetic.
     */
    private static boolean isTzAwareUnit(String unit) {
        switch (unit) {
            case "YEAR":
            case "QUARTER":
            case "MONTH":
            case "WEEK":
            case "DAY":
            case "HOUR":
                return true;
            default:
                return false;
        }
    }

    /** LOG(x) with a single argument is the natural logarithm. */
    static Map<String, Object> handleLogMath(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        Map<String, Object> result = handleDoubleMath(rexCall, operands, jsonMap, specialType);
        if (specialType == SpecialExprType.LOG && operands.size() == 1) {
            result.put("function_name", "ln");
        }
        return result;
    }

    private static Map<String, Object> handleRound(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        Map<String, Object> expression = RexNodeUtil.handleSimpleFunction(rexCall, operands, jsonMap, specialType);
        if (operands.get(0).getType().getSqlTypeName() == SqlTypeName.DOUBLE) {
            expression.put("function_name", "flink_round_double");
        }
        return expression;
    }

    private static int nativeTypeId(Map<String, Object> argMap) {
        Object typeId = argMap.get("returnType");
        if (typeId == null) {
            typeId = argMap.get("dataType");
        }
        return typeId instanceof Number ? ((Number) typeId).intValue() : -1;
    }

    /** Convert inputs as Flink does before invoking the native DOUBLE overload. */
    static Map<String, Object> handleDoubleMath(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        Map<String, Object> result = RexNodeUtil.handleSimpleFunction(rexCall, operands, jsonMap, specialType);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> args = (List<Map<String, Object>>) result.get("arguments");
        args.replaceAll(MathExprHandlers::castArgToDouble);
        return result;
    }

    static Map<String, Object> castArgToDouble(Map<String, Object> operandMap) {
        int operandType = nativeTypeId(operandMap);
        if (operandType < 0 || operandType == RexNodeUtil.RexTypeToIdMap.get("DOUBLE")) {
            return operandMap;
        }
        int doubleType = RexNodeUtil.RexTypeToIdMap.get("DOUBLE");
        Map<String, Object> castMap = new LinkedHashMap<>();
        if ("LITERAL".equals(operandMap.get("exprType")) && Boolean.TRUE.equals(operandMap.get("isNull"))) {
            castMap.put("exprType", "LITERAL");
            castMap.put("dataType", doubleType);
            castMap.put("isNull", true);
            return castMap;
        }
        castMap.put("exprType", "FUNCTION");
        castMap.put("returnType", doubleType);
        if (operandType == RexNodeUtil.RexTypeToIdMap.get("DECIMAL")
                || operandType == RexNodeUtil.RexTypeToIdMap.get("DECIMAL128")) {
            int scale = ((Number) operandMap.get("scale")).intValue();
            castMap.put("function_name", "flink_decimal_to_double");
            castMap.put("arguments", Arrays.asList(operandMap, RexNodeUtil.buildIntLiteral(scale)));
        } else {
            castMap.put("function_name", "CAST");
            castMap.put("arguments", Collections.singletonList(operandMap));
        }
        return castMap;
    }
}
