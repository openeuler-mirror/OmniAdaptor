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
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.plan.nodes.exec.util.RexNodeUtil.SpecialExprType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * String-related special-expression handlers extracted from {@link RexNodeUtil}.
 *
 * <p>Each handler builds the OmniOperator JSON for one string function and is wired into
 * {@link RexNodeUtil#specialHandlerMap} by {@link #register()}. Functions whose native signature
 * matches their Flink operands one-to-one reuse the shared {@link RexNodeUtil#handleSimpleFunction}
 * and only need a {@link RexNodeUtil#simpleFunctionNameMap} entry here.
 */
final class StringExprHandlers {
    private static final Logger LOG = LoggerFactory.getLogger(StringExprHandlers.class);

    private StringExprHandlers() {
    }

    /** Register operator names, native function names and handlers for all string expressions. */
    static void register() {
        RexNodeUtil.specialOperatorMap.put("REGEXP_EXTRACT", SpecialExprType.REGEXP_EXTRACT);
        RexNodeUtil.specialOperatorMap.put("SPLIT_INDEX", SpecialExprType.SPLIT_INDEX);
        RexNodeUtil.specialOperatorMap.put("FROM_BASE64", SpecialExprType.FROM_BASE64);
        RexNodeUtil.specialOperatorMap.put("CHAR_LENGTH", SpecialExprType.CHAR_LENGTH);
        RexNodeUtil.specialOperatorMap.put("CHARACTER_LENGTH", SpecialExprType.CHAR_LENGTH);
        RexNodeUtil.specialOperatorMap.put("count_char", SpecialExprType.COUNT_CHAR);
        RexNodeUtil.specialOperatorMap.put("LOWER", SpecialExprType.LOWER);
        RexNodeUtil.specialOperatorMap.put("CONCAT", SpecialExprType.CONCAT);
        RexNodeUtil.specialOperatorMap.put("CONCAT_WS", SpecialExprType.CONCAT_WS);
        RexNodeUtil.specialOperatorMap.put("REPLACE", SpecialExprType.REPLACE);
        RexNodeUtil.specialOperatorMap.put("MD5", SpecialExprType.MD5);
        RexNodeUtil.specialOperatorMap.put("SHA1", SpecialExprType.SHA1);
        RexNodeUtil.specialOperatorMap.put("SHA224", SpecialExprType.SHA224);
        RexNodeUtil.specialOperatorMap.put("SHA256", SpecialExprType.SHA256);
        RexNodeUtil.specialOperatorMap.put("SHA384", SpecialExprType.SHA384);
        RexNodeUtil.specialOperatorMap.put("SHA512", SpecialExprType.SHA512);
        RexNodeUtil.specialOperatorMap.put("SHA2", SpecialExprType.SHA2);
        RexNodeUtil.specialOperatorMap.put("SUBSTRING", SpecialExprType.SUBSTR);
        RexNodeUtil.specialOperatorMap.put("SUBSTR", SpecialExprType.SUBSTR);
        RexNodeUtil.specialOperatorMap.put("INSTR", SpecialExprType.INSTR);
        RexNodeUtil.specialOperatorMap.put("LIKE", SpecialExprType.LIKE);
        RexNodeUtil.specialOperatorMap.put("SIMILAR TO", SpecialExprType.SIMILAR_TO);
        RexNodeUtil.specialOperatorMap.put("RPAD", SpecialExprType.RPAD);
        RexNodeUtil.specialOperatorMap.put("LPAD", SpecialExprType.LPAD);
        RexNodeUtil.specialOperatorMap.put("REPEAT", SpecialExprType.REPEAT);
        RexNodeUtil.specialOperatorMap.put("OVERLAY", SpecialExprType.OVERLAY);
        RexNodeUtil.specialOperatorMap.put("BIN", SpecialExprType.BIN);
        RexNodeUtil.specialOperatorMap.put("HEX", SpecialExprType.HEX);
        RexNodeUtil.specialOperatorMap.put("UUID", SpecialExprType.UUID);
        RexNodeUtil.specialOperatorMap.put("IS_ALPHA", SpecialExprType.IS_ALPHA);
        RexNodeUtil.specialOperatorMap.put("IS_DECIMAL", SpecialExprType.IS_DECIMAL);
        RexNodeUtil.specialOperatorMap.put("PARSE_URL", SpecialExprType.PARSE_URL);
        RexNodeUtil.specialOperatorMap.put("LEFT", SpecialExprType.LEFT);
        RexNodeUtil.specialOperatorMap.put("RIGHT", SpecialExprType.RIGHT);
        RexNodeUtil.specialOperatorMap.put("STR_TO_MAP", SpecialExprType.STR_TO_MAP);
        RexNodeUtil.specialOperatorMap.put("||", SpecialExprType.CONCAT);
        RexNodeUtil.specialOperatorMap.put("UPPER", SpecialExprType.UPPER);
        RexNodeUtil.specialOperatorMap.put("POSITION", SpecialExprType.POSITION);
        RexNodeUtil.specialOperatorMap.put("TRIM", SpecialExprType.TRIM);
        RexNodeUtil.specialOperatorMap.put("LTRIM", SpecialExprType.LTRIM);
        RexNodeUtil.specialOperatorMap.put("RTRIM", SpecialExprType.RTRIM);
        RexNodeUtil.specialOperatorMap.put("INITCAP", SpecialExprType.INITCAP);
        RexNodeUtil.specialOperatorMap.put("TO_BASE64", SpecialExprType.TO_BASE64);
        RexNodeUtil.specialOperatorMap.put("ASCII", SpecialExprType.ASCII);
        RexNodeUtil.specialOperatorMap.put("LOCATE", SpecialExprType.LOCATE);
        RexNodeUtil.specialOperatorMap.put("REVERSE", SpecialExprType.REVERSE);
        RexNodeUtil.specialOperatorMap.put("CHR", SpecialExprType.CHR);

        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.CONCAT, "concat");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.CONCAT_WS, "concat_ws");
        // "flink_" prefixed natives exist where Flink semantics diverge from Spark's:
        //   REPLACE: Flink uses Java String.replace, so an empty search string inserts.
        //   SUBSTR:  Flink returns NULL for a negative length and '' for an out-of-range
        //            negative position.
        //   LPAD/RPAD: Flink returns NULL for a negative length or empty pad string
        //              (Spark lpad/rpad return '').
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.REPLACE, "flink_replace");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.MD5, "flink_md5");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA1, "flink_sha1");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA224, "flink_sha224");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA256, "flink_sha256");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA384, "flink_sha384");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA512, "flink_sha512");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SHA2, "flink_sha2");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.SUBSTR, "flink_substr");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.INSTR, "instr");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.RPAD, "flink_rpad");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LPAD, "flink_lpad");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.REPEAT, "repeat");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.FROM_BASE64, "unbase64");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.IS_ALPHA, "is_alpha");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.IS_DECIMAL, "is_decimal");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.PARSE_URL, "parse_url");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.LEFT, "left");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.RIGHT, "right");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.POSITION, "position");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.INITCAP, "flink_initcap");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.TO_BASE64, "flink_base64");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.ASCII, "flink_ascii");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.REVERSE, "reverse");
        RexNodeUtil.simpleFunctionNameMap.put(SpecialExprType.CHR, "chr");

        RexNodeUtil.specialHandlerMap.put(SpecialExprType.REGEXP_EXTRACT, StringExprHandlers::handleRegexpExtract);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SPLIT_INDEX, StringExprHandlers::handleSplitIndex);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.COUNT_CHAR, StringExprHandlers::handleCountChar);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LOWER, StringExprHandlers::handleCaseConversion);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.CHAR_LENGTH, StringExprHandlers::handleCharLength);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.OVERLAY, StringExprHandlers::handleOverlay);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LIKE, StringExprHandlers::handleLike);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SIMILAR_TO, StringExprHandlers::handleSimilarTo);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.BIN, StringExprHandlers::handleBin);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.HEX, StringExprHandlers::handleHex);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.UUID, StringExprHandlers::handleUuid);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.CONCAT, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.CONCAT_WS, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.REPLACE, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.MD5, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA1, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA224, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA256, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA384, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA512, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SHA2, StringExprHandlers::handleSha2);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.SUBSTR, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.INSTR, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RPAD, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LPAD, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.REPEAT, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.FROM_BASE64, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.IS_ALPHA, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.IS_DECIMAL, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.PARSE_URL, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LEFT, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RIGHT, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.STR_TO_MAP, StringExprHandlers::handleStrToMap);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.UPPER, StringExprHandlers::handleCaseConversion);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.POSITION, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.TRIM, StringExprHandlers::handleTrim);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LTRIM, StringExprHandlers::handleLtrim);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.RTRIM, StringExprHandlers::handleRtrim);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.INITCAP, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.TO_BASE64, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.ASCII, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.LOCATE, StringExprHandlers::handleLocate);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.REVERSE, RexNodeUtil::handleSimpleFunction);
        RexNodeUtil.specialHandlerMap.put(SpecialExprType.CHR, RexNodeUtil::handleSimpleFunction);
    }

    private static Map<String, Object> handleSha2(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        if (operands.get(1) instanceof RexLiteral) {
            RexLiteral length = (RexLiteral) operands.get(1);
            if (!length.isNull() && !isSupportedSha2Length(length.getValueAs(Long.class))) {
                // Flink checks invalid literal lengths during generated operator initialization.
                jsonMap.put("exprType", "INVALID");
                return jsonMap;
            }
        }
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", RexNodeUtil.simpleFunctionNameMap.get(specialType));
        List<Map<String, Object>> arguments = new ArrayList<>(operands.size());
        for (RexNode operand : operands) {
            arguments.add(RexNodeUtil.buildJsonMap(operand));
        }
        jsonMap.put("arguments", arguments);
        return jsonMap;
    }

    private static boolean isSupportedSha2Length(long length) {
        return length == 224 || length == 256 || length == 384 || length == 512;
    }

    static Map<String, Object> handleRegexpExtract(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        if (operands.size() != 2 && operands.size() != 3) {
            jsonMap.put("exprType", "INVALID");
            return jsonMap;
        }
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "regex_extract_null");

        List<Map<String, Object>> regArgs = new ArrayList<>();
        regArgs.add(RexNodeUtil.buildJsonMap(operands.get(0)));
        regArgs.add(RexNodeUtil.buildJsonMap(operands.get(1)));
        if (operands.size() == 3) {
            regArgs.add(RexNodeUtil.buildJsonMap(operands.get(2)));
        } else {
            regArgs.add(RexNodeUtil.buildIntLiteral(0));
        }
        jsonMap.put("arguments", regArgs);
        LOG.info("The expression is {} ", rexCall.toString());
        return jsonMap;
    }

    static Map<String, Object> handleSplitIndex(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        // todo:check VARCHAR(length) mapping to returnTypeID
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "SplitIndex");

        List<Map<String, Object>> stringList = new ArrayList<>();
        stringList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
        stringList.add(RexNodeUtil.buildJsonMap(operands.get(1)));
        stringList.add(RexNodeUtil.buildJsonMap(operands.get(2)));

        LOG.info("List is {}", stringList.toString());
        jsonMap.put("arguments", stringList);
        LOG.info("The expresssion is {} ", rexCall.toString());
        return jsonMap;
    }

    static Map<String, Object> handleCountChar(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "CountChar");

        List<Map<String, Object>> stringList = new ArrayList<>();
        stringList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
        stringList.add(RexNodeUtil.buildJsonMap(operands.get(1)));

        LOG.info("List is {}", stringList.toString());
        jsonMap.put("arguments", stringList);
        LOG.info("The expresssion is {} ", rexCall.toString());
        return jsonMap;
    }

    private static Map<String, Object> handleCaseConversion(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", specialType == SpecialExprType.UPPER ? "flink_upper" : "flink_lower");

        // Java String case conversion has language-specific rules for these three languages.
        String language = Locale.getDefault().getLanguage();
        boolean localeSensitive = "tr".equals(language) || "az".equals(language) || "lt".equals(language);
        String caseLanguage = localeSensitive ? language : "";
        Map<String, Object> locale = new LinkedHashMap<>();
        locale.put("exprType", "LITERAL");
        locale.put("dataType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
        locale.put("width", Math.max(caseLanguage.length(), 1));
        locale.put("isNull", false);
        locale.put("value", caseLanguage);
        List<Map<String, Object>> arguments = new ArrayList<>(2);
        arguments.add(RexNodeUtil.buildJsonMap(operands.get(0)));
        arguments.add(locale);
        jsonMap.put("arguments", arguments);
        return jsonMap;
    }

    static Map<String, Object> handleCharLength(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "char_length");
        List<Map<String, Object>> charLengthArgList = new ArrayList<>();
        charLengthArgList.add(RexNodeUtil.buildJsonMap(operands.get(0)));
        jsonMap.put("arguments", charLengthArgList);
        return jsonMap;
    }

    static Map<String, Object> handleLike(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        if (operands.size() != 2 && operands.size() != 3) {
            jsonMap.put("exprType", "INVALID");
            return jsonMap;
        }
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "LIKE");
        List<Map<String, Object>> likeArgList = new ArrayList<>();
        for (int i = 0; i < operands.size(); i++) {
            Map<String, Object> argMap = RexNodeUtil.buildJsonMap(operands.get(i));
            RexNodeUtil.normalizeCharToVarchar(argMap);
            likeArgList.add(argMap);
        }
        jsonMap.put("arguments", likeArgList);
        return jsonMap;
    }

    static Map<String, Object> handleSimilarTo(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        if (operands.size() != 2 && operands.size() != 3) {
            jsonMap.put("exprType", "INVALID");
            return jsonMap;
        }
        jsonMap.put("exprType", "SIMILAR_TO");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        Map<String, Object> valueMap = RexNodeUtil.buildJsonMap(operands.get(0));
        Map<String, Object> patternMap = RexNodeUtil.buildJsonMap(operands.get(1));
        if (operands.size() == 3) {
            RexNodeUtil.normalizeCharToVarchar(valueMap);
            RexNodeUtil.normalizeCharToVarchar(patternMap);
            Map<String, Object> escapeMap = RexNodeUtil.buildJsonMap(operands.get(2));
            RexNodeUtil.normalizeCharToVarchar(escapeMap);
            jsonMap.put("escape", escapeMap);
        }
        jsonMap.put("value", valueMap);
        jsonMap.put("pattern", patternMap);
        return jsonMap;
    }

    static Map<String, Object> handleOverlay(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        // Flink uses Java string offsets. The three-argument overload supplies
        // the replacement's UTF-16 length when FOR is absent.
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "flink_overlay");
        List<Map<String, Object>> overlayArgs = new ArrayList<>();
        Map<String, Object> overlayInputArg = RexNodeUtil.buildJsonMap(operands.get(0));
        RexNodeUtil.normalizeCharToVarchar(overlayInputArg);
        overlayArgs.add(overlayInputArg);
        Map<String, Object> overlayReplaceArg = RexNodeUtil.buildJsonMap(operands.get(1));
        RexNodeUtil.normalizeCharToVarchar(overlayReplaceArg);
        overlayArgs.add(overlayReplaceArg);
        Map<String, Object> overlayPosArg = RexNodeUtil.buildJsonMap(operands.get(2));
        overlayArgs.add(overlayPosArg);
        if (operands.size() >= 4) {
            overlayArgs.add(RexNodeUtil.buildJsonMap(operands.get(3)));
        }
        jsonMap.put("arguments", overlayArgs);
        LOG.info("The OVERLAY expression is {} ", rexCall.toString());
        return jsonMap;
    }

    static Map<String, Object> handleBin(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        // BIN(integer) -> VARCHAR (binary string). Maps to native "bin" ({INT}/{LONG}).
        // Flink derives the return type as VARCHAR with default precision (Integer.MAX_VALUE), so
        // the return type is set directly to avoid emitting that width.
        jsonMap.put("exprType", "FUNCTION");
        jsonMap.put("returnType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
        jsonMap.put("function_name", "bin");
        List<Map<String, Object>> binArgs = new ArrayList<>();
        Map<String, Object> binInputArg = RexNodeUtil.buildJsonMap(operands.get(0));
        binArgs.add(binInputArg);
        jsonMap.put("arguments", binArgs);
        return jsonMap;
    }

    static Map<String, Object> handleHex(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        // HEX(numeric|string) -> VARCHAR (hex string). Maps to native "hex".
        // Native numeric overload is registered on {OMNI_LONG} only (HexBigintFunction
        // takes int64_t), so an INT-family input that is not BIGINT must be CAST to
        // BIGINT to match the native signature. String inputs ({VARCHAR}/{CHAR}) map
        // directly; normalizeCharToVarchar coerces CHAR literals to OMNI_VARCHAR.
        jsonMap.put("exprType", "FUNCTION");
        jsonMap.put("returnType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
        jsonMap.put("function_name", "hex");
        List<Map<String, Object>> hexArgs = new ArrayList<>();
        Map<String, Object> hexInputArg = RexNodeUtil.buildJsonMap(operands.get(0));
        RexNodeUtil.normalizeCharToVarchar(hexInputArg);
        SqlTypeName hexInputTypeName = operands.get(0).getType().getSqlTypeName();
        if (hexInputTypeName == SqlTypeName.INTEGER
                || hexInputTypeName == SqlTypeName.TINYINT
                || hexInputTypeName == SqlTypeName.SMALLINT) {
            // Wrap the arg in CAST(... AS BIGINT) so native hex({LONG}) resolves.
            Map<String, Object> hexCastArg = new LinkedHashMap<>();
            hexCastArg.put("exprType", "FUNCTION");
            hexCastArg.put("returnType", RexNodeUtil.RexTypeToIdMap.get("BIGINT"));
            hexCastArg.put("function_name", "CAST");
            hexCastArg.put("expr", hexInputArg);
            List<Map<String, Object>> hexCastArgList = new ArrayList<>();
            hexCastArgList.add(hexInputArg);
            hexCastArg.put("arguments", hexCastArgList);
            hexArgs.add(hexCastArg);
        } else {
            hexArgs.add(hexInputArg);
        }
        jsonMap.put("arguments", hexArgs);
        return jsonMap;
    }

    static Map<String, Object> handleStrToMap(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        // Native splitting implements single ASCII characters that have no regex meaning.
        for (RexNode delimiter : operands.subList(1, operands.size())) {
            if (!(delimiter instanceof RexLiteral)) {
                return RexNodeUtil.invalidExpression();
            }
            String text = ((RexLiteral) delimiter).getValueAs(String.class);
            if (text == null || text.length() != 1 || text.charAt(0) > 127
                    || ".^$*+?()[]{}|\\".indexOf(text.charAt(0)) >= 0) {
                return RexNodeUtil.invalidExpression();
            }
        }
        jsonMap.put("exprType", "FUNCTION");
        // setDataType's else-branch would resolve MAP to id 25, but set it
        // explicitly (like TO_DATE/TO_TIMESTAMP) for clarity and safety.
        jsonMap.put("returnType", RexNodeUtil.RexTypeToIdMap.get("MAP"));
        jsonMap.put("function_name", "flink_str_to_map");
        List<Map<String, Object>> strToMapArgs = new ArrayList<>();
        Map<String, Object> strToMapInputArg = RexNodeUtil.buildJsonMap(operands.get(0));
        RexNodeUtil.normalizeCharToVarchar(strToMapInputArg);
        strToMapArgs.add(strToMapInputArg);
        // entry delimiter (string2), default ','
        Map<String, Object> strToMapEntryDelimArg;
        if (operands.size() >= 2) {
            strToMapEntryDelimArg = RexNodeUtil.buildJsonMap(operands.get(1));
            RexNodeUtil.normalizeCharToVarchar(strToMapEntryDelimArg);
        } else {
            strToMapEntryDelimArg = new LinkedHashMap<>();
            strToMapEntryDelimArg.put("exprType", "LITERAL");
            strToMapEntryDelimArg.put("dataType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
            strToMapEntryDelimArg.put("isNull", false);
            strToMapEntryDelimArg.put("value", ",");
            strToMapEntryDelimArg.put("width", 1);
        }
        strToMapArgs.add(strToMapEntryDelimArg);
        // kv delimiter (string3), default '='
        Map<String, Object> strToMapKvDelimArg;
        if (operands.size() >= 3) {
            strToMapKvDelimArg = RexNodeUtil.buildJsonMap(operands.get(2));
            RexNodeUtil.normalizeCharToVarchar(strToMapKvDelimArg);
        } else {
            strToMapKvDelimArg = new LinkedHashMap<>();
            strToMapKvDelimArg.put("exprType", "LITERAL");
            strToMapKvDelimArg.put("dataType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
            strToMapKvDelimArg.put("isNull", false);
            strToMapKvDelimArg.put("value", "=");
            strToMapKvDelimArg.put("width", 1);
        }
        strToMapArgs.add(strToMapKvDelimArg);
        jsonMap.put("arguments", strToMapArgs);
        LOG.info("The STR_TO_MAP expression is {} ", rexCall.toString());
        return jsonMap;
    }

    static Map<String, Object> handleUuid(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        // UUID() -> VARCHAR (RFC4122 v4). 0-arg non-deterministic; maps to native "uuid" (0-arg overload).
        // Flink types UUID() as CHAR(36), so setDataType would emit OMNI_CHAR and miss the native
        // {}->OMNI_VARCHAR signature; the return type is pinned to VARCHAR instead.
        jsonMap.put("exprType", "FUNCTION");
        jsonMap.put("returnType", RexNodeUtil.RexTypeToIdMap.get("VARCHAR"));
        jsonMap.put("function_name", "uuid");
        jsonMap.put("arguments", new ArrayList<>());
        return jsonMap;
    }

    static Map<String, Object> handleTrim(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        List<Map<String, Object>> trimArgList = new ArrayList<>();
        String flag = RexNodeUtil.getSymbolLiteralName(operands.get(0));
        switch (flag) {
            case "BOTH":
                jsonMap.put("function_name", "Trim");
                break;
            case "LEADING":
                jsonMap.put("function_name", "LTrim");
                break;
            case "TRAILING":
                jsonMap.put("function_name", "RTrim");
                break;
            default:
                break;
        }
        for (int i = 1; i < operands.size(); i++) {
            Map<String, Object> argMap = RexNodeUtil.buildJsonMap(operands.get(i));
            if (argMap.containsKey("dataType") && argMap.get("dataType").equals(16)) {
                argMap.put("dataType", 15);
            }
            trimArgList.add(argMap);
        }
        jsonMap.put("arguments", trimArgList);
        return jsonMap;
    }

    static Map<String, Object> handleLtrim(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "LTrim");
        List<Map<String, Object>> ltrimArgList = new ArrayList<>();
        if (operands.size() == 1) {
            Map<String, Object> arg = RexNodeUtil.buildJsonMap(operands.get(0));
            RexNodeUtil.normalizeCharToVarchar(arg);
            ltrimArgList.add(arg);
        } else {
            Map<String, Object> argMap1 = RexNodeUtil.buildJsonMap(operands.get(1));
            if (argMap1.containsKey("dataType") && argMap1.get("dataType").equals(16)) {
                argMap1.put("dataType", 15);
            }
            ltrimArgList.add(argMap1);
            Map<String, Object> argMap0 = RexNodeUtil.buildJsonMap(operands.get(0));
            if (argMap0.containsKey("dataType") && argMap0.get("dataType").equals(16)) {
                argMap0.put("dataType", 15);
            }
            ltrimArgList.add(argMap0);
        }
        jsonMap.put("arguments", ltrimArgList);
        return jsonMap;
    }

    static Map<String, Object> handleRtrim(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        jsonMap.put("function_name", "RTrim");
        List<Map<String, Object>> rtrimArgList = new ArrayList<>();
        if (operands.size() == 1) {
            Map<String, Object> arg = RexNodeUtil.buildJsonMap(operands.get(0));
            RexNodeUtil.normalizeCharToVarchar(arg);
            rtrimArgList.add(arg);
        } else {
            Map<String, Object> argMap1 = RexNodeUtil.buildJsonMap(operands.get(1));
            if (argMap1.containsKey("dataType") && argMap1.get("dataType").equals(16)) {
                argMap1.put("dataType", 15);
            }
            rtrimArgList.add(argMap1);
            Map<String, Object> argMap0 = RexNodeUtil.buildJsonMap(operands.get(0));
            if (argMap0.containsKey("dataType") && argMap0.get("dataType").equals(16)) {
                argMap0.put("dataType", 15);
            }
            rtrimArgList.add(argMap0);
        }
        jsonMap.put("arguments", rtrimArgList);
        return jsonMap;
    }

    static Map<String, Object> handleLocate(RexCall rexCall, List<RexNode> operands,
            Map<String, Object> jsonMap, SpecialExprType specialType) {
        jsonMap.put("exprType", "FUNCTION");
        RexNodeUtil.setDataType(rexCall, jsonMap, "returnType");
        RexNodeUtil.normalizeCharToVarchar(jsonMap);
        List<Map<String, Object>> locateArgList = new ArrayList<>();
        if (operands.size() == 2) {
            jsonMap.put("function_name", "position");
            Map<String, Object> subArg = RexNodeUtil.buildJsonMap(operands.get(0));
            RexNodeUtil.normalizeCharToVarchar(subArg);
            locateArgList.add(subArg);
            Map<String, Object> strArg = RexNodeUtil.buildJsonMap(operands.get(1));
            RexNodeUtil.normalizeCharToVarchar(strArg);
            locateArgList.add(strArg);
        } else {
            jsonMap.put("function_name", "flink_locate");
            Map<String, Object> subArg = RexNodeUtil.buildJsonMap(operands.get(0));
            RexNodeUtil.normalizeCharToVarchar(subArg);
            locateArgList.add(subArg);
            Map<String, Object> strArg = RexNodeUtil.buildJsonMap(operands.get(1));
            RexNodeUtil.normalizeCharToVarchar(strArg);
            locateArgList.add(strArg);
            Map<String, Object> posArg = RexNodeUtil.buildJsonMap(operands.get(2));
            RexNodeUtil.normalizeCharToVarchar(posArg);
            locateArgList.add(posArg);
        }
        jsonMap.put("arguments", locateArgList);
        return jsonMap;
    }
}
