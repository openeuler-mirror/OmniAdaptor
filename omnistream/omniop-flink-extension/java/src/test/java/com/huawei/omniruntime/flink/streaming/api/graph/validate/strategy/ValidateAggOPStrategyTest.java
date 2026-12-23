package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ValidateAggOPStrategyTest {
    private static final String STRING_TYPE = "VARCHAR(2147483647)";

    private final ValidateAggOPStrategy strategy = new ValidateAggOPStrategy();

    @Test
    void acceptsCountOfNullableAndNotNullInteger() {
        assertTrue(strategy.executeValidateOperator(countDescription("INTEGER")));
        assertTrue(strategy.executeValidateOperator(countDescription("INTEGER NOT NULL")));
    }

    @Test
    void rejectsCountOfUnsupportedType() {
        assertFalse(strategy.executeValidateOperator(countDescription("BOOLEAN")));
    }

    @Test
    void checksOriginalJsonArrayItemType() {
        Map<String, Object> call = aggregateCall("JSON_ARRAYAGG_ABSENT_ON_NULL($1)", 1);
        Map<String, Object> description = aggregateDescription(call, "BIGINT", STRING_TYPE);

        call.put("jsonValueInputType", "BIGINT");
        assertTrue(strategy.executeValidateOperator(description));

        call.put("jsonValueInputType", "TIMESTAMP_WITHOUT_TIME_ZONE");
        assertFalse(strategy.executeValidateOperator(description));
        call.put("jsonValueInputType", "TIMESTAMP_WITH_LOCAL_TIME_ZONE");
        assertFalse(strategy.executeValidateOperator(description));
        call.put("jsonValueInputType", null);
        assertFalse(strategy.executeValidateOperator(description));
    }

    @Test
    void checksOriginalJsonObjectValueAndPhysicalKeyTypes() {
        Map<String, Object> call = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        Map<String, Object> description = aggregateDescription(call, STRING_TYPE, STRING_TYPE);

        call.put("jsonValueInputType", "VARCHAR");
        assertTrue(strategy.executeValidateOperator(description));
        assertFalse(strategy.executeValidateOperator(aggregateDescription(call, "BIGINT", STRING_TYPE)));
        call.put("jsonValueInputType", "INTEGER");
        assertTrue(strategy.executeValidateOperator(description));
        call.put("jsonValueInputType", "BIGINT");
        assertFalse(strategy.executeValidateOperator(description));
    }

    @Test
    void rejectsJsonAggregateValuesWithoutTheJsonStringPhysicalType() {
        Map<String, Object> arrayCall = aggregateCall("JSON_ARRAYAGG_ABSENT_ON_NULL($1)", 1);
        arrayCall.put("jsonValueInputType", "BIGINT");
        assertFalse(strategy.executeValidateOperator(aggregateDescription(arrayCall, "BIGINT", "BIGINT")));

        Map<String, Object> objectCall = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        objectCall.put("jsonValueInputType", "VARCHAR");
        assertFalse(strategy.executeValidateOperator(aggregateDescription(objectCall, STRING_TYPE, "INTEGER")));
        assertFalse(strategy.executeValidateOperator(aggregateDescription(objectCall, STRING_TYPE, "VARCHAR(2000)")));
    }

    @Test
    void rejectsJsonAggregatesWithoutOriginalValueType() {
        Map<String, Object> call = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        Map<String, Object> description = aggregateDescription(call, STRING_TYPE, STRING_TYPE);
        assertFalse(strategy.executeValidateOperator(description));
        call.put("jsonValueInputType", null);
        assertFalse(strategy.executeValidateOperator(description));

        Map<String, Object> arrayCall = aggregateCall("JSON_ARRAYAGG_ABSENT_ON_NULL($1)", 1);
        assertFalse(strategy.executeValidateOperator(aggregateDescription(arrayCall, "BIGINT", STRING_TYPE)));
    }

    @Test
    void honorsLegacyInvalidAggregateMarker() {
        Map<String, Object> call = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        call.put("jsonValueInputType", "VARCHAR");
        call.put("exprType", "INVALID");
        assertFalse(strategy.executeValidateOperator(aggregateDescription(call, STRING_TYPE, STRING_TYPE)));
    }

    @Test
    void rejectsJsonAggregatesInBothPhasesOfSplitGrouping() {
        AbstractValidateOperatorStrategy local = ValidateOperatorStrategyFactory.getStrategy("LocalGroupAggregate");
        AbstractValidateOperatorStrategy global = ValidateOperatorStrategyFactory.getStrategy("GlobalGroupAggregate");
        Map<String, Object> objectCall = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        Map<String, Object> arrayCall = aggregateCall("JSON_ARRAYAGG_ABSENT_ON_NULL_RETRACT($1)", 1);
        Map<String, Object> count = aggregateCall("COUNT($1)", 1);

        assertFalse(local.executeValidateOperator(splitDescription("aggregateCalls", objectCall)));
        assertFalse(global.executeValidateOperator(splitDescription("localAggregateCalls", arrayCall)));
        assertFalse(global.executeValidateOperator(splitDescription("globalAggregateCalls", objectCall)));
        assertTrue(local.executeValidateOperator(splitDescription("aggregateCalls", count)));
        assertTrue(global.executeValidateOperator(splitDescription("globalAggregateCalls", count)));
    }

    @Test
    void keepsIncrementalGroupingWithJsonAggregatesOnFlink() {
        Map<String, Object> call = aggregateCall("JSON_OBJECTAGG_NULL_ON_NULL($0, $1)", 0, 1);
        Map<String, Object> description = new HashMap<>(splitDescription("incrementalAggregateCalls", call));
        description.put("inputTypes", new ArrayList<>(Arrays.asList(STRING_TYPE, STRING_TYPE)));
        assertFalse(ValidateOperatorStrategyFactory.getStrategy("IncrementalGroupAggregate")
                .executeValidateOperator(description));
    }

    private static Map<String, Object> splitDescription(String key, Map<String, Object> call) {
        return Collections.singletonMap("aggInfoList", Collections.singletonMap(key, Collections.singletonList(call)));
    }

    private static Map<String, Object> countDescription(String inputType) {
        Map<String, Object> description = aggregateDescription(aggregateCall("COUNT($1)", 1), "BIGINT", inputType);
        description.put("outputTypes", new ArrayList<>(Arrays.asList("BIGINT", "BIGINT")));
        return description;
    }

    private static Map<String, Object> aggregateCall(String name, Integer... argIndexes) {
        Map<String, Object> call = new HashMap<>();
        call.put("name", name);
        call.put("argIndexes", new ArrayList<>(Arrays.asList(argIndexes)));
        return call;
    }

    private static Map<String, Object> aggregateDescription(Map<String, Object> call, String... inputTypes) {
        Map<String, Object> description = new HashMap<>();
        description.put("aggInfoList", Collections.singletonMap(
                "aggregateCalls", new ArrayList<>(Collections.singletonList(call))));
        description.put("inputTypes", new ArrayList<>(Arrays.asList(inputTypes)));
        description.put("outputTypes", new ArrayList<>(Collections.singletonList(STRING_TYPE)));
        description.put("grouping", new ArrayList<>(Collections.singletonList(0)));
        return description;
    }
}
