/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package org.apache.flink.table.planner.plan.nodes.exec.util;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.junit.Test;
import java.util.Collections;
import java.util.Arrays;
import static org.junit.Assert.assertEquals;

public class RexNodeUtilTemporalReinterpretTest {
    private final FlinkTypeFactory types = new FlinkTypeFactory(
            Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    private final RexBuilder builder = new RexBuilder(types);
    private RexNode reinterpret(RelDataType output, RexNode input) {
        return builder.makeCall(output, new SqlSpecialOperator("Reinterpret", SqlKind.REINTERPRET),
                Collections.singletonList(input));
    }
    @Test public void timestampMaterializationPreservesFieldReference() {
        RelDataType type = types.createSqlType(SqlTypeName.TIMESTAMP, 3);
        RexNode input = new RexInputRef(1, type);
        assertEquals(RexNodeUtil.buildJsonMap(input), RexNodeUtil.buildJsonMap(reinterpret(type, input)));
    }
    @Test public void localTimestampMaterializationPreservesFieldReference() {
        RelDataType type = types.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3);
        RexNode input = new RexInputRef(2, types.createTypeWithNullability(type, false));
        assertEquals(RexNodeUtil.buildJsonMap(input), RexNodeUtil.buildJsonMap(reinterpret(type, input)));
    }
    @Test public void rejectsTimestampToBigintBitReinterpretation() {
        RexNode input = new RexInputRef(1, types.createSqlType(SqlTypeName.TIMESTAMP, 3));
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(
                reinterpret(types.createSqlType(SqlTypeName.BIGINT), input)).get("operator"));
    }
    @Test public void rejectsChangedOrUnsupportedTimestampPrecision() {
        RexNode input = new RexInputRef(1, types.createSqlType(SqlTypeName.TIMESTAMP, 3));
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(
                reinterpret(types.createSqlType(SqlTypeName.TIMESTAMP, 6), input)).get("operator"));
        RelDataType nanos = types.createSqlType(SqlTypeName.TIMESTAMP, 9);
        assertEquals("INVALID", RexNodeUtil.buildJsonMap(
                reinterpret(nanos, new RexInputRef(1, nanos))).get("operator"));
    }
    @Test public void aliasOfMaterializedTimestampPreservesFieldReference() {
        RelDataType type = types.createSqlType(SqlTypeName.TIMESTAMP, 3);
        RexNode input = new RexInputRef(1, type);
        RexNode alias = builder.makeCall(type, new SqlSpecialOperator("AS", SqlKind.AS),
                Arrays.asList(reinterpret(type, input), builder.makeLiteral("event_time")));
        assertEquals(RexNodeUtil.buildJsonMap(input), RexNodeUtil.buildJsonMap(alias));
    }
}
