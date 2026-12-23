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

import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.junit.Test;

import java.math.BigDecimal;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class StreamExecWatermarkAssignerTest {
    private final RexBuilder builder = new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT));
    private final RexInputRef rowtime = builder.makeInputRef(
            builder.getTypeFactory().createSqlType(SqlTypeName.TIMESTAMP, 3), 1);

    private JsonNode description(RexNode expression) throws Exception {
        RowType row = RowType.of(new TimestampType(3), new TimestampType(3));
        StreamExecWatermarkAssigner node = new StreamExecWatermarkAssigner(
                new Configuration(), expression, 1, InputProperty.DEFAULT, row, "WatermarkAssigner");
        return JacksonMapperFactory.createObjectMapper().readTree(
                node.getExtraDescription("WatermarkAssigner", 0L, row));
    }

    @Test
    public void directRowtimeReferenceHasZeroDelay() throws Exception {
        JsonNode plan = description(rowtime);
        assertEquals(0L, plan.get("intervalSecond").longValue());
        assertEquals(1, plan.get("rowtimeFieldIndex").intValue());
        assertEquals("FIELD_REFERENCE", plan.get("config").get("exprType").textValue());
        assertEquals(1, plan.get("config").get("colVal").intValue());
    }

    @Test
    public void otherTimestampIsNotAnIdentityWatermark() throws Exception {
        assertFalse(description(builder.makeInputRef(rowtime.getType(), 0)).has("intervalSecond"));
    }

    @Test
    public void intervalDelayRemainsInMilliseconds() throws Exception {
        RexNode delay = builder.makeIntervalLiteral(BigDecimal.valueOf(5000),
                new SqlIntervalQualifier(TimeUnit.SECOND, null, SqlParserPos.ZERO));
        RexNode expression = builder.makeCall(SqlStdOperatorTable.MINUS, rowtime, delay);
        assertEquals(5000L, description(expression).get("intervalSecond").longValue());
    }
}
