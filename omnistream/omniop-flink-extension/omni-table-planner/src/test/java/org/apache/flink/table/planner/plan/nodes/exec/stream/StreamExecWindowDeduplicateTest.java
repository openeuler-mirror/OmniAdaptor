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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.planner.plan.logical.CumulativeWindowSpec;
import org.apache.flink.table.planner.plan.logical.HoppingWindowSpec;
import org.apache.flink.table.planner.plan.logical.TumblingWindowSpec;
import org.apache.flink.table.planner.plan.logical.WindowAttachedWindowingStrategy;
import org.apache.flink.table.planner.plan.logical.WindowSpec;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampKind;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.junit.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.time.ZoneOffset;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StreamExecWindowDeduplicateTest {
    private JsonNode description(WindowSpec window, boolean keepLast, int[] keys) throws Exception {
        TimestampType eventTime = new TimestampType(true, TimestampKind.ROWTIME, 3);
        RowType row = RowType.of(new BigIntType(), eventTime, eventTime, new TimestampType(false, 3));
        StreamExecWindowDeduplicate node = new StreamExecWindowDeduplicate(
                new Configuration(), keys, 2, keepLast,
                new WindowAttachedWindowingStrategy(window, eventTime, 3), InputProperty.DEFAULT,
                row, "WindowDeduplicate");
        Method describe = StreamExecWindowDeduplicate.class.getDeclaredMethod(
                "nativeDescription", String.class, RowType.class, int.class, java.time.ZoneId.class);
        describe.setAccessible(true);
        String json = (String) describe.invoke(node, "original-plan", row, 3, ZoneOffset.UTC);
        return JacksonMapperFactory.createObjectMapper().readTree(json);
    }

    @Test
    public void preservesOrderKeyWhenSeveralTimeAttributesExist() throws Exception {
        JsonNode result = description(new TumblingWindowSpec(Duration.ofSeconds(10), null), true, new int[] {0});
        assertEquals("WINDOW_DEDUPLICATE", result.get("nativeOperatorKind").asText());
        assertEquals("original-plan", result.get("originDescription").asText());
        assertEquals(2, result.get("rowtimeIndex").asInt());
        assertEquals(3, result.get("windowEndIndex").asInt());
        assertEquals(0, result.get("grouping").get(0).asInt());
        assertEquals("Z", result.get("shiftTimeZone").asText());
        assertEquals(result.get("inputTypes"), result.get("outputTypes"));
        assertEquals("TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL", result.get("inputTypes").get(3).asText());
        assertTrue(result.get("keepLastRow").asBoolean());
        assertTrue(result.get("isRowtime").asBoolean());
    }

    @Test
    public void describesAttachedWindowKindsAndEmptyBusinessKey() throws Exception {
        WindowSpec[] windows = {
            new TumblingWindowSpec(Duration.ofSeconds(10), null),
            new HoppingWindowSpec(Duration.ofSeconds(10), Duration.ofSeconds(5), null),
            new CumulativeWindowSpec(Duration.ofSeconds(10), Duration.ofSeconds(5), null)
        };
        String[] kinds = {"TUMBLE", "HOP", "CUMULATE"};
        for (int i = 0; i < windows.length; i++) {
            JsonNode result = description(windows[i], false, new int[0]);
            assertEquals(kinds[i], result.get("windowKind").asText());
            assertEquals(0, result.get("grouping").size());
            assertFalse(result.get("keepLastRow").asBoolean());
        }
    }
}
