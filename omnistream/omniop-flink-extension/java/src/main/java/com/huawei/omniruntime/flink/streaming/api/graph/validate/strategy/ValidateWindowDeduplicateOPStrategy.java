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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public final class ValidateWindowDeduplicateOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(ValidateWindowDeduplicateOPStrategy.class);
    private static final String TIMESTAMP = "TIMESTAMP_WITHOUT_TIME_ZONE(3)";

    @Override
    public boolean executeValidateOperator(Map<String, Object> info) {
        boolean supported = isSupported(info);
        if (!supported) {
            LOG.warn("WindowDeduplicate requires event-time TIMESTAMP(3), BIGINT keys and supported row fields");
        }
        return supported;
    }

    private boolean isSupported(Map<String, Object> info) {
        if (info == null) {
            return false;
        }
        if (!"WINDOW_DEDUPLICATE".equals(info.get("nativeOperatorKind"))
                || !Boolean.TRUE.equals(info.get("isRowtime"))
                || !(info.get("keepLastRow") instanceof Boolean)) {
            return false;
        }
        if (!Arrays.asList("UTC", "Z").contains(info.get("shiftTimeZone"))
                || !Arrays.asList("TUMBLE", "HOP", "CUMULATE").contains(info.get("windowKind"))) {
            return false;
        }
        if (!(info.get("inputTypes") instanceof List) || !(info.get("outputTypes") instanceof List)
                || !(info.get("grouping") instanceof List)) {
            return false;
        }
        List<?> input = (List<?>) info.get("inputTypes");
        if (input.isEmpty() || !input.equals(info.get("outputTypes"))) {
            return false;
        }
        for (Object field : input) {
            if (!(field instanceof String)) {
                return false;
            }
            String type = stripNotNull((String) field);
            if (!"BIGINT".equals(type) && !"INTEGER".equals(type) && !TIMESTAMP.equals(type)
                    && !"STRING".equals(type) && !"VARCHAR".equals(type)
                    && !type.matches("VARCHAR\\([1-9][0-9]*\\)")) {
                return false;
            }
        }
        int rowtime = fieldIndex(info.get("rowtimeIndex"), input.size());
        int windowEnd = fieldIndex(info.get("windowEndIndex"), input.size());
        if (rowtime < 0 || windowEnd < 0 || !TIMESTAMP.equals(stripNotNull((String) input.get(rowtime)))
                || !TIMESTAMP.equals(stripNotNull((String) input.get(windowEnd)))) {
            return false;
        }
        for (Object key : (List<?>) info.get("grouping")) {
            int index = fieldIndex(key, input.size());
            if (index < 0 || !"BIGINT".equals(stripNotNull((String) input.get(index)))) {
                return false;
            }
        }
        return true;
    }

    private int fieldIndex(Object value, int arity) {
        if (!(value instanceof Integer) && !(value instanceof Long)) {
            return -1;
        }
        long index = ((Number) value).longValue();
        return index >= 0 && index < arity ? (int) index : -1;
    }
}
