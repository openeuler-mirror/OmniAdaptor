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
import java.util.regex.Pattern;

public class ValidateSplitGroupAggOPStrategy extends AbstractValidateOperatorStrategy {
    private static final Logger LOG = LoggerFactory.getLogger(ValidateSplitGroupAggOPStrategy.class);
    private static final List<String> AGGREGATE_CALL_KEYS =
            Arrays.asList("aggregateCalls", "localAggregateCalls", "globalAggregateCalls");
    private static final Pattern JSON_AGGREGATE_NAME = Pattern.compile("^\\$?JSON_(ARRAY|OBJECT)AGG(?:_|\\(|$)");

    @Override
    public boolean executeValidateOperator(Map<String, Object> operatorInfoMap) {
        Map<?, ?> aggInfo = (Map<?, ?>) operatorInfoMap.get("aggInfoList");
        if (aggInfo == null) {
            return true;
        }
        for (String key : AGGREGATE_CALL_KEYS) {
            List<?> calls = (List<?>) aggInfo.get(key);
            if (calls == null) {
                continue;
            }
            for (Object call : calls) {
                String name = String.valueOf(((Map<?, ?>) call).get("name"));
                if (JSON_AGGREGATE_NAME.matcher(name).find()) {
                    LOG.info("Native JSON aggregates do not support two-phase aggregation: {}.", name);
                    return false;
                }
            }
        }
        return true;
    }
}
