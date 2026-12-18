/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

package com.huawei.omniruntime.flink.streaming.api.graph.validate.strategy;

import java.util.HashMap;
import java.util.Map;

public class ValidateOperatorStrategyFactory {

    private static final Map<String, AbstractValidateOperatorStrategy> strategyMap = new HashMap<>();

    static {
        strategyMap.put("GroupAggregate", new ValidateAggOPStrategy());
        strategyMap.put("LocalGroupAggregate", new ValidateSplitGroupAggOPStrategy());
        strategyMap.put("GlobalGroupAggregate", new ValidateSplitGroupAggOPStrategy());
        strategyMap.put("OverAggregate", new ValidateOverAggOPStrategy());
        strategyMap.put("WindowAggregate", new ValidateWindowAggOPStrategy());
        strategyMap.put("LocalWindowAggregate", new ValidateWindowAggOPStrategy());
        strategyMap.put("GlobalWindowAggregate", new ValidateWindowAggOPStrategy());
        strategyMap.put("GroupWindowAggregate", new ValidateGroupWindowAggOPStrategy());
        strategyMap.put("IncrementalGroupAggregate", new ValidateAggOPStrategy());
        strategyMap.put("Join", new ValidateJoinOPStrategy());
        strategyMap.put("WindowJoin", new ValidateWindowJoinOPStrategy());
        strategyMap.put("TemporalJoin", new ValidateTemporalJoinOPStrategy());
        strategyMap.put("IntervalJoin", new ValidateIntervalJoinOPStrategy());
        strategyMap.put("LookupJoin", new ValidateLookupJoinOPStrategy());
        strategyMap.put("Calc", new ValidateCalcOPStrategy());
        strategyMap.put("Expand", new ValidateExpandOPStrategy());
        strategyMap.put("Deduplicate", new ValidateDeduplicateOPStrategy());
        strategyMap.put("WindowDeduplicate", new ValidateWindowDeduplicateOPStrategy());
        strategyMap.put("ChangelogNormalize", new ValidateChangelogNormalizeOPStrategy());
        strategyMap.put("WatermarkAssigner", new ValidateWatermarkOPStrategy());
        strategyMap.put("SortLimit", new ValidateRankOPStrategy(true));
        strategyMap.put("Rank", new ValidateRankOPStrategy());
        strategyMap.put("Correlate", new ValidateCorrelateOPStrategy());
        strategyMap.put("Limit", new ValidateLimitOPStrategy());
        strategyMap.put("WindowRank", new ValidateWindowRankOPStrategy());
        strategyMap.put("WindowTableFunction", new ValidateWindowTableFunctionOPStrategy());
        strategyMap.put("DropUpdateBefore", new ValidateDropUpdateBeforeOPStrategy());
        strategyMap.put("SinkMaterializer", new ValidateSinkMaterializerOPStrategy());
        strategyMap.put("TemporalSort", new ValidateTemporalSortOPStrategy());
        strategyMap.put("GroupTableAggregate", new ValidateGroupTableAggOPStrategy());
    }

    public static AbstractValidateOperatorStrategy getStrategy(String operatorName) {
        return strategyMap.getOrDefault(operatorName, new ValidateDefaultOPStrategy());
    }
}
