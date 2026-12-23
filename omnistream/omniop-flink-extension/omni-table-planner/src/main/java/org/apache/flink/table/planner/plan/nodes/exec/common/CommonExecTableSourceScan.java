/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * We modify this part of the code based on Apache Flink to implement native execution of Flink operators.
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 */
/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * OmniAdaptor is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package org.apache.flink.table.planner.plan.nodes.exec.common;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.flink.api.common.eventtime.AscendingTimestampsWatermarks;
import org.apache.flink.api.common.eventtime.BoundedOutOfOrdernessWatermarks;
import org.apache.flink.api.common.eventtime.NoWatermarksGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.io.InputFormat;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.ParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.api.transformations.LegacySourceTransformation;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceFunctionProvider;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.connectors.TransformationScanProvider;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.abilities.source.SourceAbilitySpec;
import org.apache.flink.table.planner.plan.abilities.source.WatermarkPushDownSpec;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.MultipleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.spec.DynamicTableSourceSpec;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.util.DescriptionUtil;
import org.apache.flink.table.planner.plan.nodes.exec.util.UpsertKafkaPlanUtils;
import org.apache.flink.table.planner.plan.nodes.exec.utils.TransformationMetadata;
import org.apache.flink.table.planner.plan.utils.ReflectionUtils;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.runtime.connector.source.ScanRuntimeProviderContext;
import org.apache.flink.table.runtime.generated.GeneratedWatermarkGeneratorSupplier;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Base {@link ExecNode} to read data from an external source defined by a {@link ScanTableSource}.
 *
 * @since 2025/05/17
 */
public abstract class CommonExecTableSourceScan extends ExecNodeBase<RowData>
        implements MultipleTransformationTranslator<RowData> {
    public static final String SOURCE_TRANSFORMATION = "source";

    public static final String FIELD_NAME_SCAN_TABLE_SOURCE = "scanTableSource";

    private static final Logger LOG = LoggerFactory.getLogger(CommonExecTableSourceScan.class);

    @JsonProperty(FIELD_NAME_SCAN_TABLE_SOURCE)
    private final DynamicTableSourceSpec tableSourceSpec;

    protected CommonExecTableSourceScan(
            int id,
            ExecNodeContext context,
            ReadableConfig persistedConfig,
            DynamicTableSourceSpec tableSourceSpec,
            List<InputProperty> inputProperties,
            LogicalType outputType,
            String description) {
        super(id, context, persistedConfig, inputProperties, outputType, description);
        this.tableSourceSpec = tableSourceSpec;
    }

    @Override
    public String getSimplifiedName() {
        return tableSourceSpec.getContextResolvedTable().getIdentifier().getObjectName();
    }

    public DynamicTableSourceSpec getTableSourceSpec() {
        return tableSourceSpec;
    }

    @Override
    protected Transformation<RowData> translateToPlanInternal(
            PlannerBase planner, ExecNodeConfig config) {
        final StreamExecutionEnvironment env = planner.getExecEnv();
        final TransformationMetadata meta = createTransformationMeta(SOURCE_TRANSFORMATION, config);
        final InternalTypeInfo<RowData> outputTypeInfo =
                InternalTypeInfo.of((RowType) getOutputType());
        final ScanTableSource tableSource =
                tableSourceSpec.getScanTableSource(
                        planner.getFlinkContext(), ShortcutUtils.unwrapTypeFactory(planner));
        ScanTableSource.ScanRuntimeProvider provider =
                tableSource.getScanRuntimeProvider(ScanRuntimeProviderContext.INSTANCE);
        if (provider instanceof SourceFunctionProvider) {
            final SourceFunctionProvider sourceFunctionProvider = (SourceFunctionProvider) provider;
            final SourceFunction<RowData> function = sourceFunctionProvider.createSourceFunction();
            final Transformation<RowData> transformation =
                    createSourceFunctionTransformation(
                            env,
                            function,
                            sourceFunctionProvider.isBounded(),
                            meta.getName(),
                            outputTypeInfo);
            return meta.fill(transformation);
        } else if (provider instanceof InputFormatProvider) {
            final InputFormat<RowData, ?> inputFormat =
                    ((InputFormatProvider) provider).createInputFormat();
            final Transformation<RowData> transformation =
                    createInputFormatTransformation(
                            env, inputFormat, outputTypeInfo, meta.getName());
            return meta.fill(transformation);
        } else if (provider instanceof SourceProvider) {
            final Source<RowData, ?, ?> source = ((SourceProvider) provider).createSource();
            // TODO: Push down watermark strategy to source scan
            final Transformation<RowData> transformation =
                    env.fromSource(
                                    source,
                                    WatermarkStrategy.noWatermarks(),
                                    meta.getName(),
                                    outputTypeInfo)
                            .getTransformation();
            return meta.fill(transformation);
        } else if (provider instanceof DataStreamScanProvider) {
            Transformation<RowData> transformation =
                    ((DataStreamScanProvider) provider)
                            .produceDataStream(createProviderContext(config), env)
                            .getTransformation();
            meta.fill(transformation);
            transformation.setOutputType(outputTypeInfo);
            transformation.setDescription(getExtraDescription(transformation, tableSource));
            return transformation;
        } else if (provider instanceof TransformationScanProvider) {
            final Transformation<RowData> transformation =
                    ((TransformationScanProvider) provider)
                            .createTransformation(createProviderContext(config));
            meta.fill(transformation);
            transformation.setOutputType(outputTypeInfo);
            return transformation;
        } else {
            throw new UnsupportedOperationException(
                    provider.getClass().getSimpleName() + " is unsupported now.");
        }
    }

    private ProviderContext createProviderContext(ExecNodeConfig config) {
        return name -> {
            if (this instanceof StreamExecNode && config.shouldSetUid()) {
                return Optional.of(createTransformationUid(name, config));
            }
            return Optional.empty();
        };
    }

    /**
     * Adopted from {@link StreamExecutionEnvironment#addSource(SourceFunction, String,
     * TypeInformation)} but with custom {@link Boundedness}.
     */
    protected Transformation<RowData> createSourceFunctionTransformation(
            StreamExecutionEnvironment env,
            SourceFunction<RowData> function,
            boolean isBounded,
            String operatorName,
            TypeInformation<RowData> outputTypeInfo) {
        env.clean(function);

        final int parallelism;
        if (function instanceof ParallelSourceFunction) {
            parallelism = env.getParallelism();
        } else {
            parallelism = 1;
        }

        final Boundedness boundedness;
        if (isBounded) {
            boundedness = Boundedness.BOUNDED;
        } else {
            boundedness = Boundedness.CONTINUOUS_UNBOUNDED;
        }

        final StreamSource<RowData, ?> sourceOperator = new StreamSource<>(function, !isBounded);
        return new LegacySourceTransformation<>(
                operatorName, sourceOperator, outputTypeInfo, parallelism, boundedness);
    }

    /**
     * Creates a {@link Transformation} based on the given {@link InputFormat}. The implementation
     * is different for streaming mode and batch mode.
     */
    protected abstract Transformation<RowData> createInputFormatTransformation(
            StreamExecutionEnvironment env,
            InputFormat<RowData, ?> inputFormat,
            InternalTypeInfo<RowData> outputTypeInfo,
            String operatorName);

    private String getExtraDescription(
            Transformation<RowData> transformation, ScanTableSource tableSource) {
        if (!(transformation instanceof SourceTransformation)) {
            return transformation.getDescription();
        }
        Source source = ((SourceTransformation) transformation).getSource();
        if (!"KafkaSource".equals(source.getClass().getSimpleName())) {
            return transformation.getDescription();
        }

        ObjectMapper objectMapper = JacksonMapperFactory.createObjectMapper();
        Map<String, Object> jsonMap = new LinkedHashMap<>();

        jsonMap.put("originDescription", transformation.getDescription());

        setSourceInfo((SourceTransformation<?, ?, ?>) transformation, jsonMap, source, tableSource);

        List<String> outputNameList = new ArrayList<>();
        List<String> outputTypeList = new ArrayList<>();
        List<RowType.RowField> fields = ((RowType) getOutputType()).getFields();
        for (int oldIndex = 0; oldIndex < fields.size(); oldIndex++) {
            RowType.RowField field = fields.get(oldIndex);
            LogicalType fieldType = field.getType();
            if (fieldType.getTypeRoot() == LogicalTypeRoot.ROW) {
                // get the subfield of the nested row
                List<RowType.RowField> subFields = ((RowType) field.getType()).getFields();
                // expand row
                for (RowType.RowField rowField : subFields) {
                    outputTypeList.add(DescriptionUtil.getFieldType(rowField.getType()));
                    outputNameList.add(rowField.getName());
                }
            } else {
                outputTypeList.add(DescriptionUtil.getFieldType(fieldType));
                outputNameList.add(field.getName());
            }
        }
        jsonMap.put("outputNames", outputNameList);
        jsonMap.put("outputTypes", outputTypeList);
        String jsonString = "";
        try {
            jsonString = objectMapper.writeValueAsString(jsonMap);
        } catch (JsonProcessingException e) {
            LOG.warn("getExtraDescription error", e);
        }
        return jsonString;
    }

    private void setSourceInfo(SourceTransformation<?, ?, ?> transformation,
        Map<String, Object> jsonMap, Source source, ScanTableSource tableSource) {
        jsonMap.put("format", "kafka");
        Object deserializationSchema = getDeserializationSchema(source, jsonMap);
        String schemaName = deserializationSchema == null ? "" : deserializationSchema.getClass().getSimpleName();
        if ("DebeziumJsonDeserializationSchema".equals(schemaName)
                && !setDebeziumFormatInfo(tableSource, jsonMap)) {
            // failed to extract the debezium-json format options, mark the source unsupported so
            // that the vertex falls back to the Java runtime.
            schemaName = "";
        }
        jsonMap.put("deserializationSchema", schemaName);
        if ("JsonRowDataDeserializationSchema".equals(schemaName)) {
            boolean ignoreParseErrors = ReflectionUtils.retrievePrivateField(deserializationSchema, "ignoreParseErrors");
            boolean failOnMissingField = ReflectionUtils.retrievePrivateField(deserializationSchema, "failOnMissingField");
            jsonMap.put("ignoreParseErrors", ignoreParseErrors);
            jsonMap.put("failOnMissingField", failOnMissingField);
        }
        boolean hasMetadata = true;
        if (deserializationSchema != null) {
            Object kafkaRecordDeserializationSchema = ReflectionUtils
                    .retrievePrivateField(source, "deserializationSchema");
            Object kafkaDeserializationSchema = ReflectionUtils.retrievePrivateField(
                    kafkaRecordDeserializationSchema, "kafkaDeserializationSchema");
            hasMetadata = ReflectionUtils.retrievePrivateField(kafkaDeserializationSchema, "hasMetadata");
        }
        jsonMap.put("hasMetadata", hasMetadata);
        Properties props = ReflectionUtils.retrievePrivateField(source, "props");
        Map<String, String> properties = new HashMap<>();
        properties.put("group.id", "omni-group");
        for (Map.Entry<Object, Object> entry : props.entrySet()) {
            properties.put(entry.getKey().toString(), entry.getValue().toString());
        }

        jsonMap.put("properties", properties);
        WatermarkStrategy<?> watermarkStrategy = transformation.getWatermarkStrategy();
        setWatermarkStrategy(watermarkStrategy, jsonMap);
    }

    /**
     * Extracts the native debezium-json format options from the table source's value decoding
     * format and writes them into the operator description consumed by the C++ runtime.
     *
     * @return true when all options were successfully extracted.
     */
    private boolean setDebeziumFormatInfo(ScanTableSource tableSource, Map<String, Object> jsonMap) {
        Object format = null;
        try {
            format = unwrapDecodingFormat(
                    ReflectionUtils.retrievePrivateField(tableSource, "valueDecodingFormat"));
            if (format == null) {
                LOG.warn("debezium-json valueDecodingFormat is absent on {}",
                        tableSource.getClass().getName());
                return false;
            }
            jsonMap.put("debeziumSchemaInclude",
                    Boolean.TRUE.equals(readFormatOption(format, "schemaInclude")));
            jsonMap.put("debeziumIgnoreParseErrors",
                    Boolean.TRUE.equals(readFormatOption(format, "ignoreParseErrors")));
            Object timestampFormat = readFormatOption(format, "timestampFormat");
            jsonMap.put("debeziumTimestampFormat",
                    timestampFormat == null ? "SQL" : String.valueOf(timestampFormat));
            Object metadataKeys = readFormatOption(format, "metadataKeys");
            jsonMap.put("debeziumMetadata",
                    metadataKeys == null ? Collections.emptyList() : metadataKeys);
            return true;
        } catch (RuntimeException e) {
            LOG.warn("Failed to extract debezium-json format options from {}: {}",
                    format == null ? tableSource.getClass().getName() : format.getClass().getName(),
                    e.toString(), e);
            return false;
        }
    }

    private static Object unwrapDecodingFormat(Object format) {
        if (format instanceof Optional) {
            format = ((Optional<?>) format).orElse(null);
        }
        return format != null && "DecodingFormatWrapper".equals(format.getClass().getSimpleName())
                ? ReflectionUtils.retrievePrivateField(format, "innerDecodingFormat")
                : format;
    }

    private static Object readFormatOption(Object format, String field) {
        try {
            return ReflectionUtils.retrievePrivateField(format, field);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "missing field '" + field + "' on " + format.getClass().getName(), e);
        }
    }

    private void setWatermarkStrategy(WatermarkStrategy<?> watermarkStrategy, Map<String, Object> jsonMap) {
        if (tableSourceSpec.getSourceAbilities() != null) {
            for (SourceAbilitySpec spec : tableSourceSpec.getSourceAbilities()) {
                if (spec instanceof WatermarkPushDownSpec) {
                    Long idleTimeout = ReflectionUtils.retrievePrivateField(spec, "idleTimeoutMillis");
                    jsonMap.put("idleTimeout", idleTimeout);
                    break;
                }
            }
        }
        WatermarkGenerator watermarkGenerator = watermarkStrategy.createWatermarkGenerator(null);
        if (watermarkGenerator instanceof org.apache.flink.api.common.eventtime.WatermarksWithIdleness) {
            watermarkGenerator = ReflectionUtils.retrievePrivateField(watermarkGenerator, "watermarks");
        }
        if (watermarkGenerator instanceof NoWatermarksGenerator) {
            jsonMap.put("watermarkStrategy", "no");
        } else if (watermarkGenerator instanceof AscendingTimestampsWatermarks) {
            jsonMap.put("watermarkStrategy", "ascending");
        } else if (watermarkGenerator instanceof BoundedOutOfOrdernessWatermarks) {
            jsonMap.put("watermarkStrategy", "bounded");
            long outOfOrdernessMillis = ReflectionUtils.retrievePrivateField(
                    watermarkGenerator, "outOfOrdernessMillis");
            jsonMap.put("outOfOrdernessMillis", outOfOrdernessMillis);
        } else if (watermarkGenerator instanceof GeneratedWatermarkGeneratorSupplier.DefaultWatermarkGenerator) {
            WatermarkPushDownSpec watermarkSpec = null;
            for (SourceAbilitySpec spec : tableSourceSpec.getSourceAbilities()) {
                if (spec instanceof WatermarkPushDownSpec) {
                    watermarkSpec = (WatermarkPushDownSpec) spec;
                    break;
                }
            }
            if (watermarkSpec == null) {
                jsonMap.put("watermarkStrategy", "");
                LOG.warn("Unsupported watermark strategy: {}, WatermarkPushDownSpec not found",
                        watermarkGenerator.getClass().getName());
                return;
            }
            RexNode watermarkExpr = ReflectionUtils.retrievePrivateField(watermarkSpec, "watermarkExpr");
            if (!(watermarkExpr instanceof RexCall)) {
                LOG.warn("Unsupported watermark strategy: {}, watermarkExpr is not RexCall: {}",
                        watermarkGenerator.getClass().getName(), watermarkExpr);
                jsonMap.put("watermarkStrategy", "");
                return;
            }
            String opName = ((RexCall) watermarkExpr).getOperator().getName();
            RexCall call = (RexCall) watermarkExpr;
            if ("-".equals(opName) && call.getOperands().size() == 2) {
                RexNode left = call.getOperands().get(0);
                RexNode right = call.getOperands().get(1);
                if (left instanceof RexInputRef
                        && right instanceof RexLiteral
                        && right.getType().getSqlTypeName().getFamily() == SqlTypeFamily.INTERVAL_DAY_TIME
                        && ((RexLiteral) right).getValue() instanceof BigDecimal) {
                    jsonMap.put("rowtimeFieldIndex", ((RexInputRef) left).getIndex());
                    long intervalValue = ((BigDecimal) ((RexLiteral) right).getValue()).longValue();
                    // Generated SQL watermark = rowtime - interval, including
                    // equality. DataStream's bounded generator subtracts one
                    // extra millisecond and must retain its separate contract.
                    jsonMap.put("watermarkStrategy", "bounded");
                    jsonMap.put("outOfOrdernessMillis", intervalValue);
                    jsonMap.put("watermarkInclusive", true);
                } else {
                    LOG.warn("Unsupported watermark strategy: {}, watermarkExpr is not supported: {}",
                            watermarkGenerator.getClass().getName(), watermarkExpr);
                    jsonMap.put("watermarkStrategy", "");
                }
            } else {
                LOG.warn("Unsupported watermark strategy: {}", watermarkGenerator.getClass().getName());
                jsonMap.put("watermarkStrategy", "");
            }
        }
    }

    private Object getDeserializationSchema(Source source, Map<String, Object> jsonMap) {
        if (!source.getClass().getSimpleName().equals("KafkaSource")) {
            return null;
        }
        Object kafkaRecordDeserializationSchema = ReflectionUtils.retrievePrivateField(source, "deserializationSchema");
        if (kafkaRecordDeserializationSchema.getClass().getSimpleName().equals("KafkaValueOnlyDeserializerWrapper")) {
            return null;
        }
        if (kafkaRecordDeserializationSchema.getClass().getSimpleName()
            .equals("KafkaValueOnlyDeserializationSchemaWrapper")) {
            return ReflectionUtils.retrievePrivateField(kafkaRecordDeserializationSchema, "deserializationSchema");
        }
        if (!kafkaRecordDeserializationSchema.getClass().getSimpleName().equals("KafkaDeserializationSchemaWrapper")) {
            return null;
        }

        Object kafkaDeserializationSchema = ReflectionUtils.retrievePrivateField(
            kafkaRecordDeserializationSchema, "kafkaDeserializationSchema");
        if (kafkaDeserializationSchema.getClass().getName().equals(
            "org.apache.flink.streaming.connectors.kafka.internals.KafkaDeserializationSchemaWrapper")) {
            return ReflectionUtils.retrievePrivateField(kafkaDeserializationSchema, "deserializationSchema");
        }

        if (!kafkaDeserializationSchema.getClass().getSimpleName().equals("DynamicKafkaDeserializationSchema")) {
            return null;
        }
        Object keyDeserialization = ReflectionUtils.retrievePrivateField(
            kafkaDeserializationSchema, "keyDeserialization");
        Object valueDeserialization = ReflectionUtils.retrievePrivateField(
                kafkaDeserializationSchema, "valueDeserialization");
        if (UpsertKafkaPlanUtils.isUpsertMode(kafkaDeserializationSchema)) {
            jsonMap.put("upsertMode", true);
            if (!UpsertKafkaPlanUtils.isSupportedJsonDecoder(keyDeserialization)
                    || !UpsertKafkaPlanUtils.isSupportedJsonDecoder(valueDeserialization)) {
                return null;
            }
            UpsertKafkaPlanUtils.populateSourceDescriptor(
                    jsonMap, kafkaDeserializationSchema, keyDeserialization, valueDeserialization);
        } else if (keyDeserialization != null) {
            return null;
        }
        return ReflectionUtils.retrievePrivateField(kafkaDeserializationSchema, "valueDeserialization");
    }
}
