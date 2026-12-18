/* Copyright (c) Huawei Technologies Co., Ltd. 2026. */
package com.huawei.omniruntime.flink.runtime.api.state.serializer;

import com.huawei.omniruntime.flink.runtime.api.state.serializer.consts.enums.OmniSerializerType;
import com.huawei.omniruntime.flink.runtime.api.state.serializer.factory.parse.OmniParseFactory;
import com.huawei.omniruntime.flink.runtime.api.state.serializer.model.info.OmniNativeSerializerJsonInfo;
import com.huawei.omniruntime.flink.runtime.api.state.serializer.model.info.OmniSerializerJsonInfo;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class LongStateMetadataTest {
    @Test
    void reconstructsLastTriggerWithPlainLongSerializer() throws Exception {
        OmniNativeSerializerJsonInfo info = new OmniNativeSerializerJsonInfo();
        info.setSerializerType(OmniSerializerType.LONG);
        info.setType(3);
        StateDescriptor<?, ?> descriptor = OmniParseFactory.build(OmniSerializerType.LONG)
                .buildDescriptorBy("lastTriggeringTsState", info);
        descriptor.initializeSerializerUnlessSet(new ExecutionConfig());
        @SuppressWarnings("unchecked")
        TypeSerializer<Long> serializer = (TypeSerializer<Long>) descriptor.getSerializer();
        assertSame(LongSerializer.INSTANCE, serializer);

        long[] values = {Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE};
        DataOutputSerializer output = new DataOutputSerializer(32);
        for (long value : values) {
            serializer.serialize(value, output);
        }
        assertEquals(values.length * Long.BYTES, output.length());
        DataInputDeserializer input = new DataInputDeserializer(output.getCopyOfBuffer());
        for (long value : values) {
            assertEquals(value, serializer.deserialize(input).longValue());
        }

        OmniSerializerJsonInfo metadata = OmniStateSerializerHelper.buildJsonInfo(serializer);
        assertEquals(LongSerializer.class.getName(), metadata.getSerializerName());
        assertNull(metadata.getValueSerializer());
        assertSame(LongSerializer.INSTANCE, serializer.snapshotConfiguration().restoreSerializer());
    }
}
