package com.huawei.omniruntime.flink.runtime.api.state.serializer.factory.parse;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.runtime.state.ttl.TtlStateFactory;
import org.apache.flink.runtime.state.ttl.TtlValue;

/** Retains Flink's real TTL serializer in checkpoint metadata, including nested MAP values. */
final class OmniTtlTypeInfo<T> extends TypeInformation<TtlValue<T>> {
    private final TypeInformation<T> nested;
    OmniTtlTypeInfo(TypeInformation<T> nested) { this.nested = nested; }
    @Override public boolean isBasicType() { return false; }
    @Override public boolean isTupleType() { return false; }
    @Override public int getArity() { return 1; }
    @Override public int getTotalFields() { return 1; }
    @SuppressWarnings("unchecked")
    @Override public Class<TtlValue<T>> getTypeClass() { return (Class) TtlValue.class; }
    @Override public boolean isKeyType() { return false; }
    @Override public TypeSerializer<TtlValue<T>> createSerializer(ExecutionConfig config) {
        return new TtlStateFactory.TtlSerializer<>(LongSerializer.INSTANCE, nested.createSerializer(config));
    }
    @Override public String toString() { return "TtlValue<" + nested + ">"; }
    @Override public boolean canEqual(Object other) { return other instanceof OmniTtlTypeInfo; }
    @Override public boolean equals(Object other) {
        return other instanceof OmniTtlTypeInfo && nested.equals(((OmniTtlTypeInfo<?>) other).nested);
    }
    @Override public int hashCode() { return nested.hashCode() * 31 + 19; }
}
