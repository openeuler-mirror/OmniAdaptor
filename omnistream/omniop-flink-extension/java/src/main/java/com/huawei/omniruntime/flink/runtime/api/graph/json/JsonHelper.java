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

package com.huawei.omniruntime.flink.runtime.api.graph.json;

import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.IncrementalRemoteKeyedStateHandle;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.PropertyAccessor;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonSerializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializerProvider;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.jsontype.BasicPolymorphicTypeValidator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.jsontype.impl.LaissezFaireSubTypeValidator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.module.SimpleModule;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;

/**
 * JsonHelper
 *
 * @version 1.0.0
 * @since 2025/04/24
 */

public class JsonHelper {
    private static final Logger LOG = LoggerFactory.getLogger(JsonHelper.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    // Flink excludes this transient coordinator registry from checkpoint handles.
    // Reflective JSON transport must preserve that boundary as well.
    @JsonIgnoreProperties("sharedStateRegistry")
    private abstract static class IncrementalHandleMixin {}

    static {
        // Configure ObjectMapper (optional, but good practice)
        objectMapper.enable(SerializationFeature.INDENT_OUTPUT); // Pretty printing
        objectMapper.configure(
                DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                false); // Handle unknown properties gracefully
    }

    public static ObjectMapper getObjectMapper() {
        return objectMapper;
    }

    /**
     * toJson
     *
     * @param object object
     * @return String
     */
    public static <T> String toJson(T object) {
        try {
            return objectMapper.writeValueAsString(object);
        } catch (JsonProcessingException e) {
            throw new JsonHelperException("Error serializing object to JSON", e);
        }
    }

    public static <T> String toJsonWithAllFields(T o) {
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            objectMapper.addMixIn(IncrementalRemoteKeyedStateHandle.class, IncrementalHandleMixin.class);
            SimpleModule flinkPathModule = new SimpleModule()
                    .addSerializer(Path.class, new JsonSerializer<Path>() {
                        @Override
                        public void serialize(Path value, JsonGenerator gen,
                                              SerializerProvider serializers) throws IOException {
                            gen.writeString(value.toUri().toString());
                        }

                        @Override
                        public void serializeWithType(Path value, JsonGenerator gen,
                                                      SerializerProvider serializers,
                                                      TypeSerializer typeSer) throws IOException {
                            serialize(value, gen, serializers);
                        }
                    });

            objectMapper.registerModule(flinkPathModule)
                    .activateDefaultTyping(LaissezFaireSubTypeValidator.instance,
                            ObjectMapper.DefaultTyping.NON_FINAL,
                            JsonTypeInfo.As.PROPERTY);
            objectMapper.setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
            objectMapper.disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);
            BasicPolymorphicTypeValidator ptv = BasicPolymorphicTypeValidator.builder()
                    .allowIfSubType(Object.class)
                    .build();
            objectMapper.activateDefaultTyping(
                    ptv,
                    ObjectMapper.DefaultTyping.NON_FINAL,
                    org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonTypeInfo.As.PROPERTY);
            return objectMapper.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            return "Error serializing JobManagerTaskRestore: " + e.getMessage();
        }
    }

    /**
     * fromJson
     *
     * @param json json
     * @param valueType valueType
     * @return T
     */
    public static <T> T fromJson(String json, Class<T> valueType) {
        try {
            return objectMapper.readValue(json, valueType);
        } catch (IOException e) {
            throw new JsonHelperException("Error deserializing JSON to object", e);
        }
    }

    /**
     * fromJson
     *
     * @param json json
     * @param valueTypeRef valueTypeRef
     * @return T
     */
    public static <T> T fromJson(String json, TypeReference<T> valueTypeRef) {
        try {
            return objectMapper.readValue(json, valueTypeRef);
        } catch (IOException e) {
            throw new JsonHelperException("Error deserializing JSON to object", e);
        }
    }

    /**
     * writeToFile
     *
     * @param object object
     * @param file file
     */
    public static <T> void writeToFile(T object, java.io.File file) {
        try {
            objectMapper.writeValue(file, object);
        } catch (IOException e) {
            throw new JsonHelperException("Error writing object to file", e);
        }
    }

    /**
     * readFromFile
     *
     * @param file file
     * @param valueType valueType
     * @return T
     */
    public static <T> T readFromFile(java.io.File file, Class<T> valueType) {
        try {
            return objectMapper.readValue(file, valueType);
        } catch (IOException e) {
            throw new JsonHelperException("Error reading object from file", e);
        }
    }

    public static String updateJsonString(String jsonStr, String jarPath) throws IOException {
        JsonNode rootNode = objectMapper.readTree(jsonStr);

        if (rootNode.has("udf_so")) {
            String originalValue = rootNode.get("udf_so").asText();
            String newValue = jarPath + originalValue;
            ((ObjectNode) rootNode).put("udf_so", newValue);
        }

        ((ObjectNode) rootNode).put("hash_path", jarPath);

        return objectMapper.writeValueAsString(rootNode);
    }

    public static class JsonHelperException extends RuntimeException {
        public JsonHelperException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    // Example usage (in your other classes):
    public static void main(String[] args) throws IOException {
        Address address = new Address("123 Main St", "Anytown");
        Person person = new Person("Alice", 30, address, new String[]{"reading", "hiking", "coding"});

        String json = JsonHelper.toJson(person);
        LOG.info("JSON: {}", json);

        Person deserializedPerson = JsonHelper.fromJson(json, Person.class);
        LOG.info("Deserialized Person: {}", deserializedPerson);

        JsonHelper.writeToFile(person, new java.io.File("person.json"));
        Person personFromFile = JsonHelper.readFromFile(new java.io.File("person.json"), Person.class);
        LOG.info("Person from file: {}", personFromFile);
    }

    /**
     * Address
     *
     * @since 2025-04-27
     */
    public static class Address {
        private String street;
        private String city;

        public Address() {
        } // No-args constructor is essential for deserialization

        public Address(String street, String city) {
            this.street = street;
            this.city = city;
        }

        public String getStreet() {
            return street;
        }

        public void setStreet(String street) {
            this.street = street;
        }

        public String getCity() {
            return city;
        }

        public void setCity(String city) {
            this.city = city;
        }

        @Override
        public String toString() {
            return "Address{"
                    + "street='" + street + '\''
                    + ", city='" + city + '\''
                    + '}';
        }
    }

    /**
     * Person
     *
     * @since 2025-04-27
     */
    public static class Person {
        private String name;
        private int age;
        private Address address;
        private String[] hobbies;

        public Person() {
        } // No-args constructor is essential for deserialization

        public Person(String name, int age, Address address, String[] hobbies) {
            this.name = name;
            this.age = age;
            this.address = address;
            this.hobbies = hobbies;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(int age) {
            this.age = age;
        }

        public Address getAddress() {
            return address;
        }

        public void setAddress(Address address) {
            this.address = address;
        }

        public String[] getHobbies() {
            return hobbies;
        }

        public void setHobbies(String[] hobbies) {
            this.hobbies = hobbies;
        }

        @Override
        public String toString() {
            return "Person{"
                    + "name='" + name + '\''
                    + ", age=" + age
                    + ", address=" + address
                    + ", hobbies=" + Arrays.toString(hobbies)
                    + '}';
        }
    }
}
