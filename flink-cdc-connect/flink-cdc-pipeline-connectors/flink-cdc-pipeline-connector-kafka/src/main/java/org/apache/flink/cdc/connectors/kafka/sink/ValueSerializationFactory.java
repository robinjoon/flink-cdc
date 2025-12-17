/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.kafka.sink;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.connectors.kafka.avro.AvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.avro.DebeziumAvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.json.ChangeLogJsonFormatFactory;
import org.apache.flink.cdc.connectors.kafka.json.JsonSerializationType;

import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;

/**
 * Factory for creating value serialization schemas based on the configured format type.
 *
 * <p>This factory supports both JSON-based formats (debezium-json, canal-json) and Avro-based
 * formats (avro, debezium-avro) with Schema Registry integration.
 */
public class ValueSerializationFactory {

    private ValueSerializationFactory() {
        // Utility class, no instantiation
    }

    /**
     * Creates a serialization schema based on the configuration.
     *
     * @param config the format configuration
     * @param serializationType the serialization type
     * @param zoneId the timezone for timestamp handling
     * @param schemaRegistryUrl the Schema Registry URL (required for Avro formats)
     * @param schemaRegistryConfigs additional Schema Registry configurations
     * @param topicName the topic name for subject naming
     * @return the serialization schema
     */
    public static SerializationSchema<Event> createSerializationSchema(
            Configuration config,
            ValueSerializationType serializationType,
            ZoneId zoneId,
            String schemaRegistryUrl,
            Map<String, String> schemaRegistryConfigs,
            String topicName) {

        switch (serializationType) {
            case DEBEZIUM_JSON:
                return ChangeLogJsonFormatFactory.createSerializationSchema(
                        config, JsonSerializationType.DEBEZIUM_JSON, zoneId);

            case CANAL_JSON:
                return ChangeLogJsonFormatFactory.createSerializationSchema(
                        config, JsonSerializationType.CANAL_JSON, zoneId);

            case AVRO:
                validateSchemaRegistryConfig(schemaRegistryUrl);
                return createAvroSerializationSchema(
                        config, schemaRegistryUrl, schemaRegistryConfigs, topicName, zoneId);

            case DEBEZIUM_AVRO:
                validateSchemaRegistryConfig(schemaRegistryUrl);
                return createDebeziumAvroSerializationSchema(
                        config, schemaRegistryUrl, schemaRegistryConfigs, topicName, zoneId);

            default:
                throw new IllegalArgumentException(
                        "Unsupported serialization type: " + serializationType);
        }
    }

    /**
     * Creates a serialization schema for backward compatibility with JSON-only configurations.
     *
     * @param config the format configuration
     * @param jsonSerializationType the JSON serialization type
     * @param zoneId the timezone
     * @return the serialization schema
     */
    public static SerializationSchema<Event> createSerializationSchema(
            Configuration config, JsonSerializationType jsonSerializationType, ZoneId zoneId) {
        return ChangeLogJsonFormatFactory.createSerializationSchema(
                config, jsonSerializationType, zoneId);
    }

    /** Creates an AvroSerializationSchema. */
    private static SerializationSchema<Event> createAvroSerializationSchema(
            Configuration config,
            String schemaRegistryUrl,
            Map<String, String> schemaRegistryConfigs,
            String topicName,
            ZoneId zoneId) {

        boolean autoRegister =
                config.getOptional(KafkaDataSinkOptions.SCHEMA_REGISTRY_AUTO_REGISTER).orElse(true);

        String strategyName =
                config.getOptional(KafkaDataSinkOptions.SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY)
                        .orElse("TopicNameStrategy");

        AvroSerializationSchema.SubjectNameStrategy strategy =
                KafkaDataSinkOptions.parseSubjectNameStrategy(strategyName);

        return new AvroSerializationSchema.Builder()
                .schemaRegistryUrl(schemaRegistryUrl)
                .schemaRegistryConfigs(
                        schemaRegistryConfigs != null ? schemaRegistryConfigs : new HashMap<>())
                .autoRegisterSchemas(autoRegister)
                .subjectNameStrategy(strategy)
                .topicName(topicName)
                .zoneId(zoneId)
                .build();
    }

    /** Creates a DebeziumAvroSerializationSchema. */
    private static SerializationSchema<Event> createDebeziumAvroSerializationSchema(
            Configuration config,
            String schemaRegistryUrl,
            Map<String, String> schemaRegistryConfigs,
            String topicName,
            ZoneId zoneId) {

        boolean autoRegister =
                config.getOptional(KafkaDataSinkOptions.SCHEMA_REGISTRY_AUTO_REGISTER).orElse(true);

        String strategyName =
                config.getOptional(KafkaDataSinkOptions.SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY)
                        .orElse("TopicNameStrategy");

        AvroSerializationSchema.SubjectNameStrategy strategy =
                KafkaDataSinkOptions.parseSubjectNameStrategy(strategyName);

        return new DebeziumAvroSerializationSchema.Builder()
                .schemaRegistryUrl(schemaRegistryUrl)
                .schemaRegistryConfigs(
                        schemaRegistryConfigs != null ? schemaRegistryConfigs : new HashMap<>())
                .autoRegisterSchemas(autoRegister)
                .subjectNameStrategy(strategy)
                .topicName(topicName)
                .zoneId(zoneId)
                .build();
    }

    /** Validates that Schema Registry URL is provided for Avro formats. */
    private static void validateSchemaRegistryConfig(String schemaRegistryUrl) {
        if (schemaRegistryUrl == null || schemaRegistryUrl.isEmpty()) {
            throw new IllegalArgumentException(
                    "Schema Registry URL is required for Avro serialization formats. "
                            + "Please configure '"
                            + KafkaDataSinkOptions.SCHEMA_REGISTRY_URL.key()
                            + "'.");
        }
    }

    /**
     * Extracts Schema Registry specific configurations from all options.
     *
     * @param allOptions all configuration options
     * @return Schema Registry specific configurations
     */
    public static Map<String, String> extractSchemaRegistryConfigs(Map<String, String> allOptions) {
        Map<String, String> schemaRegistryConfigs = new HashMap<>();
        String prefix = KafkaDataSinkOptions.SCHEMA_REGISTRY_PREFIX;

        for (Map.Entry<String, String> entry : allOptions.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(prefix) && !isKnownSchemaRegistryOption(key)) {
                // Pass through unknown schema-registry.* options to the client
                String subKey = key.substring(prefix.length());
                schemaRegistryConfigs.put(subKey, entry.getValue());
            }
        }

        return schemaRegistryConfigs;
    }

    /** Checks if the key is a known Schema Registry option handled by KafkaDataSinkOptions. */
    private static boolean isKnownSchemaRegistryOption(String key) {
        return key.equals(KafkaDataSinkOptions.SCHEMA_REGISTRY_URL.key())
                || key.equals(KafkaDataSinkOptions.SCHEMA_REGISTRY_AUTO_REGISTER.key())
                || key.equals(KafkaDataSinkOptions.SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY.key())
                || key.equals(KafkaDataSinkOptions.SCHEMA_REGISTRY_COMPATIBILITY.key());
    }
}
