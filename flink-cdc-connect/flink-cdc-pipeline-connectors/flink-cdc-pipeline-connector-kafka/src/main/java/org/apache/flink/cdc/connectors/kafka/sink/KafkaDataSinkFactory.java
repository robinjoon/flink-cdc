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
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.connector.base.DeliveryGuarantee;

import java.time.ZoneId;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.AVRO_CODEC;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.DEBEZIUM_JSON_INCLUDE_SCHEMA_ENABLED;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.KEY_FORMAT;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.PARTITION_STRATEGY;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.PROPERTIES_PREFIX;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_AUTO_REGISTER;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_COMPATIBILITY;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_PREFIX;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_URL;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_ADD_TABLEID_TO_HEADER_ENABLED;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_CUSTOM_HEADER;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_TABLE_ID_TO_TOPIC_MAPPING;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.TOPIC;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.VALUE_FORMAT_EXTENDED;

/**
 * A {@link DataSinkFactory} to create {@link KafkaDataSink}.
 *
 * <p>This factory supports both JSON-based formats (debezium-json, canal-json) and Avro-based
 * formats (avro, debezium-avro) with Schema Registry integration.
 */
public class KafkaDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "kafka";

    @Override
    public DataSink createDataSink(Context context) {
        Configuration factoryConfig = context.getFactoryConfiguration();
        Map<String, String> allOptions = factoryConfig.toMap();

        // Get key and value format
        KeyFormat keyFormat = factoryConfig.get(KEY_FORMAT);
        ValueSerializationType valueSerializationType = factoryConfig.get(VALUE_FORMAT_EXTENDED);

        // Validate configuration
        FactoryHelper helper = FactoryHelper.createFactoryHelper(this, context);
        helper.validateExcept(
                PROPERTIES_PREFIX,
                SCHEMA_REGISTRY_PREFIX,
                keyFormat.toString(),
                valueSerializationType.toString());

        // Get timezone
        ZoneId zoneId = getZoneId(context);

        // Get delivery guarantee
        DeliveryGuarantee deliveryGuarantee =
                factoryConfig.get(KafkaDataSinkOptions.DELIVERY_GUARANTEE);

        // Build Kafka properties
        Properties kafkaProperties = buildKafkaProperties(allOptions);

        // Get topic and other options
        String topic = factoryConfig.get(TOPIC);
        boolean addTableToHeaderEnabled = factoryConfig.get(SINK_ADD_TABLEID_TO_HEADER_ENABLED);
        String customHeaders = factoryConfig.get(SINK_CUSTOM_HEADER);
        PartitionStrategy partitionStrategy = factoryConfig.get(PARTITION_STRATEGY);
        String tableMapping = factoryConfig.get(SINK_TABLE_ID_TO_TOPIC_MAPPING);

        // Create key serialization schema
        SerializationSchema<Event> keySerialization =
                KeySerializationFactory.createSerializationSchema(
                        helper.getFormatConfig(keyFormat.toString()), keyFormat, zoneId);

        // Create value serialization schema
        SerializationSchema<Event> valueSerialization =
                createValueSerialization(
                        helper.getFormatConfig(valueSerializationType.toString()),
                        valueSerializationType,
                        zoneId,
                        factoryConfig,
                        allOptions,
                        topic);

        return new KafkaDataSink(
                deliveryGuarantee,
                kafkaProperties,
                partitionStrategy,
                zoneId,
                keySerialization,
                valueSerialization,
                topic,
                addTableToHeaderEnabled,
                customHeaders,
                tableMapping);
    }

    /**
     * Creates the value serialization schema based on the format type.
     *
     * <p>For Avro formats, this method also configures Schema Registry settings.
     */
    private SerializationSchema<Event> createValueSerialization(
            Configuration formatConfig,
            ValueSerializationType serializationType,
            ZoneId zoneId,
            Configuration factoryConfig,
            Map<String, String> allOptions,
            String topic) {

        if (serializationType.requiresSchemaRegistry()) {
            // Avro formats require Schema Registry
            String schemaRegistryUrl = factoryConfig.get(SCHEMA_REGISTRY_URL);
            Map<String, String> schemaRegistryConfigs =
                    ValueSerializationFactory.extractSchemaRegistryConfigs(allOptions);

            return ValueSerializationFactory.createSerializationSchema(
                    formatConfig,
                    serializationType,
                    zoneId,
                    schemaRegistryUrl,
                    schemaRegistryConfigs,
                    topic);
        } else {
            // JSON formats - use existing factory
            return ValueSerializationFactory.createSerializationSchema(
                    formatConfig,
                    serializationType,
                    zoneId,
                    null, // No Schema Registry URL
                    null, // No Schema Registry configs
                    topic);
        }
    }

    /** Extracts timezone from pipeline configuration. */
    private ZoneId getZoneId(Context context) {
        String configuredTimeZone =
                context.getPipelineConfiguration().get(PipelineOptions.PIPELINE_LOCAL_TIME_ZONE);
        String defaultTimeZone = PipelineOptions.PIPELINE_LOCAL_TIME_ZONE.defaultValue();

        if (!Objects.equals(configuredTimeZone, defaultTimeZone)) {
            return ZoneId.of(configuredTimeZone);
        }
        return ZoneId.systemDefault();
    }

    /** Builds Kafka producer properties from configuration. */
    private Properties buildKafkaProperties(Map<String, String> allOptions) {
        Properties kafkaProperties = new Properties();
        allOptions.keySet().stream()
                .filter(key -> key.startsWith(PROPERTIES_PREFIX))
                .forEach(
                        key -> {
                            String value = allOptions.get(key);
                            String subKey = key.substring(PROPERTIES_PREFIX.length());
                            kafkaProperties.put(subKey, value);
                        });
        return kafkaProperties;
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();

        // Basic options
        options.add(KEY_FORMAT);
        options.add(VALUE_FORMAT_EXTENDED);
        options.add(PARTITION_STRATEGY);
        options.add(TOPIC);
        options.add(SINK_ADD_TABLEID_TO_HEADER_ENABLED);
        options.add(SINK_CUSTOM_HEADER);
        options.add(KafkaDataSinkOptions.DELIVERY_GUARANTEE);
        options.add(SINK_TABLE_ID_TO_TOPIC_MAPPING);
        options.add(DEBEZIUM_JSON_INCLUDE_SCHEMA_ENABLED);

        // Schema Registry options
        options.add(SCHEMA_REGISTRY_URL);
        options.add(SCHEMA_REGISTRY_AUTO_REGISTER);
        options.add(SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY);
        options.add(SCHEMA_REGISTRY_COMPATIBILITY);
        options.add(AVRO_CODEC);

        return options;
    }
}
