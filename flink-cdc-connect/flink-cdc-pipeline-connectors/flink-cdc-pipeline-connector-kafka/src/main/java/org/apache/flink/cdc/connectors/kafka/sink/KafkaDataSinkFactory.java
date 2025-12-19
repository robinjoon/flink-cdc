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
import org.apache.flink.cdc.connectors.kafka.avro.AvroEncoding;
import org.apache.flink.cdc.connectors.kafka.avro.AvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.avro.DebeziumAvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.avro.TopicResolver;
import org.apache.flink.cdc.connectors.kafka.json.ChangeLogJsonFormatFactory;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaCompatibilityMode;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaCompatibilityValidator;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaRegistryClient;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaRegistryConfig;
import org.apache.flink.cdc.connectors.kafka.registry.SubjectNameStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;

import java.time.ZoneId;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.AVRO_AUTO_REGISTER_SCHEMA;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.AVRO_ENCODING;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.AVRO_SCHEMA_COMPATIBILITY_MODE;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.AVRO_SUBJECT_NAME_STRATEGY;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.DEBEZIUM_JSON_INCLUDE_SCHEMA_ENABLED;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.KEY_FORMAT;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.PARTITION_STRATEGY;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.PROPERTIES_PREFIX;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_AUTH;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SCHEMA_REGISTRY_URL;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_ADD_TABLEID_TO_HEADER_ENABLED;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_CUSTOM_HEADER;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.SINK_TABLE_ID_TO_TOPIC_MAPPING;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.TOPIC;
import static org.apache.flink.cdc.connectors.kafka.sink.KafkaDataSinkOptions.VALUE_FORMAT;

/** A dummy {@link DataSinkFactory} to create {@link KafkaDataSink}. */
public class KafkaDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "kafka";

    @Override
    public DataSink createDataSink(Context context) {
        Configuration config = context.getFactoryConfiguration();
        KeyFormat keyFormat = config.get(KEY_FORMAT);
        ValueFormat valueFormat = config.get(VALUE_FORMAT);

        FactoryHelper helper = FactoryHelper.createFactoryHelper(this, context);
        helper.validateExcept(PROPERTIES_PREFIX, keyFormat.toString(), valueFormat.toString());

        DeliveryGuarantee deliveryGuarantee = config.get(KafkaDataSinkOptions.DELIVERY_GUARANTEE);
        ZoneId zoneId = ZoneId.systemDefault();
        if (!Objects.equals(
                context.getPipelineConfiguration().get(PipelineOptions.PIPELINE_LOCAL_TIME_ZONE),
                PipelineOptions.PIPELINE_LOCAL_TIME_ZONE.defaultValue())) {
            zoneId =
                    ZoneId.of(
                            context.getPipelineConfiguration()
                                    .get(PipelineOptions.PIPELINE_LOCAL_TIME_ZONE));
        }

        String topic = config.get(TOPIC);
        String tableMapping = config.get(SINK_TABLE_ID_TO_TOPIC_MAPPING);

        SerializationSchema<Event> keySerialization =
                KeySerializationFactory.createSerializationSchema(
                        helper.getFormatConfig(keyFormat.toString()), keyFormat, zoneId);

        SerializationSchema<Event> valueSerialization;
        if (valueFormat.isAvroFormat()) {
            valueSerialization = createAvroSerializationSchema(config, topic, tableMapping);
        } else if (valueFormat.isDebeziumAvroFormat()) {
            valueSerialization = createDebeziumAvroSerializationSchema(config, topic, tableMapping);
        } else {
            valueSerialization =
                    ChangeLogJsonFormatFactory.createSerializationSchema(
                            helper.getFormatConfig(valueFormat.toString()),
                            valueFormat.toJsonSerializationType(),
                            zoneId);
        }

        final Properties kafkaProperties = new Properties();
        Map<String, String> allOptions = config.toMap();
        allOptions.keySet().stream()
                .filter(key -> key.startsWith(PROPERTIES_PREFIX))
                .forEach(
                        key -> {
                            final String value = allOptions.get(key);
                            final String subKey = key.substring((PROPERTIES_PREFIX).length());
                            kafkaProperties.put(subKey, value);
                        });

        boolean addTableToHeaderEnabled = config.get(SINK_ADD_TABLEID_TO_HEADER_ENABLED);
        String customHeaders = config.get(SINK_CUSTOM_HEADER);
        PartitionStrategy partitionStrategy = config.get(PARTITION_STRATEGY);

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

    private SerializationSchema<Event> createAvroSerializationSchema(
            Configuration config, String topic, String tableMapping) {
        String registryUrl = config.get(SCHEMA_REGISTRY_URL);
        if (registryUrl == null || registryUrl.isEmpty()) {
            throw new IllegalArgumentException(
                    "schema-registry.url is required when using Avro format");
        }

        String auth = config.get(SCHEMA_REGISTRY_AUTH);
        SubjectNameStrategy subjectStrategy = config.get(AVRO_SUBJECT_NAME_STRATEGY);
        SchemaCompatibilityMode compatibilityMode = config.get(AVRO_SCHEMA_COMPATIBILITY_MODE);
        boolean autoRegister = config.get(AVRO_AUTO_REGISTER_SCHEMA);

        SchemaRegistryConfig registryConfig =
                SchemaRegistryConfig.builder()
                        .url(registryUrl)
                        .auth(auth)
                        .subjectNameStrategy(subjectStrategy)
                        .compatibilityMode(compatibilityMode)
                        .autoRegisterSchema(autoRegister)
                        .build();

        SchemaRegistryClient registryClient = new SchemaRegistryClient(registryConfig);
        SchemaCompatibilityValidator validator =
                new SchemaCompatibilityValidator(compatibilityMode);

        TopicResolver topicResolver =
                TopicResolver.create(
                        topic,
                        tableMapping,
                        KafkaDataSinkOptions.DELIMITER_TABLE_MAPPINGS,
                        KafkaDataSinkOptions.DELIMITER_SELECTOR_TOPIC);

        return new AvroSerializationSchema(registryClient, validator, topicResolver);
    }

    private SerializationSchema<Event> createDebeziumAvroSerializationSchema(
            Configuration config, String topic, String tableMapping) {
        String registryUrl = config.get(SCHEMA_REGISTRY_URL);
        if (registryUrl == null || registryUrl.isEmpty()) {
            throw new IllegalArgumentException(
                    "schema-registry.url is required when using Debezium Avro format");
        }

        String auth = config.get(SCHEMA_REGISTRY_AUTH);
        SubjectNameStrategy subjectStrategy = config.get(AVRO_SUBJECT_NAME_STRATEGY);
        SchemaCompatibilityMode compatibilityMode = config.get(AVRO_SCHEMA_COMPATIBILITY_MODE);
        boolean autoRegister = config.get(AVRO_AUTO_REGISTER_SCHEMA);
        AvroEncoding encoding = config.get(AVRO_ENCODING);

        SchemaRegistryConfig registryConfig =
                SchemaRegistryConfig.builder()
                        .url(registryUrl)
                        .auth(auth)
                        .subjectNameStrategy(subjectStrategy)
                        .compatibilityMode(compatibilityMode)
                        .autoRegisterSchema(autoRegister)
                        .build();

        SchemaRegistryClient registryClient = new SchemaRegistryClient(registryConfig);
        SchemaCompatibilityValidator validator =
                new SchemaCompatibilityValidator(compatibilityMode);

        TopicResolver topicResolver =
                TopicResolver.create(
                        topic,
                        tableMapping,
                        KafkaDataSinkOptions.DELIMITER_TABLE_MAPPINGS,
                        KafkaDataSinkOptions.DELIMITER_SELECTOR_TOPIC);

        return new DebeziumAvroSerializationSchema(
                registryClient, validator, topicResolver, encoding);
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
        options.add(KEY_FORMAT);
        options.add(VALUE_FORMAT);
        options.add(PARTITION_STRATEGY);
        options.add(TOPIC);
        options.add(SINK_ADD_TABLEID_TO_HEADER_ENABLED);
        options.add(SINK_CUSTOM_HEADER);
        options.add(KafkaDataSinkOptions.DELIVERY_GUARANTEE);
        options.add(SINK_TABLE_ID_TO_TOPIC_MAPPING);
        options.add(DEBEZIUM_JSON_INCLUDE_SCHEMA_ENABLED);
        // Schema Registry options
        options.add(SCHEMA_REGISTRY_URL);
        options.add(SCHEMA_REGISTRY_AUTH);
        // Avro options
        options.add(AVRO_SUBJECT_NAME_STRATEGY);
        options.add(AVRO_SCHEMA_COMPATIBILITY_MODE);
        options.add(AVRO_AUTO_REGISTER_SCHEMA);
        options.add(AVRO_ENCODING);
        return options;
    }
}
