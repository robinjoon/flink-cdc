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

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.description.Description;
import org.apache.flink.cdc.connectors.kafka.avro.AvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.json.JsonSerializationType;
import org.apache.flink.connector.base.DeliveryGuarantee;

import static org.apache.flink.cdc.common.configuration.ConfigOptions.key;

/** Options for {@link KafkaDataSinkOptions}. */
public class KafkaDataSinkOptions {

    // Prefix for Kafka specific properties.
    public static final String PROPERTIES_PREFIX = "properties.";

    public static final String DELIMITER_TABLE_MAPPINGS = ";";

    public static final String DELIMITER_SELECTOR_TOPIC = ":";

    public static final ConfigOption<DeliveryGuarantee> DELIVERY_GUARANTEE =
            key("sink.delivery-guarantee")
                    .enumType(DeliveryGuarantee.class)
                    .defaultValue(DeliveryGuarantee.AT_LEAST_ONCE)
                    .withDescription("Optional delivery guarantee when committing.");

    public static final ConfigOption<PartitionStrategy> PARTITION_STRATEGY =
            key("partition.strategy")
                    .enumType(PartitionStrategy.class)
                    .defaultValue(PartitionStrategy.ALL_TO_ZERO)
                    .withDescription(
                            "Defines the strategy for sending record to kafka topic, "
                                    + "available options are `all-to-zero` and `hash-by-key`, default option is `all-to-zero`.");

    public static final ConfigOption<KeyFormat> KEY_FORMAT =
            key("key.format")
                    .enumType(KeyFormat.class)
                    .defaultValue(KeyFormat.JSON)
                    .withDescription(
                            "Defines the format identifier for encoding key data, "
                                    + "available options are `csv` and `json`, default option is `json`.");

    public static final ConfigOption<JsonSerializationType> VALUE_FORMAT =
            key("value.format")
                    .enumType(JsonSerializationType.class)
                    .defaultValue(JsonSerializationType.DEBEZIUM_JSON)
                    .withDescription(
                            "Defines the format identifier for encoding value data, "
                                    + "available options are `debezium-json` and `canal-json`, default option is `debezium-json`.");

    public static final ConfigOption<String> TOPIC =
            key("topic")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional. If this parameter is configured, all events will be sent to this topic.");

    public static final ConfigOption<Boolean> SINK_ADD_TABLEID_TO_HEADER_ENABLED =
            key("sink.add-tableId-to-header-enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Optional. If this parameter is configured, a header with key of 'namespace','schemaName','tableName' will be added for each Kafka record.");

    public static final ConfigOption<String> SINK_CUSTOM_HEADER =
            key("sink.custom-header")
                    .stringType()
                    .defaultValue("")
                    .withDescription(
                            "custom headers for each kafka record. Each header are separated by ',', separate key and value by ':'. For example, we can set headers like 'key1:value1,key2:value2'.");

    public static final ConfigOption<String> SINK_TABLE_ID_TO_TOPIC_MAPPING =
            key("sink.tableId-to-topic.mapping")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            Description.builder()
                                    .text(
                                            "Custom table mappings for each table from upstream tableId to downstream Kafka topic. Each mapping is separated by ")
                                    .text(DELIMITER_TABLE_MAPPINGS)
                                    .text(
                                            ", separate upstream tableId selectors and downstream Kafka topic by ")
                                    .text(DELIMITER_SELECTOR_TOPIC)
                                    .text(
                                            ". For example, we can set 'sink.tableId-to-topic.mappingg' like 'mydb.mytable1:topic1;mydb.mytable2:topic2'.")
                                    .build());

    public static final ConfigOption<Boolean> DEBEZIUM_JSON_INCLUDE_SCHEMA_ENABLED =
            key("debezium-json.include-schema.enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Optional. If this parameter is configured, each debezium record will contain debezium schema information. Is only supported when using debezium-json.");

    // ==================== Schema Registry Options ====================

    /** Prefix for Schema Registry specific properties. */
    public static final String SCHEMA_REGISTRY_PREFIX = "schema-registry.";

    public static final ConfigOption<ValueSerializationType> VALUE_FORMAT_EXTENDED =
            key("value.format")
                    .enumType(ValueSerializationType.class)
                    .defaultValue(ValueSerializationType.DEBEZIUM_JSON)
                    .withDescription(
                            "Defines the format identifier for encoding value data. "
                                    + "Available options are `debezium-json`, `canal-json`, `avro`, and `debezium-avro`. "
                                    + "Default option is `debezium-json`. "
                                    + "For Avro formats, Schema Registry must be configured.");

    public static final ConfigOption<String> SCHEMA_REGISTRY_URL =
            key("schema-registry.url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The URL of the Confluent Schema Registry. "
                                    + "Required when using Avro serialization formats (avro, debezium-avro). "
                                    + "Example: http://localhost:8081");

    public static final ConfigOption<Boolean> SCHEMA_REGISTRY_AUTO_REGISTER =
            key("schema-registry.auto-register-schemas")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to automatically register schemas with the Schema Registry. "
                                    + "If false, schemas must be pre-registered. Default is true.");

    public static final ConfigOption<String> SCHEMA_REGISTRY_SUBJECT_NAME_STRATEGY =
            key("schema-registry.subject-name-strategy")
                    .stringType()
                    .defaultValue("TopicNameStrategy")
                    .withDescription(
                            "The subject naming strategy for Schema Registry. "
                                    + "Available options: TopicNameStrategy, RecordNameStrategy, TopicRecordNameStrategy. "
                                    + "Default is TopicNameStrategy.");

    public static final ConfigOption<String> SCHEMA_REGISTRY_COMPATIBILITY =
            key("schema-registry.compatibility")
                    .stringType()
                    .defaultValue("BACKWARD")
                    .withDescription(
                            "The schema compatibility mode for Schema Registry. "
                                    + "Available options: BACKWARD, FORWARD, FULL, NONE. "
                                    + "Default is BACKWARD.");

    public static final ConfigOption<String> AVRO_CODEC =
            key("avro.codec")
                    .stringType()
                    .defaultValue("null")
                    .withDescription(
                            "The compression codec for Avro serialization. "
                                    + "Available options: null, deflate, snappy, bzip2. "
                                    + "Default is null (no compression).");

    /**
     * Converts subject name strategy string to enum.
     *
     * @param strategyName the strategy name
     * @return the SubjectNameStrategy enum value
     */
    public static AvroSerializationSchema.SubjectNameStrategy parseSubjectNameStrategy(
            String strategyName) {
        switch (strategyName.toLowerCase()) {
            case "topicnamestrategy":
            case "topic":
                return AvroSerializationSchema.SubjectNameStrategy.TOPIC_NAME;
            case "recordnamestrategy":
            case "record":
                return AvroSerializationSchema.SubjectNameStrategy.RECORD_NAME;
            case "topicrecordnamestrategy":
            case "topic-record":
                return AvroSerializationSchema.SubjectNameStrategy.TOPIC_RECORD_NAME;
            default:
                return AvroSerializationSchema.SubjectNameStrategy.TOPIC_NAME;
        }
    }
}
