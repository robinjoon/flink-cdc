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
import org.apache.flink.cdc.connectors.kafka.avro.AvroEncoding;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaCompatibilityMode;
import org.apache.flink.cdc.connectors.kafka.registry.SubjectNameStrategy;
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

    public static final ConfigOption<ValueFormat> VALUE_FORMAT =
            key("value.format")
                    .enumType(ValueFormat.class)
                    .defaultValue(ValueFormat.DEBEZIUM_JSON)
                    .withDescription(
                            "Defines the format identifier for encoding value data, "
                                    + "available options are `debezium-json`, `canal-json`, and `avro`, default option is `debezium-json`.");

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

    // ================================
    // Schema Registry Options
    // ================================

    public static final ConfigOption<String> SCHEMA_REGISTRY_URL =
            key("schema-registry.url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "URL of the Confluent Schema Registry. Required when using Avro serialization format.");

    public static final ConfigOption<String> SCHEMA_REGISTRY_AUTH =
            key("schema-registry.auth")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Authentication credentials for Schema Registry in format 'username:password'. Optional.");

    // ================================
    // Avro Serialization Options
    // ================================

    public static final ConfigOption<SubjectNameStrategy> AVRO_SUBJECT_NAME_STRATEGY =
            key("avro.subject-name-strategy")
                    .enumType(SubjectNameStrategy.class)
                    .defaultValue(SubjectNameStrategy.TOPIC_NAME)
                    .withDescription(
                            Description.builder()
                                    .text(
                                            "Strategy for determining Schema Registry subject names. ")
                                    .text("Available options: 'topic-name' (uses topic name), ")
                                    .text("'record-name' (uses table identifier), ")
                                    .text("'topic-record-name' (combines topic and table). ")
                                    .text("Default is 'topic-name'.")
                                    .build());

    public static final ConfigOption<SchemaCompatibilityMode> AVRO_SCHEMA_COMPATIBILITY_MODE =
            key("avro.schema-compatibility-mode")
                    .enumType(SchemaCompatibilityMode.class)
                    .defaultValue(SchemaCompatibilityMode.STRICT)
                    .withDescription(
                            Description.builder()
                                    .text(
                                            "Schema compatibility mode for validating source schema against registry schema. ")
                                    .text("Available options: ")
                                    .text("'strict' (exact match required), ")
                                    .text("'forward' (source can have fewer fields), ")
                                    .text("'backward' (source can have more fields), ")
                                    .text("'full' (forward + backward), ")
                                    .text("'none' (no validation). ")
                                    .text("Default is 'strict'.")
                                    .build());

    public static final ConfigOption<Boolean> AVRO_AUTO_REGISTER_SCHEMA =
            key("avro.auto-register-schema")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to automatically register schemas to Schema Registry. "
                                    + "Default is false. Not recommended for production environments.");

    public static final ConfigOption<AvroEncoding> AVRO_ENCODING =
            key("avro.encoding")
                    .enumType(AvroEncoding.class)
                    .defaultValue(AvroEncoding.BINARY)
                    .withDescription(
                            Description.builder()
                                    .text("Avro encoding format. ")
                                    .text(
                                            "'binary' (default): Compact binary format with Schema Registry wire format. ")
                                    .text(
                                            "'json': Human-readable JSON format without Schema Registry prefix. ")
                                    .text(
                                            "Use 'json' for debugging or when consumers expect plain JSON.")
                                    .build());

    public static final ConfigOption<String> AVRO_ON_SCHEMA_INCOMPATIBLE =
            key("avro.on-schema-incompatible")
                    .stringType()
                    .defaultValue("fail")
                    .withDescription(
                            "Action to take when source schema is incompatible with registry schema. "
                                    + "Currently only 'fail' is supported, which terminates the pipeline immediately.");
}
