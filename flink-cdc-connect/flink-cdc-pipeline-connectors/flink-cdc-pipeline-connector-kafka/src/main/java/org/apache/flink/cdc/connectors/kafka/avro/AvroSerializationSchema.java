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

package org.apache.flink.cdc.connectors.kafka.avro;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.utils.SchemaUtils;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;

import static java.lang.String.format;

/**
 * Serialization schema that converts CDC Events to Avro format with Schema Registry integration.
 *
 * <p>This serializer handles both schema change events (registering new schemas) and data change
 * events (serializing records). The serialized output follows the Confluent Schema Registry wire
 * format: [Magic Byte][Schema ID][Avro Data].
 */
public class AvroSerializationSchema implements SerializationSchema<Event> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AvroSerializationSchema.class);

    /** Map of TableId to Avro schema information. */
    private final Map<TableId, TableAvroSchemaInfo> avroSchemaInfoMap;

    /** Schema Registry URL. */
    private final String schemaRegistryUrl;

    /** Additional Schema Registry configurations. */
    private final Map<String, String> schemaRegistryConfigs;

    /** Whether to auto-register schemas. */
    private final boolean autoRegisterSchemas;

    /** Subject name strategy: topic, record, or topic-record. */
    private final SubjectNameStrategy subjectNameStrategy;

    /** Topic name for subject naming (if using topic-based strategy). */
    private final String topicName;

    /** Timezone for timestamp handling. */
    private final ZoneId zoneId;

    /** Schema Registry client (transient, initialized on open). */
    private transient SchemaRegistryClient schemaRegistryClient;

    public AvroSerializationSchema(
            String schemaRegistryUrl,
            Map<String, String> schemaRegistryConfigs,
            boolean autoRegisterSchemas,
            SubjectNameStrategy subjectNameStrategy,
            String topicName,
            ZoneId zoneId) {
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.schemaRegistryConfigs = schemaRegistryConfigs;
        this.autoRegisterSchemas = autoRegisterSchemas;
        this.subjectNameStrategy = subjectNameStrategy;
        this.topicName = topicName;
        this.zoneId = zoneId;
        this.avroSchemaInfoMap = new HashMap<>();
    }

    @Override
    public void open(InitializationContext context) throws Exception {
        this.schemaRegistryClient =
                new CachedSchemaRegistryClient(
                        schemaRegistryUrl,
                        1000, // identity map capacity
                        schemaRegistryConfigs);
        LOG.info("Opened AvroSerializationSchema with Schema Registry URL: {}", schemaRegistryUrl);
    }

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof SchemaChangeEvent) {
            handleSchemaChangeEvent((SchemaChangeEvent) event);
            return null;
        }

        DataChangeEvent dataChangeEvent = (DataChangeEvent) event;
        TableAvroSchemaInfo schemaInfo = avroSchemaInfoMap.get(dataChangeEvent.tableId());

        if (schemaInfo == null) {
            throw new RuntimeException(
                    format(
                            "No schema info found for table '%s'. "
                                    + "CreateTableEvent must be received before DataChangeEvent.",
                            dataChangeEvent.tableId()));
        }

        try {
            return serializeDataChangeEvent(dataChangeEvent, schemaInfo);
        } catch (IOException e) {
            throw new RuntimeException(
                    format("Failed to serialize event for table '%s'", dataChangeEvent.tableId()),
                    e);
        }
    }

    /**
     * Handles schema change events by creating/updating Avro schemas and registering them with
     * Schema Registry.
     */
    private void handleSchemaChangeEvent(SchemaChangeEvent event) {
        Schema cdcSchema;

        if (event instanceof CreateTableEvent) {
            cdcSchema = ((CreateTableEvent) event).getSchema();
        } else {
            TableAvroSchemaInfo existingInfo = avroSchemaInfoMap.get(event.tableId());
            if (existingInfo == null) {
                LOG.warn(
                        "Received schema change event for unknown table '{}', skipping",
                        event.tableId());
                return;
            }
            cdcSchema = SchemaUtils.applySchemaChangeEvent(existingInfo.getCdcSchema(), event);
        }

        // Convert CDC schema to Avro schema
        org.apache.avro.Schema avroSchema =
                AvroSchemaConverter.convertToAvroSchema(event.tableId(), cdcSchema);

        // Register schema with Schema Registry
        int schemaId = registerSchema(event.tableId(), avroSchema);

        // Create and store the schema info
        TableAvroSchemaInfo schemaInfo =
                new TableAvroSchemaInfo(event.tableId(), cdcSchema, avroSchema, schemaId, zoneId);

        avroSchemaInfoMap.put(event.tableId(), schemaInfo);

        LOG.info(
                "Registered Avro schema for table '{}' with schema ID: {}",
                event.tableId(),
                schemaId);
    }

    /**
     * Registers an Avro schema with Schema Registry.
     *
     * @param tableId the table identifier
     * @param avroSchema the Avro schema to register
     * @return the schema ID from Schema Registry
     */
    private int registerSchema(TableId tableId, org.apache.avro.Schema avroSchema) {
        String subject = getSubjectName(tableId, avroSchema);

        try {
            if (autoRegisterSchemas) {
                return schemaRegistryClient.register(subject, avroSchema);
            } else {
                // Look up existing schema
                return schemaRegistryClient.getId(subject, avroSchema);
            }
        } catch (IOException | RestClientException e) {
            throw new RuntimeException(
                    format(
                            "Failed to register/lookup schema for subject '%s' in Schema Registry",
                            subject),
                    e);
        }
    }

    /**
     * Gets the subject name for Schema Registry based on the naming strategy.
     *
     * @param tableId the table identifier
     * @param avroSchema the Avro schema
     * @return the subject name
     */
    private String getSubjectName(TableId tableId, org.apache.avro.Schema avroSchema) {
        switch (subjectNameStrategy) {
            case TOPIC_NAME:
                String topic =
                        (topicName != null && !topicName.isEmpty())
                                ? topicName
                                : tableId.toString();
                return topic + "-value";

            case RECORD_NAME:
                return avroSchema.getFullName();

            case TOPIC_RECORD_NAME:
                String topicPrefix =
                        (topicName != null && !topicName.isEmpty())
                                ? topicName
                                : tableId.toString();
                return topicPrefix + "-" + avroSchema.getFullName();

            default:
                return tableId.toString() + "-value";
        }
    }

    /**
     * Serializes a data change event to Avro bytes.
     *
     * <p>This method serializes only the 'after' record for INSERT and UPDATE events, and the
     * 'before' record for DELETE events.
     */
    private byte[] serializeDataChangeEvent(
            DataChangeEvent event, TableAvroSchemaInfo schemaInfo) throws IOException {

        GenericRecord record;
        switch (event.op()) {
            case INSERT:
            case UPDATE:
            case REPLACE:
                record = schemaInfo.convertToAvroRecord(event.after());
                break;
            case DELETE:
                record = schemaInfo.convertToAvroRecord(event.before());
                break;
            default:
                throw new UnsupportedOperationException(
                        format("Unsupported operation type: %s", event.op()));
        }

        return schemaInfo.serializeWithSchemaId(record);
    }

    /** Subject naming strategies for Schema Registry. */
    public enum SubjectNameStrategy {
        /** Use topic name as subject (topic-value). */
        TOPIC_NAME,

        /** Use record name as subject (fully qualified Avro record name). */
        RECORD_NAME,

        /** Use topic + record name as subject (topic-recordName). */
        TOPIC_RECORD_NAME
    }

    /** Builder for AvroSerializationSchema. */
    public static class Builder {
        private String schemaRegistryUrl;
        private Map<String, String> schemaRegistryConfigs = new HashMap<>();
        private boolean autoRegisterSchemas = true;
        private SubjectNameStrategy subjectNameStrategy = SubjectNameStrategy.TOPIC_NAME;
        private String topicName;
        private ZoneId zoneId = ZoneId.systemDefault();

        public Builder schemaRegistryUrl(String url) {
            this.schemaRegistryUrl = url;
            return this;
        }

        public Builder schemaRegistryConfigs(Map<String, String> configs) {
            this.schemaRegistryConfigs = configs;
            return this;
        }

        public Builder autoRegisterSchemas(boolean autoRegister) {
            this.autoRegisterSchemas = autoRegister;
            return this;
        }

        public Builder subjectNameStrategy(SubjectNameStrategy strategy) {
            this.subjectNameStrategy = strategy;
            return this;
        }

        public Builder topicName(String topic) {
            this.topicName = topic;
            return this;
        }

        public Builder zoneId(ZoneId zone) {
            this.zoneId = zone;
            return this;
        }

        public AvroSerializationSchema build() {
            if (schemaRegistryUrl == null || schemaRegistryUrl.isEmpty()) {
                throw new IllegalArgumentException("Schema Registry URL is required");
            }
            return new AvroSerializationSchema(
                    schemaRegistryUrl,
                    schemaRegistryConfigs,
                    autoRegisterSchemas,
                    subjectNameStrategy,
                    topicName,
                    zoneId);
        }
    }
}
