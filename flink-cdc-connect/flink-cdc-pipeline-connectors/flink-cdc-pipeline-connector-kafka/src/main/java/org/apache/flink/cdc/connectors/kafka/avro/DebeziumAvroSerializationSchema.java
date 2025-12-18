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
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;

import static java.lang.String.format;

/**
 * Serialization schema that converts CDC Events to Debezium-compatible Avro envelope format with
 * Schema Registry integration.
 *
 * <p>The Debezium envelope format includes:
 *
 * <ul>
 *   <li>before: The record state before the change (null for INSERT)
 *   <li>after: The record state after the change (null for DELETE)
 *   <li>source: Source metadata (database, table, timestamp)
 *   <li>op: Operation type (c=create, u=update, d=delete)
 *   <li>ts_ms: Processing timestamp
 * </ul>
 *
 * <p>This format is compatible with Debezium consumers and Kafka Connect sink connectors that
 * expect the Debezium envelope structure.
 */
public class DebeziumAvroSerializationSchema implements SerializationSchema<Event> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DebeziumAvroSerializationSchema.class);

    private static final String OP_CREATE = "c";
    private static final String OP_UPDATE = "u";
    private static final String OP_DELETE = "d";

    /** Map of TableId to Debezium envelope schema information. */
    private final Map<TableId, DebeziumEnvelopeInfo> envelopeInfoMap;

    /** Schema Registry URL. */
    private final String schemaRegistryUrl;

    /** Additional Schema Registry configurations. */
    private final Map<String, String> schemaRegistryConfigs;

    /** Whether to auto-register schemas. */
    private final boolean autoRegisterSchemas;

    /** Subject name strategy. */
    private final AvroSerializationSchema.SubjectNameStrategy subjectNameStrategy;

    /** Topic name for subject naming. */
    private final String topicName;

    /** Timezone for timestamp handling. */
    private final ZoneId zoneId;

    /** Schema Registry client (transient, initialized on open). */
    private transient SchemaRegistryClient schemaRegistryClient;

    public DebeziumAvroSerializationSchema(
            String schemaRegistryUrl,
            Map<String, String> schemaRegistryConfigs,
            boolean autoRegisterSchemas,
            AvroSerializationSchema.SubjectNameStrategy subjectNameStrategy,
            String topicName,
            ZoneId zoneId) {
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.schemaRegistryConfigs = schemaRegistryConfigs;
        this.autoRegisterSchemas = autoRegisterSchemas;
        this.subjectNameStrategy = subjectNameStrategy;
        this.topicName = topicName;
        this.zoneId = zoneId;
        this.envelopeInfoMap = new HashMap<>();
    }

    @Override
    public void open(InitializationContext context) throws Exception {
        this.schemaRegistryClient =
                new CachedSchemaRegistryClient(
                        schemaRegistryUrl,
                        1000,
                        schemaRegistryConfigs);
        LOG.info(
                "Opened DebeziumAvroSerializationSchema with Schema Registry URL: {}",
                schemaRegistryUrl);
    }

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof SchemaChangeEvent) {
            handleSchemaChangeEvent((SchemaChangeEvent) event);
            return null;
        }

        DataChangeEvent dataChangeEvent = (DataChangeEvent) event;
        DebeziumEnvelopeInfo envelopeInfo = envelopeInfoMap.get(dataChangeEvent.tableId());

        if (envelopeInfo == null) {
            throw new RuntimeException(
                    format(
                            "No envelope info found for table '%s'. "
                                    + "CreateTableEvent must be received before DataChangeEvent.",
                            dataChangeEvent.tableId()));
        }

        try {
            return serializeToEnvelope(dataChangeEvent, envelopeInfo);
        } catch (IOException e) {
            throw new RuntimeException(
                    format("Failed to serialize event for table '%s'", dataChangeEvent.tableId()),
                    e);
        }
    }

    /** Handles schema change events. */
    private void handleSchemaChangeEvent(SchemaChangeEvent event) {
        Schema cdcSchema;

        if (event instanceof CreateTableEvent) {
            cdcSchema = ((CreateTableEvent) event).getSchema();
        } else {
            DebeziumEnvelopeInfo existingInfo = envelopeInfoMap.get(event.tableId());
            if (existingInfo == null) {
                LOG.warn(
                        "Received schema change event for unknown table '{}', skipping",
                        event.tableId());
                return;
            }
            cdcSchema =
                    SchemaUtils.applySchemaChangeEvent(existingInfo.getValueSchemaInfo().getCdcSchema(), event);
        }

        // Convert CDC schema to Avro value schema
        org.apache.avro.Schema valueSchema =
                AvroSchemaConverter.convertToAvroSchema(event.tableId(), cdcSchema);

        // Create Debezium envelope schema
        org.apache.avro.Schema envelopeSchema =
                AvroSchemaConverter.createDebeziumEnvelopeSchema(event.tableId(), valueSchema);

        // Register envelope schema with Schema Registry
        int schemaId = registerSchema(event.tableId(), envelopeSchema);

        // Create value schema info (for converting record data)
        TableAvroSchemaInfo valueSchemaInfo =
                new TableAvroSchemaInfo(event.tableId(), cdcSchema, valueSchema, schemaId, zoneId);

        // Create envelope info
        DebeziumEnvelopeInfo envelopeInfo =
                new DebeziumEnvelopeInfo(valueSchemaInfo, envelopeSchema, schemaId);

        envelopeInfoMap.put(event.tableId(), envelopeInfo);

        LOG.info(
                "Registered Debezium Avro envelope schema for table '{}' with schema ID: {}",
                event.tableId(),
                schemaId);
    }

    /** Registers an Avro schema with Schema Registry. */
    private int registerSchema(TableId tableId, org.apache.avro.Schema avroSchema) {
        String subject = getSubjectName(tableId, avroSchema);

        try {
            if (autoRegisterSchemas) {
                return schemaRegistryClient.register(subject, avroSchema);
            } else {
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

    /** Gets the subject name based on naming strategy. */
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

    /** Serializes a data change event to Debezium envelope format. */
    private byte[] serializeToEnvelope(DataChangeEvent event, DebeziumEnvelopeInfo envelopeInfo)
            throws IOException {

        GenericRecord envelope = new GenericData.Record(envelopeInfo.getEnvelopeSchema());
        TableAvroSchemaInfo valueSchemaInfo = envelopeInfo.getValueSchemaInfo();

        // Set before/after based on operation type
        switch (event.op()) {
            case INSERT:
                envelope.put("before", null);
                envelope.put("after", valueSchemaInfo.convertToAvroRecord(event.after()));
                envelope.put("op", OP_CREATE);
                break;

            case UPDATE:
            case REPLACE:
                envelope.put(
                        "before",
                        event.before() != null
                                ? valueSchemaInfo.convertToAvroRecord(event.before())
                                : null);
                envelope.put("after", valueSchemaInfo.convertToAvroRecord(event.after()));
                envelope.put("op", OP_UPDATE);
                break;

            case DELETE:
                envelope.put("before", valueSchemaInfo.convertToAvroRecord(event.before()));
                envelope.put("after", null);
                envelope.put("op", OP_DELETE);
                break;

            default:
                throw new UnsupportedOperationException(
                        format("Unsupported operation type: %s", event.op()));
        }

        // Set source info
        GenericRecord source =
                new GenericData.Record(
                        envelopeInfo.getEnvelopeSchema().getField("source").schema());
        source.put("db", event.tableId().getSchemaName());
        source.put("table", event.tableId().getTableName());
        source.put("ts_ms", System.currentTimeMillis());
        envelope.put("source", source);

        // Set processing timestamp
        envelope.put("ts_ms", System.currentTimeMillis());

        return serializeWithSchemaId(envelope, envelopeInfo);
    }

    /** Serializes a GenericRecord with Schema Registry wire format. */
    private byte[] serializeWithSchemaId(GenericRecord record, DebeziumEnvelopeInfo envelopeInfo)
            throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int schemaId = envelopeInfo.getSchemaId();

        // Magic byte
        out.write(0);

        // Schema ID (big-endian)
        out.write((schemaId >> 24) & 0xFF);
        out.write((schemaId >> 16) & 0xFF);
        out.write((schemaId >> 8) & 0xFF);
        out.write(schemaId & 0xFF);

        // Avro data
        org.apache.avro.io.DatumWriter<GenericRecord> datumWriter =
                new org.apache.avro.generic.GenericDatumWriter<>(envelopeInfo.getEnvelopeSchema());
        org.apache.avro.io.Encoder encoder =
                org.apache.avro.io.EncoderFactory.get().binaryEncoder(out, null);
        datumWriter.write(record, encoder);
        encoder.flush();

        return out.toByteArray();
    }

    /** Holds Debezium envelope schema information for a table. */
    private static class DebeziumEnvelopeInfo {
        private final TableAvroSchemaInfo valueSchemaInfo;
        private final org.apache.avro.Schema envelopeSchema;
        private final int schemaId;

        DebeziumEnvelopeInfo(
                TableAvroSchemaInfo valueSchemaInfo,
                org.apache.avro.Schema envelopeSchema,
                int schemaId) {
            this.valueSchemaInfo = valueSchemaInfo;
            this.envelopeSchema = envelopeSchema;
            this.schemaId = schemaId;
        }

        TableAvroSchemaInfo getValueSchemaInfo() {
            return valueSchemaInfo;
        }

        org.apache.avro.Schema getEnvelopeSchema() {
            return envelopeSchema;
        }

        int getSchemaId() {
            return schemaId;
        }
    }

    /** Builder for DebeziumAvroSerializationSchema. */
    public static class Builder {
        private String schemaRegistryUrl;
        private Map<String, String> schemaRegistryConfigs = new HashMap<>();
        private boolean autoRegisterSchemas = true;
        private AvroSerializationSchema.SubjectNameStrategy subjectNameStrategy =
                AvroSerializationSchema.SubjectNameStrategy.TOPIC_NAME;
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

        public Builder subjectNameStrategy(AvroSerializationSchema.SubjectNameStrategy strategy) {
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

        public DebeziumAvroSerializationSchema build() {
            if (schemaRegistryUrl == null || schemaRegistryUrl.isEmpty()) {
                throw new IllegalArgumentException("Schema Registry URL is required");
            }
            return new DebeziumAvroSerializationSchema(
                    schemaRegistryUrl,
                    schemaRegistryConfigs,
                    autoRegisterSchemas,
                    subjectNameStrategy,
                    topicName,
                    zoneId);
        }
    }
}
