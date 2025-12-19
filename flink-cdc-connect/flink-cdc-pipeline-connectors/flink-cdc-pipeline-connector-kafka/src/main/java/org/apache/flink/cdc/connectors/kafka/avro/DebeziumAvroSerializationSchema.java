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
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.cdc.connectors.kafka.registry.IncompatibilityType;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaCompatibilityValidator;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaIncompatibleException;
import org.apache.flink.cdc.connectors.kafka.registry.SchemaRegistryClient;

import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Serialization schema that serializes CDC events to Debezium-style Avro format with Schema
 * Registry integration.
 *
 * <p>This schema produces messages with the following envelope structure:
 *
 * <pre>
 * {
 *   "before": { record fields... } | null,
 *   "after": { record fields... } | null,
 *   "op": "c" | "u" | "d",
 *   "source": { "db": "...", "table": "..." }
 * }
 * </pre>
 *
 * <p>This format is compatible with Debezium CDC consumers and provides full change data capture
 * information including before state for updates and deletes.
 */
public class DebeziumAvroSerializationSchema implements SerializationSchema<Event> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG =
            LoggerFactory.getLogger(DebeziumAvroSerializationSchema.class);
    private static final byte MAGIC_BYTE = 0x0;

    private final SchemaRegistryClient registryClient;
    private final SchemaCompatibilityValidator validator;
    private final Function<TableId, String> topicResolver;
    private final AvroEncoding encoding;

    private final Map<TableId, CachedEnvelopeSchema> schemaCache = new HashMap<>();

    private transient ByteArrayOutputStream outputStream;
    private transient Encoder encoder;

    public DebeziumAvroSerializationSchema(
            SchemaRegistryClient registryClient,
            SchemaCompatibilityValidator validator,
            Function<TableId, String> topicResolver,
            AvroEncoding encoding) {
        this.registryClient = registryClient;
        this.validator = validator;
        this.topicResolver = topicResolver;
        this.encoding = encoding;
    }

    /** Constructor with default BINARY encoding for backward compatibility. */
    public DebeziumAvroSerializationSchema(
            SchemaRegistryClient registryClient,
            SchemaCompatibilityValidator validator,
            Function<TableId, String> topicResolver) {
        this(registryClient, validator, topicResolver, AvroEncoding.BINARY);
    }

    @Override
    public void open(InitializationContext context) throws Exception {
        registryClient.open();
        if (!registryClient.isConnected()) {
            throw new SchemaIncompatibleException(
                    TableId.parse("__init__"),
                    "__init__",
                    IncompatibilityType.REGISTRY_CONNECTION_FAILED,
                    "Cannot connect to Schema Registry: " + registryClient.getUrl());
        }
        outputStream = new ByteArrayOutputStream();
        LOG.info(
                "DebeziumAvroSerializationSchema opened with registry: {}",
                registryClient.getUrl());
    }

    @Override
    public byte[] serialize(Event event) {
        if (event instanceof CreateTableEvent) {
            handleCreateTable((CreateTableEvent) event);
            return null;
        } else if (event instanceof SchemaChangeEvent) {
            handleSchemaChange((SchemaChangeEvent) event);
            return null;
        } else if (event instanceof DataChangeEvent) {
            return serializeDataChange((DataChangeEvent) event);
        }
        return null;
    }

    private void handleCreateTable(CreateTableEvent event) {
        TableId tableId = event.tableId();
        Schema cdcSchema = event.getSchema();
        String topic = topicResolver.apply(tableId);
        String subject = registryClient.getValueSubject(topic, tableId);

        LOG.info(
                "Handling CreateTableEvent for table: {}, subject: {} (Debezium Avro)",
                tableId,
                subject);

        // Create envelope schema from CDC schema
        org.apache.avro.Schema envelopeSchema =
                DebeziumAvroEnvelopeSchema.createEnvelopeSchema(cdcSchema, tableId);

        Optional<SchemaMetadata> metadataOpt = registryClient.getLatestSchemaMetadata(subject);
        if (!metadataOpt.isPresent()) {
            if (registryClient.isAutoRegisterEnabled()) {
                int schemaId = registryClient.registerSchema(subject, envelopeSchema);
                LOG.info(
                        "Auto-registered Debezium envelope schema for subject '{}' with ID: {}",
                        subject,
                        schemaId);
                cacheSchema(tableId, cdcSchema, envelopeSchema, schemaId);
            } else {
                throw new SchemaIncompatibleException(
                        tableId,
                        subject,
                        IncompatibilityType.SCHEMA_NOT_FOUND,
                        "Schema not found in registry for subject: "
                                + subject
                                + ". Set avro.auto-register-schema=true to auto-register.");
            }
        } else {
            SchemaMetadata metadata = metadataOpt.get();
            org.apache.avro.Schema registrySchema =
                    new org.apache.avro.Schema.Parser().parse(metadata.getSchema());

            // Validate envelope schema compatibility
            List<String> errors = validator.validate(envelopeSchema, registrySchema, tableId);
            if (!errors.isEmpty()) {
                SchemaIncompatibleException ex =
                        new SchemaIncompatibleException(
                                tableId, subject, envelopeSchema, registrySchema, errors);
                LOG.error(ex.getDetailedReport(registryClient.getUrl()));
                throw ex;
            }

            // Use registry schema for serialization
            cacheSchema(tableId, cdcSchema, registrySchema, metadata.getId());
            LOG.info(
                    "Schema validated for table '{}', using registry schema ID: {}",
                    tableId,
                    metadata.getId());
        }
    }

    private void handleSchemaChange(SchemaChangeEvent event) {
        TableId tableId = event.tableId();
        CachedEnvelopeSchema cached = schemaCache.get(tableId);

        if (cached == null) {
            LOG.warn("Received SchemaChangeEvent for unknown table: {}", tableId);
            return;
        }

        Schema updatedCdcSchema = SchemaUtils.applySchemaChangeEvent(cached.cdcSchema, event);
        String topic = topicResolver.apply(tableId);
        String subject = registryClient.getValueSubject(topic, tableId);

        org.apache.avro.Schema envelopeSchema =
                DebeziumAvroEnvelopeSchema.createEnvelopeSchema(updatedCdcSchema, tableId);

        Optional<SchemaMetadata> metadataOpt = registryClient.getLatestSchemaMetadata(subject);
        if (!metadataOpt.isPresent()) {
            throw new SchemaIncompatibleException(
                    tableId,
                    subject,
                    IncompatibilityType.SCHEMA_NOT_FOUND,
                    "Schema not found after schema change");
        }

        SchemaMetadata metadata = metadataOpt.get();
        org.apache.avro.Schema registrySchema =
                new org.apache.avro.Schema.Parser().parse(metadata.getSchema());

        List<String> errors = validator.validate(envelopeSchema, registrySchema, tableId);
        if (!errors.isEmpty()) {
            SchemaIncompatibleException ex =
                    new SchemaIncompatibleException(
                            tableId, subject, envelopeSchema, registrySchema, errors);
            LOG.error(ex.getDetailedReport(registryClient.getUrl()));
            throw ex;
        }

        cacheSchema(tableId, updatedCdcSchema, registrySchema, metadata.getId());
        LOG.info(
                "Schema change validated for table '{}', schema ID: {}", tableId, metadata.getId());
    }

    private byte[] serializeDataChange(DataChangeEvent event) {
        TableId tableId = event.tableId();
        CachedEnvelopeSchema cached = schemaCache.get(tableId);

        if (cached == null) {
            throw new IllegalStateException(
                    "No schema cached for table: "
                            + tableId
                            + ". CreateTableEvent must be received first.");
        }

        try {
            GenericRecord envelope = createEnvelopeRecord(event, cached);
            return encodeRecord(envelope, cached.schemaId, cached.envelopeSchema);
        } catch (Exception e) {
            throw new SchemaIncompatibleException(
                    tableId,
                    registryClient.getValueSubject(topicResolver.apply(tableId), tableId),
                    IncompatibilityType.DATA_TYPE_MISMATCH,
                    "Failed to serialize data: " + e.getMessage(),
                    e);
        }
    }

    private GenericRecord createEnvelopeRecord(DataChangeEvent event, CachedEnvelopeSchema cached) {
        GenericRecord envelope = new GenericData.Record(cached.envelopeSchema);

        OperationType op = event.op();
        RecordData beforeData = event.before();
        RecordData afterData = event.after();

        // Set before field
        if (beforeData != null) {
            envelope.put(
                    DebeziumAvroEnvelopeSchema.FIELD_BEFORE, cached.converter.convert(beforeData));
        } else {
            envelope.put(DebeziumAvroEnvelopeSchema.FIELD_BEFORE, null);
        }

        // Set after field
        if (afterData != null) {
            envelope.put(
                    DebeziumAvroEnvelopeSchema.FIELD_AFTER, cached.converter.convert(afterData));
        } else {
            envelope.put(DebeziumAvroEnvelopeSchema.FIELD_AFTER, null);
        }

        // Set op field
        envelope.put(DebeziumAvroEnvelopeSchema.FIELD_OP, getOpString(op));

        // Set source field
        GenericRecord source = new GenericData.Record(cached.sourceSchema);
        source.put(DebeziumAvroEnvelopeSchema.FIELD_SOURCE_DB, event.tableId().getSchemaName());
        source.put(DebeziumAvroEnvelopeSchema.FIELD_SOURCE_TABLE, event.tableId().getTableName());
        envelope.put(DebeziumAvroEnvelopeSchema.FIELD_SOURCE, source);

        return envelope;
    }

    private String getOpString(OperationType op) {
        switch (op) {
            case INSERT:
                return DebeziumAvroEnvelopeSchema.OP_CREATE;
            case UPDATE:
            case REPLACE:
                return DebeziumAvroEnvelopeSchema.OP_UPDATE;
            case DELETE:
                return DebeziumAvroEnvelopeSchema.OP_DELETE;
            default:
                throw new IllegalArgumentException("Unknown operation type: " + op);
        }
    }

    private byte[] encodeRecord(GenericRecord record, int schemaId, org.apache.avro.Schema schema)
            throws IOException {
        outputStream.reset();

        if (encoding == AvroEncoding.BINARY) {
            // Binary encoding with Schema Registry wire format (magic byte + schema ID)
            outputStream.write(MAGIC_BYTE);
            outputStream.write(ByteBuffer.allocate(4).putInt(schemaId).array());
            encoder =
                    EncoderFactory.get()
                            .binaryEncoder(
                                    outputStream, (org.apache.avro.io.BinaryEncoder) encoder);
        } else {
            // JSON encoding without Schema Registry prefix
            encoder = EncoderFactory.get().jsonEncoder(schema, outputStream);
        }

        GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
        writer.write(record, encoder);
        encoder.flush();

        return outputStream.toByteArray();
    }

    private void cacheSchema(
            TableId tableId,
            Schema cdcSchema,
            org.apache.avro.Schema envelopeSchema,
            int schemaId) {
        // Get value schema from envelope for converter
        org.apache.avro.Schema valueSchema =
                DebeziumAvroEnvelopeSchema.getValueSchema(envelopeSchema);
        org.apache.avro.Schema sourceSchema =
                DebeziumAvroEnvelopeSchema.getSourceSchema(envelopeSchema);

        CdcRecordAvroConverter converter = new CdcRecordAvroConverter(cdcSchema, valueSchema);
        schemaCache.put(
                tableId,
                new CachedEnvelopeSchema(
                        cdcSchema, envelopeSchema, valueSchema, sourceSchema, schemaId, converter));
    }

    /** Cached schema information for a table. */
    private static class CachedEnvelopeSchema {
        final Schema cdcSchema;
        final org.apache.avro.Schema envelopeSchema;
        final org.apache.avro.Schema valueSchema;
        final org.apache.avro.Schema sourceSchema;
        final int schemaId;
        final CdcRecordAvroConverter converter;

        CachedEnvelopeSchema(
                Schema cdcSchema,
                org.apache.avro.Schema envelopeSchema,
                org.apache.avro.Schema valueSchema,
                org.apache.avro.Schema sourceSchema,
                int schemaId,
                CdcRecordAvroConverter converter) {
            this.cdcSchema = cdcSchema;
            this.envelopeSchema = envelopeSchema;
            this.valueSchema = valueSchema;
            this.sourceSchema = sourceSchema;
            this.schemaId = schemaId;
            this.converter = converter;
        }
    }
}
