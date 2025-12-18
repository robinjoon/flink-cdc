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
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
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
 * Serialization schema that serializes CDC events to Avro format with Schema Registry integration.
 *
 * <p>This schema validates source schemas against the Schema Registry and terminates the pipeline
 * if schemas are incompatible.
 */
public class AvroSerializationSchema implements SerializationSchema<Event> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AvroSerializationSchema.class);
    private static final byte MAGIC_BYTE = 0x0;

    private final SchemaRegistryClient registryClient;
    private final SchemaCompatibilityValidator validator;
    private final Function<TableId, String> topicResolver;

    private final Map<TableId, CachedTableSchema> schemaCache = new HashMap<>();

    private transient ByteArrayOutputStream outputStream;
    private transient BinaryEncoder encoder;

    public AvroSerializationSchema(
            SchemaRegistryClient registryClient,
            SchemaCompatibilityValidator validator,
            Function<TableId, String> topicResolver) {
        this.registryClient = registryClient;
        this.validator = validator;
        this.topicResolver = topicResolver;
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
        LOG.info("AvroSerializationSchema opened with registry: {}", registryClient.getUrl());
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

        LOG.info("Handling CreateTableEvent for table: {}, subject: {}", tableId, subject);

        org.apache.avro.Schema sourceAvroSchema =
                SchemaTypeConverter.toAvroSchema(cdcSchema, tableId);

        Optional<SchemaMetadata> metadataOpt = registryClient.getLatestSchemaMetadata(subject);
        if (!metadataOpt.isPresent()) {
            if (registryClient.isAutoRegisterEnabled()) {
                int schemaId = registryClient.registerSchema(subject, sourceAvroSchema);
                LOG.info("Auto-registered schema for subject '{}' with ID: {}", subject, schemaId);
                cacheSchema(tableId, cdcSchema, sourceAvroSchema, schemaId);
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

            List<String> errors = validator.validate(sourceAvroSchema, registrySchema, tableId);
            if (!errors.isEmpty()) {
                SchemaIncompatibleException ex =
                        new SchemaIncompatibleException(
                                tableId, subject, sourceAvroSchema, registrySchema, errors);
                LOG.error(ex.getDetailedReport(registryClient.getUrl()));
                throw ex;
            }

            cacheSchema(tableId, cdcSchema, registrySchema, metadata.getId());
            LOG.info(
                    "Schema validated for table '{}', using registry schema ID: {}",
                    tableId,
                    metadata.getId());
        }
    }

    private void handleSchemaChange(SchemaChangeEvent event) {
        TableId tableId = event.tableId();
        CachedTableSchema cached = schemaCache.get(tableId);

        if (cached == null) {
            LOG.warn("Received SchemaChangeEvent for unknown table: {}", tableId);
            return;
        }

        Schema updatedCdcSchema = SchemaUtils.applySchemaChangeEvent(cached.cdcSchema, event);
        String topic = topicResolver.apply(tableId);
        String subject = registryClient.getValueSubject(topic, tableId);

        org.apache.avro.Schema sourceAvroSchema =
                SchemaTypeConverter.toAvroSchema(updatedCdcSchema, tableId);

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

        List<String> errors = validator.validate(sourceAvroSchema, registrySchema, tableId);
        if (!errors.isEmpty()) {
            SchemaIncompatibleException ex =
                    new SchemaIncompatibleException(
                            tableId, subject, sourceAvroSchema, registrySchema, errors);
            LOG.error(ex.getDetailedReport(registryClient.getUrl()));
            throw ex;
        }

        cacheSchema(tableId, updatedCdcSchema, registrySchema, metadata.getId());
        LOG.info(
                "Schema change validated for table '{}', schema ID: {}", tableId, metadata.getId());
    }

    private byte[] serializeDataChange(DataChangeEvent event) {
        TableId tableId = event.tableId();
        CachedTableSchema cached = schemaCache.get(tableId);

        if (cached == null) {
            throw new IllegalStateException(
                    "No schema cached for table: "
                            + tableId
                            + ". CreateTableEvent must be received first.");
        }

        OperationType op = event.op();
        org.apache.flink.cdc.common.data.RecordData recordData;

        if (op == OperationType.INSERT
                || op == OperationType.UPDATE
                || op == OperationType.REPLACE) {
            recordData = event.after();
        } else if (op == OperationType.DELETE) {
            recordData = event.before();
        } else {
            return null;
        }

        if (recordData == null) {
            return null;
        }

        try {
            GenericRecord record = cached.converter.convert(recordData);
            return encodeWithSchemaId(record, cached.schemaId, cached.avroSchema);
        } catch (Exception e) {
            throw new SchemaIncompatibleException(
                    tableId,
                    registryClient.getValueSubject(topicResolver.apply(tableId), tableId),
                    IncompatibilityType.DATA_TYPE_MISMATCH,
                    "Failed to serialize data: " + e.getMessage(),
                    e);
        }
    }

    private byte[] encodeWithSchemaId(
            GenericRecord record, int schemaId, org.apache.avro.Schema schema) throws IOException {
        outputStream.reset();
        outputStream.write(MAGIC_BYTE);
        outputStream.write(ByteBuffer.allocate(4).putInt(schemaId).array());

        GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
        encoder = EncoderFactory.get().binaryEncoder(outputStream, encoder);
        writer.write(record, encoder);
        encoder.flush();

        return outputStream.toByteArray();
    }

    private void cacheSchema(
            TableId tableId, Schema cdcSchema, org.apache.avro.Schema avroSchema, int schemaId) {
        CdcRecordAvroConverter converter = new CdcRecordAvroConverter(cdcSchema, avroSchema);
        schemaCache.put(tableId, new CachedTableSchema(cdcSchema, avroSchema, schemaId, converter));
    }

    private static class CachedTableSchema {
        final Schema cdcSchema;
        final org.apache.avro.Schema avroSchema;
        final int schemaId;
        final CdcRecordAvroConverter converter;

        CachedTableSchema(
                Schema cdcSchema,
                org.apache.avro.Schema avroSchema,
                int schemaId,
                CdcRecordAvroConverter converter) {
            this.cdcSchema = cdcSchema;
            this.avroSchema = avroSchema;
            this.schemaId = schemaId;
            this.converter = converter;
        }
    }
}
