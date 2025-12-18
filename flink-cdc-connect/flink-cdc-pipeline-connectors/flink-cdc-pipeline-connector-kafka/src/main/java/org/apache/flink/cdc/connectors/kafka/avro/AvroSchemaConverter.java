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

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;

import org.apache.avro.LogicalTypes;
import org.apache.avro.SchemaBuilder;

import java.util.List;

/**
 * Utility class for converting CDC Schema to Avro Schema.
 *
 * <p>This converter handles the mapping between Flink CDC data types and Apache Avro types,
 * including support for logical types like decimal, date, time, and timestamp.
 */
public class AvroSchemaConverter {

    private AvroSchemaConverter() {
        // Utility class, no instantiation
    }

    /**
     * Converts a CDC Schema to an Avro Schema.
     *
     * @param tableId the table identifier used for naming the Avro record
     * @param schema the CDC schema to convert
     * @return the corresponding Avro schema
     */
    public static org.apache.avro.Schema convertToAvroSchema(TableId tableId, Schema schema) {
        String recordName = sanitizeAvroName(tableId.getTableName());
        String namespace = sanitizeAvroNamespace(tableId);

        SchemaBuilder.FieldAssembler<org.apache.avro.Schema> fieldAssembler =
                SchemaBuilder.record(recordName).namespace(namespace).fields();

        List<Column> columns = schema.getColumns();
        for (Column column : columns) {
            org.apache.avro.Schema fieldSchema = convertDataType(column.getType());

            // Wrap nullable fields in a union with null
            if (column.getType().isNullable()) {
                fieldSchema =
                        org.apache.avro.Schema.createUnion(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.NULL),
                                fieldSchema);
                fieldAssembler =
                        fieldAssembler.name(sanitizeAvroName(column.getName()))
                                .type(fieldSchema)
                                .withDefault(null);
            } else {
                fieldAssembler =
                        fieldAssembler.name(sanitizeAvroName(column.getName()))
                                .type(fieldSchema)
                                .noDefault();
            }
        }

        return fieldAssembler.endRecord();
    }

    /**
     * Converts a CDC DataType to an Avro Schema.
     *
     * @param dataType the CDC data type
     * @return the corresponding Avro schema
     */
    public static org.apache.avro.Schema convertDataType(DataType dataType) {
        switch (dataType.getTypeRoot()) {
            case BOOLEAN:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.BOOLEAN);

            case TINYINT:
            case SMALLINT:
            case INTEGER:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.INT);

            case BIGINT:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG);

            case FLOAT:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.FLOAT);

            case DOUBLE:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.DOUBLE);

            case CHAR:
            case VARCHAR:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING);

            case BINARY:
            case VARBINARY:
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.BYTES);

            case DECIMAL:
                DecimalType decimalType = (DecimalType) dataType;
                return LogicalTypes.decimal(decimalType.getPrecision(), decimalType.getScale())
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.BYTES));

            case DATE:
                // Date is stored as days since epoch
                return LogicalTypes.date()
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.INT));

            case TIME_WITHOUT_TIME_ZONE:
                // Time is stored as microseconds since midnight
                return LogicalTypes.timeMicros()
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG));

            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                // Timestamp is stored as microseconds since epoch
                return LogicalTypes.timestampMicros()
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG));

            default:
                // Default to string for unknown types
                return org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING);
        }
    }

    /**
     * Creates a Debezium envelope schema for change events.
     *
     * @param tableId the table identifier
     * @param valueSchema the schema for the value (before/after fields)
     * @return the envelope schema
     */
    public static org.apache.avro.Schema createDebeziumEnvelopeSchema(
            TableId tableId, org.apache.avro.Schema valueSchema) {

        String namespace = "io.debezium.connector." + sanitizeAvroName(tableId.getSchemaName());

        // Create source info schema
        org.apache.avro.Schema sourceSchema =
                SchemaBuilder.record("Source")
                        .namespace(namespace)
                        .fields()
                        .name("db")
                        .type()
                        .stringType()
                        .noDefault()
                        .name("table")
                        .type()
                        .stringType()
                        .noDefault()
                        .name("ts_ms")
                        .type()
                        .longType()
                        .noDefault()
                        .endRecord();

        // Create nullable value schema for before/after
        org.apache.avro.Schema nullableValueSchema =
                org.apache.avro.Schema.createUnion(
                        org.apache.avro.Schema.create(org.apache.avro.Schema.Type.NULL),
                        valueSchema);

        // Create the envelope schema
        return SchemaBuilder.record("Envelope")
                .namespace(namespace)
                .fields()
                .name("before")
                .type(nullableValueSchema)
                .withDefault(null)
                .name("after")
                .type(nullableValueSchema)
                .withDefault(null)
                .name("source")
                .type(sourceSchema)
                .noDefault()
                .name("op")
                .type()
                .stringType()
                .noDefault()
                .name("ts_ms")
                .type()
                .longType()
                .noDefault()
                .endRecord();
    }

    /**
     * Sanitizes a name to be Avro-compliant. Avro names must start with [A-Za-z_] and contain only
     * [A-Za-z0-9_].
     *
     * @param name the original name
     * @return the sanitized name
     */
    public static String sanitizeAvroName(String name) {
        if (name == null || name.isEmpty()) {
            return "unnamed";
        }

        StringBuilder sb = new StringBuilder();
        char firstChar = name.charAt(0);

        // First character must be letter or underscore
        if (Character.isLetter(firstChar) || firstChar == '_') {
            sb.append(firstChar);
        } else if (Character.isDigit(firstChar)) {
            sb.append('_').append(firstChar);
        } else {
            sb.append('_');
        }

        // Subsequent characters can be letter, digit, or underscore
        for (int i = 1; i < name.length(); i++) {
            char c = name.charAt(i);
            if (Character.isLetterOrDigit(c) || c == '_') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }

        return sb.toString();
    }

    /**
     * Creates an Avro namespace from a TableId.
     *
     * @param tableId the table identifier
     * @return the namespace string
     */
    private static String sanitizeAvroNamespace(TableId tableId) {
        StringBuilder sb = new StringBuilder();

        if (tableId.getNamespace() != null && !tableId.getNamespace().isEmpty()) {
            sb.append(sanitizeAvroName(tableId.getNamespace())).append(".");
        }

        if (tableId.getSchemaName() != null && !tableId.getSchemaName().isEmpty()) {
            sb.append(sanitizeAvroName(tableId.getSchemaName()));
        } else {
            sb.append("default");
        }

        return sb.toString();
    }
}
