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

import org.apache.flink.cdc.common.annotation.PublicEvolving;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.ArrayType;
import org.apache.flink.cdc.common.types.DataField;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.LocalZonedTimestampType;
import org.apache.flink.cdc.common.types.MapType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.common.types.TimeType;
import org.apache.flink.cdc.common.types.TimestampType;
import org.apache.flink.cdc.common.types.ZonedTimestampType;

import org.apache.avro.LogicalTypes;
import org.apache.avro.SchemaBuilder;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts CDC data types to Apache Avro schema types.
 *
 * <p>This converter supports all CDC data types and maps them to their Avro equivalents, including
 * logical types for decimal, date, time, and timestamp.
 */
@PublicEvolving
public class SchemaTypeConverter {

    private SchemaTypeConverter() {}

    /**
     * Converts a CDC Schema to an Avro Schema.
     *
     * @param cdcSchema the CDC schema to convert
     * @param tableId the table identifier for naming the Avro record
     * @return the Avro schema
     */
    public static org.apache.avro.Schema toAvroSchema(Schema cdcSchema, TableId tableId) {
        String namespace = tableId.getNamespace() != null ? tableId.getNamespace() : "default";
        String schemaName = tableId.getSchemaName() != null ? tableId.getSchemaName() : "";
        String tableName = sanitizeName(tableId.getTableName());

        String fullNamespace = schemaName.isEmpty() ? namespace : namespace + "." + schemaName;

        SchemaBuilder.FieldAssembler<org.apache.avro.Schema> fieldAssembler =
                SchemaBuilder.record(tableName).namespace(fullNamespace).fields();

        for (Column column : cdcSchema.getColumns()) {
            org.apache.avro.Schema fieldSchema = toAvroSchema(column.getType());

            if (column.getType().isNullable()) {
                fieldSchema = makeNullable(fieldSchema);
            }

            SchemaBuilder.FieldBuilder<org.apache.avro.Schema> fieldBuilder =
                    fieldAssembler.name(sanitizeName(column.getName()));

            if (column.getComment() != null) {
                fieldBuilder = fieldBuilder.doc(column.getComment());
            }

            if (column.getType().isNullable()) {
                fieldAssembler = fieldBuilder.type(fieldSchema).withDefault(null);
            } else {
                fieldAssembler = fieldBuilder.type(fieldSchema).noDefault();
            }
        }

        return fieldAssembler.endRecord();
    }

    /**
     * Converts a CDC DataType to an Avro Schema.
     *
     * @param cdcType the CDC data type to convert
     * @return the Avro schema
     */
    public static org.apache.avro.Schema toAvroSchema(DataType cdcType) {
        switch (cdcType.getTypeRoot()) {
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
                DecimalType decimalType = (DecimalType) cdcType;
                return LogicalTypes.decimal(decimalType.getPrecision(), decimalType.getScale())
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.BYTES));

            case DATE:
                return LogicalTypes.date()
                        .addToSchema(
                                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.INT));

            case TIME_WITHOUT_TIME_ZONE:
                TimeType timeType = (TimeType) cdcType;
                if (timeType.getPrecision() > 3) {
                    return LogicalTypes.timeMicros()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                } else {
                    return LogicalTypes.timeMillis()
                            .addToSchema(
                                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.INT));
                }

            case TIMESTAMP_WITHOUT_TIME_ZONE:
                TimestampType timestampType = (TimestampType) cdcType;
                if (timestampType.getPrecision() > 3) {
                    return LogicalTypes.timestampMicros()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                } else {
                    return LogicalTypes.timestampMillis()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                }

            case TIMESTAMP_WITH_TIME_ZONE:
                ZonedTimestampType zonedType = (ZonedTimestampType) cdcType;
                if (zonedType.getPrecision() > 3) {
                    return LogicalTypes.timestampMicros()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                } else {
                    return LogicalTypes.timestampMillis()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                }

            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                LocalZonedTimestampType localZonedType = (LocalZonedTimestampType) cdcType;
                if (localZonedType.getPrecision() > 3) {
                    return LogicalTypes.timestampMicros()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                } else {
                    return LogicalTypes.timestampMillis()
                            .addToSchema(
                                    org.apache.avro.Schema.create(
                                            org.apache.avro.Schema.Type.LONG));
                }

            case ARRAY:
                ArrayType arrayType = (ArrayType) cdcType;
                org.apache.avro.Schema elementSchema = toAvroSchema(arrayType.getElementType());
                if (arrayType.getElementType().isNullable()) {
                    elementSchema = makeNullable(elementSchema);
                }
                return org.apache.avro.Schema.createArray(elementSchema);

            case MAP:
                MapType mapType = (MapType) cdcType;
                org.apache.avro.Schema valueSchema = toAvroSchema(mapType.getValueType());
                if (mapType.getValueType().isNullable()) {
                    valueSchema = makeNullable(valueSchema);
                }
                return org.apache.avro.Schema.createMap(valueSchema);

            case ROW:
                return convertRowType((RowType) cdcType);

            default:
                throw new UnsupportedOperationException(
                        "Unsupported CDC data type for Avro conversion: " + cdcType.getTypeRoot());
        }
    }

    /**
     * Converts a CDC RowType to an Avro record schema.
     *
     * @param rowType the CDC row type
     * @return the Avro record schema
     */
    private static org.apache.avro.Schema convertRowType(RowType rowType) {
        SchemaBuilder.FieldAssembler<org.apache.avro.Schema> fieldAssembler =
                SchemaBuilder.record("nested_row_" + System.identityHashCode(rowType))
                        .namespace("org.apache.flink.cdc")
                        .fields();

        for (DataField field : rowType.getFields()) {
            org.apache.avro.Schema fieldSchema = toAvroSchema(field.getType());

            if (field.getType().isNullable()) {
                fieldSchema = makeNullable(fieldSchema);
                fieldAssembler =
                        fieldAssembler
                                .name(sanitizeName(field.getName()))
                                .type(fieldSchema)
                                .withDefault(null);
            } else {
                fieldAssembler =
                        fieldAssembler
                                .name(sanitizeName(field.getName()))
                                .type(fieldSchema)
                                .noDefault();
            }
        }

        return fieldAssembler.endRecord();
    }

    /**
     * Makes an Avro schema nullable by wrapping it in a union with null.
     *
     * @param schema the schema to make nullable
     * @return a union schema of [null, schema]
     */
    public static org.apache.avro.Schema makeNullable(org.apache.avro.Schema schema) {
        if (schema.getType() == org.apache.avro.Schema.Type.UNION) {
            List<org.apache.avro.Schema> types = schema.getTypes();
            boolean hasNull =
                    types.stream().anyMatch(s -> s.getType() == org.apache.avro.Schema.Type.NULL);
            if (hasNull) {
                return schema;
            }
            List<org.apache.avro.Schema> newTypes = new ArrayList<>();
            newTypes.add(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.NULL));
            newTypes.addAll(types);
            return org.apache.avro.Schema.createUnion(newTypes);
        }
        return org.apache.avro.Schema.createUnion(
                org.apache.avro.Schema.create(org.apache.avro.Schema.Type.NULL), schema);
    }

    /**
     * Sanitizes a name to be Avro-compatible. Avro names must start with [A-Za-z_] and contain only
     * [A-Za-z0-9_].
     *
     * @param name the name to sanitize
     * @return the sanitized name
     */
    public static String sanitizeName(String name) {
        if (name == null || name.isEmpty()) {
            return "_unnamed";
        }

        StringBuilder sb = new StringBuilder();
        char first = name.charAt(0);
        if (Character.isLetter(first) || first == '_') {
            sb.append(first);
        } else {
            sb.append('_');
            if (Character.isDigit(first)) {
                sb.append(first);
            }
        }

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
     * Gets the Avro type name for a CDC type (for logging/debugging).
     *
     * @param cdcType the CDC data type
     * @return human-readable Avro type description
     */
    public static String getAvroTypeName(DataType cdcType) {
        switch (cdcType.getTypeRoot()) {
            case BOOLEAN:
                return "boolean";
            case TINYINT:
            case SMALLINT:
            case INTEGER:
                return "int";
            case BIGINT:
                return "long";
            case FLOAT:
                return "float";
            case DOUBLE:
                return "double";
            case CHAR:
            case VARCHAR:
                return "string";
            case BINARY:
            case VARBINARY:
                return "bytes";
            case DECIMAL:
                DecimalType dt = (DecimalType) cdcType;
                return "decimal(" + dt.getPrecision() + "," + dt.getScale() + ")";
            case DATE:
                return "date";
            case TIME_WITHOUT_TIME_ZONE:
                return "time";
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return "timestamp";
            case ARRAY:
                return "array";
            case MAP:
                return "map";
            case ROW:
                return "record";
            default:
                return cdcType.getTypeRoot().toString().toLowerCase();
        }
    }
}
