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

import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;

import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

import static org.apache.flink.cdc.common.types.DataTypeChecks.getPrecision;
import static org.apache.flink.cdc.common.types.DataTypeChecks.getScale;

/**
 * Maintains the Avro schema information for a specific table.
 *
 * <p>This class holds both the CDC schema and the corresponding Avro schema, along with field
 * getters optimized for extracting data from RecordData objects.
 */
public class TableAvroSchemaInfo {

    private final TableId tableId;
    private final Schema cdcSchema;
    private final org.apache.avro.Schema avroSchema;
    private final int schemaId;
    private final ZoneId zoneId;
    private final List<RecordData.FieldGetter> fieldGetters;
    private final List<AvroValueConverter> valueConverters;

    public TableAvroSchemaInfo(
            TableId tableId,
            Schema cdcSchema,
            org.apache.avro.Schema avroSchema,
            int schemaId,
            ZoneId zoneId) {
        this.tableId = tableId;
        this.cdcSchema = cdcSchema;
        this.avroSchema = avroSchema;
        this.schemaId = schemaId;
        this.zoneId = zoneId;
        this.fieldGetters = createFieldGetters(cdcSchema, zoneId);
        this.valueConverters = createValueConverters(cdcSchema);
    }

    /**
     * Converts a RecordData to an Avro GenericRecord.
     *
     * @param recordData the CDC record data
     * @return the Avro GenericRecord
     */
    public GenericRecord convertToAvroRecord(RecordData recordData) {
        GenericRecord record = new GenericData.Record(avroSchema);

        for (int i = 0; i < cdcSchema.getColumnCount(); i++) {
            Column column = cdcSchema.getColumns().get(i);
            String fieldName = AvroSchemaConverter.sanitizeAvroName(column.getName());

            Object value = fieldGetters.get(i).getFieldOrNull(recordData);
            if (value != null) {
                value = valueConverters.get(i).convert(value);
            }
            record.put(fieldName, value);
        }

        return record;
    }

    /**
     * Serializes a GenericRecord to bytes with Schema Registry wire format.
     *
     * <p>Wire format: [Magic Byte (0)] [Schema ID (4 bytes)] [Avro Data]
     *
     * @param record the Avro record to serialize
     * @return the serialized bytes
     */
    public byte[] serializeWithSchemaId(GenericRecord record) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        // Magic byte
        out.write(0);

        // Schema ID (big-endian)
        out.write((schemaId >> 24) & 0xFF);
        out.write((schemaId >> 16) & 0xFF);
        out.write((schemaId >> 8) & 0xFF);
        out.write(schemaId & 0xFF);

        // Avro data
        org.apache.avro.io.DatumWriter<GenericRecord> datumWriter =
                new org.apache.avro.generic.GenericDatumWriter<>(avroSchema);
        org.apache.avro.io.Encoder encoder =
                org.apache.avro.io.EncoderFactory.get().binaryEncoder(out, null);
        datumWriter.write(record, encoder);
        encoder.flush();

        return out.toByteArray();
    }

    public TableId getTableId() {
        return tableId;
    }

    public Schema getCdcSchema() {
        return cdcSchema;
    }

    public org.apache.avro.Schema getAvroSchema() {
        return avroSchema;
    }

    public int getSchemaId() {
        return schemaId;
    }

    // ==================== Field Getters ====================

    private static List<RecordData.FieldGetter> createFieldGetters(Schema schema, ZoneId zoneId) {
        List<RecordData.FieldGetter> fieldGetters = new ArrayList<>(schema.getColumnCount());
        for (int i = 0; i < schema.getColumnCount(); i++) {
            fieldGetters.add(createFieldGetter(schema.getColumns().get(i).getType(), i, zoneId));
        }
        return fieldGetters;
    }

    private static RecordData.FieldGetter createFieldGetter(
            DataType fieldType, int fieldPos, ZoneId zoneId) {
        final RecordData.FieldGetter fieldGetter;

        switch (fieldType.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                fieldGetter = record -> record.getString(fieldPos).toString();
                break;
            case BOOLEAN:
                fieldGetter = record -> record.getBoolean(fieldPos);
                break;
            case BINARY:
            case VARBINARY:
                fieldGetter = record -> ByteBuffer.wrap(record.getBinary(fieldPos));
                break;
            case DECIMAL:
                final int decimalPrecision = getPrecision(fieldType);
                final int decimalScale = getScale(fieldType);
                fieldGetter =
                        record ->
                                record.getDecimal(fieldPos, decimalPrecision, decimalScale)
                                        .toBigDecimal();
                break;
            case TINYINT:
                fieldGetter = record -> (int) record.getByte(fieldPos);
                break;
            case SMALLINT:
                fieldGetter = record -> (int) record.getShort(fieldPos);
                break;
            case INTEGER:
                fieldGetter = record -> record.getInt(fieldPos);
                break;
            case DATE:
                fieldGetter = record -> (int) record.getDate(fieldPos).toEpochDay();
                break;
            case TIME_WITHOUT_TIME_ZONE:
                // Convert to microseconds
                fieldGetter = record -> record.getTime(fieldPos).toMillisOfDay() * 1000L;
                break;
            case BIGINT:
                fieldGetter = record -> record.getLong(fieldPos);
                break;
            case FLOAT:
                fieldGetter = record -> record.getFloat(fieldPos);
                break;
            case DOUBLE:
                fieldGetter = record -> record.getDouble(fieldPos);
                break;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                fieldGetter =
                        record -> {
                            TimestampData ts =
                                    record.getTimestamp(fieldPos, getPrecision(fieldType));
                            // Convert to microseconds since epoch
                            return ts.getMillisecond() * 1000L + ts.getNanoOfMillisecond() / 1000L;
                        };
                break;
            case TIMESTAMP_WITH_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                fieldGetter =
                        record -> {
                            TimestampData ts =
                                    record.getLocalZonedTimestampData(
                                            fieldPos, getPrecision(fieldType));
                            // Convert to microseconds since epoch
                            return ts.getMillisecond() * 1000L + ts.getNanoOfMillisecond() / 1000L;
                        };
                break;
            default:
                fieldGetter = record -> record.getString(fieldPos).toString();
        }

        if (!fieldType.isNullable()) {
            return fieldGetter;
        }

        return row -> {
            if (row.isNullAt(fieldPos)) {
                return null;
            }
            return fieldGetter.getFieldOrNull(row);
        };
    }

    // ==================== Value Converters ====================

    private static List<AvroValueConverter> createValueConverters(Schema schema) {
        List<AvroValueConverter> converters = new ArrayList<>(schema.getColumnCount());
        for (int i = 0; i < schema.getColumnCount(); i++) {
            converters.add(createValueConverter(schema.getColumns().get(i).getType()));
        }
        return converters;
    }

    private static AvroValueConverter createValueConverter(DataType fieldType) {
        switch (fieldType.getTypeRoot()) {
            case DECIMAL:
                DecimalType decimalType = (DecimalType) fieldType;
                return value -> {
                    BigDecimal decimal = (BigDecimal) value;
                    return ByteBuffer.wrap(
                            decimal.setScale(decimalType.getScale()).unscaledValue().toByteArray());
                };
            default:
                // Most types don't need conversion
                return value -> value;
        }
    }

    /** Functional interface for converting values to Avro-compatible format. */
    @FunctionalInterface
    private interface AvroValueConverter {
        Object convert(Object value);
    }
}
