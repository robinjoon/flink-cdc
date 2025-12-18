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
import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.MapData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.StringData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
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

import org.apache.avro.Conversions;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Converts CDC RecordData to Avro GenericRecord.
 *
 * <p>This converter handles all CDC data types and converts them to their Avro equivalents,
 * properly handling logical types for temporal and decimal values.
 */
@PublicEvolving
public class CdcRecordAvroConverter {

    private static final Conversions.DecimalConversion DECIMAL_CONVERSION =
            new Conversions.DecimalConversion();

    private final Schema cdcSchema;
    private final org.apache.avro.Schema avroSchema;
    private final RecordData.FieldGetter[] fieldGetters;

    public CdcRecordAvroConverter(Schema cdcSchema, org.apache.avro.Schema avroSchema) {
        this.cdcSchema = cdcSchema;
        this.avroSchema = avroSchema;
        this.fieldGetters = createFieldGetters(cdcSchema);
    }

    private RecordData.FieldGetter[] createFieldGetters(Schema schema) {
        List<Column> columns = schema.getColumns();
        RecordData.FieldGetter[] getters = new RecordData.FieldGetter[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            getters[i] = RecordData.createFieldGetter(columns.get(i).getType(), i);
        }
        return getters;
    }

    /**
     * Converts a CDC RecordData to an Avro GenericRecord.
     *
     * @param recordData the CDC record data
     * @return the Avro generic record
     */
    public GenericRecord convert(RecordData recordData) {
        GenericRecord record = new GenericData.Record(avroSchema);
        List<Column> columns = cdcSchema.getColumns();

        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            String fieldName = SchemaTypeConverter.sanitizeName(column.getName());
            Object value = fieldGetters[i].getFieldOrNull(recordData);

            if (value == null) {
                record.put(fieldName, null);
            } else {
                Object avroValue = convertValue(value, column.getType());
                record.put(fieldName, avroValue);
            }
        }

        return record;
    }

    /**
     * Converts a CDC value to its Avro equivalent.
     *
     * @param value the CDC value
     * @param dataType the CDC data type
     * @return the Avro value
     */
    public Object convertValue(Object value, DataType dataType) {
        if (value == null) {
            return null;
        }

        switch (dataType.getTypeRoot()) {
            case BOOLEAN:
                return value;

            case TINYINT:
                return ((Byte) value).intValue();

            case SMALLINT:
                return ((Short) value).intValue();

            case INTEGER:
                return value;

            case BIGINT:
                return value;

            case FLOAT:
                return value;

            case DOUBLE:
                return value;

            case CHAR:
            case VARCHAR:
                if (value instanceof StringData) {
                    return ((StringData) value).toString();
                }
                return value.toString();

            case BINARY:
            case VARBINARY:
                return ByteBuffer.wrap((byte[]) value);

            case DECIMAL:
                return convertDecimal(value, (DecimalType) dataType);

            case DATE:
                return convertDate(value);

            case TIME_WITHOUT_TIME_ZONE:
                return convertTime(value, (TimeType) dataType);

            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return convertTimestamp(value, (TimestampType) dataType);

            case TIMESTAMP_WITH_TIME_ZONE:
                return convertZonedTimestamp(value, (ZonedTimestampType) dataType);

            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return convertLocalZonedTimestamp(value, (LocalZonedTimestampType) dataType);

            case ARRAY:
                return convertArray(value, (ArrayType) dataType);

            case MAP:
                return convertMap(value, (MapType) dataType);

            case ROW:
                return convertRow(value, (RowType) dataType);

            default:
                throw new UnsupportedOperationException(
                        "Unsupported CDC type for Avro conversion: " + dataType.getTypeRoot());
        }
    }

    private ByteBuffer convertDecimal(Object value, DecimalType decimalType) {
        BigDecimal decimal;
        if (value instanceof DecimalData) {
            decimal = ((DecimalData) value).toBigDecimal();
        } else if (value instanceof BigDecimal) {
            decimal = (BigDecimal) value;
        } else {
            throw new IllegalArgumentException(
                    "Expected DecimalData or BigDecimal but got: " + value.getClass());
        }

        org.apache.avro.Schema avroDecimalSchema = SchemaTypeConverter.toAvroSchema(decimalType);
        return DECIMAL_CONVERSION.toBytes(
                decimal, avroDecimalSchema, avroDecimalSchema.getLogicalType());
    }

    private int convertDate(Object value) {
        if (value instanceof Integer) {
            return (Integer) value;
        } else if (value instanceof LocalDate) {
            return (int) ((LocalDate) value).toEpochDay();
        } else if (value instanceof org.apache.flink.cdc.common.data.DateData) {
            return ((org.apache.flink.cdc.common.data.DateData) value).toEpochDay();
        }
        throw new IllegalArgumentException("Cannot convert date value: " + value.getClass());
    }

    private Object convertTime(Object value, TimeType timeType) {
        long timeValue;
        if (value instanceof Integer) {
            timeValue = (Integer) value;
        } else if (value instanceof Long) {
            timeValue = (Long) value;
        } else if (value instanceof LocalTime) {
            timeValue = ((LocalTime) value).toNanoOfDay();
        } else if (value instanceof org.apache.flink.cdc.common.data.TimeData) {
            timeValue = ((org.apache.flink.cdc.common.data.TimeData) value).toMillisOfDay();
            if (timeType.getPrecision() > 3) {
                return TimeUnit.MILLISECONDS.toMicros(timeValue);
            }
            return (int) timeValue;
        } else {
            throw new IllegalArgumentException("Cannot convert time value: " + value.getClass());
        }

        if (timeType.getPrecision() > 3) {
            return timeValue;
        }
        return (int) TimeUnit.NANOSECONDS.toMillis(timeValue);
    }

    private long convertTimestamp(Object value, TimestampType timestampType) {
        if (value instanceof TimestampData) {
            TimestampData ts = (TimestampData) value;
            Instant instant = ts.toTimestamp().toInstant();
            if (timestampType.getPrecision() > 3) {
                return TimeUnit.SECONDS.toMicros(instant.getEpochSecond())
                        + TimeUnit.NANOSECONDS.toMicros(instant.getNano());
            } else {
                return instant.toEpochMilli();
            }
        } else if (value instanceof Instant) {
            Instant instant = (Instant) value;
            if (timestampType.getPrecision() > 3) {
                return TimeUnit.SECONDS.toMicros(instant.getEpochSecond())
                        + TimeUnit.NANOSECONDS.toMicros(instant.getNano());
            } else {
                return instant.toEpochMilli();
            }
        }
        throw new IllegalArgumentException("Cannot convert timestamp value: " + value.getClass());
    }

    private long convertZonedTimestamp(Object value, ZonedTimestampType zonedType) {
        if (value instanceof ZonedTimestampData) {
            ZonedTimestampData zts = (ZonedTimestampData) value;
            Instant instant = zts.toInstant();
            if (zonedType.getPrecision() > 3) {
                return TimeUnit.SECONDS.toMicros(instant.getEpochSecond())
                        + TimeUnit.NANOSECONDS.toMicros(instant.getNano());
            } else {
                return instant.toEpochMilli();
            }
        }
        throw new IllegalArgumentException(
                "Cannot convert zoned timestamp value: " + value.getClass());
    }

    private long convertLocalZonedTimestamp(Object value, LocalZonedTimestampType localZonedType) {
        if (value instanceof LocalZonedTimestampData) {
            LocalZonedTimestampData lzts = (LocalZonedTimestampData) value;
            Instant instant = lzts.toInstant();
            if (localZonedType.getPrecision() > 3) {
                return TimeUnit.SECONDS.toMicros(instant.getEpochSecond())
                        + TimeUnit.NANOSECONDS.toMicros(instant.getNano());
            } else {
                return instant.toEpochMilli();
            }
        }
        throw new IllegalArgumentException(
                "Cannot convert local zoned timestamp value: " + value.getClass());
    }

    private List<Object> convertArray(Object value, ArrayType arrayType) {
        ArrayData arrayData = (ArrayData) value;
        DataType elementType = arrayType.getElementType();
        List<Object> result = new ArrayList<>(arrayData.size());

        for (int i = 0; i < arrayData.size(); i++) {
            Object element = getArrayElement(arrayData, i, elementType);
            if (element != null) {
                element = convertValue(element, elementType);
            }
            result.add(element);
        }

        return result;
    }

    private Object getArrayElement(ArrayData arrayData, int index, DataType elementType) {
        if (arrayData.isNullAt(index)) {
            return null;
        }

        switch (elementType.getTypeRoot()) {
            case BOOLEAN:
                return arrayData.getBoolean(index);
            case TINYINT:
                return arrayData.getByte(index);
            case SMALLINT:
                return arrayData.getShort(index);
            case INTEGER:
                return arrayData.getInt(index);
            case BIGINT:
                return arrayData.getLong(index);
            case FLOAT:
                return arrayData.getFloat(index);
            case DOUBLE:
                return arrayData.getDouble(index);
            case CHAR:
            case VARCHAR:
                return arrayData.getString(index);
            case BINARY:
            case VARBINARY:
                return arrayData.getBinary(index);
            default:
                throw new UnsupportedOperationException(
                        "Unsupported array element type: " + elementType.getTypeRoot());
        }
    }

    private Map<String, Object> convertMap(Object value, MapType mapType) {
        MapData mapData = (MapData) value;
        DataType keyType = mapType.getKeyType();
        DataType valueType = mapType.getValueType();

        Map<String, Object> result = new HashMap<>();
        ArrayData keys = mapData.keyArray();
        ArrayData values = mapData.valueArray();

        for (int i = 0; i < keys.size(); i++) {
            String key = keys.getString(i).toString();
            Object val = null;
            if (!values.isNullAt(i)) {
                val = getArrayElement(values, i, valueType);
                if (val != null) {
                    val = convertValue(val, valueType);
                }
            }
            result.put(key, val);
        }

        return result;
    }

    private GenericRecord convertRow(Object value, RowType rowType) {
        RecordData rowData = (RecordData) value;
        org.apache.avro.Schema rowAvroSchema = SchemaTypeConverter.toAvroSchema(rowType);
        GenericRecord record = new GenericData.Record(rowAvroSchema);

        List<DataField> fields = rowType.getFields();
        for (int i = 0; i < fields.size(); i++) {
            DataField field = fields.get(i);
            String fieldName = SchemaTypeConverter.sanitizeName(field.getName());

            if (rowData.isNullAt(i)) {
                record.put(fieldName, null);
            } else {
                RecordData.FieldGetter getter = RecordData.createFieldGetter(field.getType(), i);
                Object fieldValue = getter.getFieldOrNull(rowData);
                if (fieldValue != null) {
                    fieldValue = convertValue(fieldValue, field.getType());
                }
                record.put(fieldName, fieldValue);
            }
        }

        return record;
    }

    /** Gets the Avro schema used by this converter. */
    public org.apache.avro.Schema getAvroSchema() {
        return avroSchema;
    }

    /** Gets the CDC schema used by this converter. */
    public Schema getCdcSchema() {
        return cdcSchema;
    }
}
