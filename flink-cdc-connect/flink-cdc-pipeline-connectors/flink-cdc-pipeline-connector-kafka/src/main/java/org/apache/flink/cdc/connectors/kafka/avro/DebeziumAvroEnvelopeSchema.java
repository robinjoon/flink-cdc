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
import org.apache.flink.cdc.common.schema.Schema;

import org.apache.avro.SchemaBuilder;

/**
 * Creates Debezium-style Avro envelope schemas for CDC events.
 *
 * <p>The envelope schema contains the following structure:
 *
 * <pre>
 * {
 *   "before": { record fields... } | null,
 *   "after": { record fields... } | null,
 *   "op": "c" | "u" | "d",
 *   "source": {
 *     "db": "database_name",
 *     "table": "table_name"
 *   }
 * }
 * </pre>
 *
 * <p>This structure is compatible with Debezium CDC format, allowing consumers to process the data
 * using standard Debezium-compatible tools.
 */
@PublicEvolving
public class DebeziumAvroEnvelopeSchema {

    /** Name of the envelope record. */
    public static final String ENVELOPE_RECORD_NAME = "Envelope";

    /** Name of the value record (before/after). */
    public static final String VALUE_RECORD_NAME = "Value";

    /** Name of the source record. */
    public static final String SOURCE_RECORD_NAME = "Source";

    /** Field names in the envelope. */
    public static final String FIELD_BEFORE = "before";

    public static final String FIELD_AFTER = "after";
    public static final String FIELD_OP = "op";
    public static final String FIELD_SOURCE = "source";

    /** Field names in the source record. */
    public static final String FIELD_SOURCE_DB = "db";

    public static final String FIELD_SOURCE_TABLE = "table";

    /** Operation type values matching Debezium format. */
    public static final String OP_CREATE = "c";

    public static final String OP_UPDATE = "u";
    public static final String OP_DELETE = "d";
    public static final String OP_READ = "r";

    private DebeziumAvroEnvelopeSchema() {}

    /**
     * Creates an envelope schema from a CDC schema.
     *
     * @param cdcSchema the CDC schema containing column definitions
     * @param tableId the table identifier for namespace generation
     * @return the Avro envelope schema
     */
    public static org.apache.avro.Schema createEnvelopeSchema(Schema cdcSchema, TableId tableId) {
        String namespace = buildNamespace(tableId);

        // 1. Create value schema (for before/after fields)
        org.apache.avro.Schema valueSchema = createValueSchema(cdcSchema, tableId, namespace);

        // 2. Create source schema
        org.apache.avro.Schema sourceSchema = createSourceSchema(namespace);

        // 3. Create envelope schema
        return buildEnvelopeSchema(namespace, valueSchema, sourceSchema);
    }

    /**
     * Creates an envelope schema using an existing registry schema for the value.
     *
     * <p>This method is useful when you want to use a pre-registered schema from Schema Registry as
     * the value schema for before/after fields.
     *
     * @param registryValueSchema the pre-existing value schema from registry
     * @param tableId the table identifier for namespace generation
     * @return the Avro envelope schema
     */
    public static org.apache.avro.Schema createEnvelopeSchemaWithRegistryValue(
            org.apache.avro.Schema registryValueSchema, TableId tableId) {
        String namespace = buildNamespace(tableId);

        // Create source schema
        org.apache.avro.Schema sourceSchema = createSourceSchema(namespace);

        // Create envelope schema using the registry value schema
        return buildEnvelopeSchema(namespace, registryValueSchema, sourceSchema);
    }

    /**
     * Creates the value schema (used for before/after fields).
     *
     * @param cdcSchema the CDC schema
     * @param tableId the table identifier
     * @param namespace the namespace for the schema
     * @return the value schema
     */
    private static org.apache.avro.Schema createValueSchema(
            Schema cdcSchema, TableId tableId, String namespace) {
        // Use existing SchemaTypeConverter to create the record schema
        org.apache.avro.Schema baseSchema = SchemaTypeConverter.toAvroSchema(cdcSchema, tableId);

        // The schema from SchemaTypeConverter uses table name as record name.
        // We need to ensure it's named "Value" for clarity in the envelope.
        // However, keeping the original name is also valid and more descriptive.
        return baseSchema;
    }

    /**
     * Creates the source schema containing metadata about the change origin.
     *
     * @param namespace the namespace for the schema
     * @return the source schema
     */
    private static org.apache.avro.Schema createSourceSchema(String namespace) {
        return SchemaBuilder.record(SOURCE_RECORD_NAME)
                .namespace(namespace)
                .fields()
                .name(FIELD_SOURCE_DB)
                .type()
                .nullable()
                .stringType()
                .noDefault()
                .name(FIELD_SOURCE_TABLE)
                .type()
                .nullable()
                .stringType()
                .noDefault()
                .endRecord();
    }

    /**
     * Builds the complete envelope schema.
     *
     * @param namespace the namespace for the schema
     * @param valueSchema the schema for before/after fields
     * @param sourceSchema the schema for source field
     * @return the complete envelope schema
     */
    private static org.apache.avro.Schema buildEnvelopeSchema(
            String namespace,
            org.apache.avro.Schema valueSchema,
            org.apache.avro.Schema sourceSchema) {

        // Create nullable value schema for before/after fields
        org.apache.avro.Schema nullableValueSchema = SchemaTypeConverter.makeNullable(valueSchema);

        return SchemaBuilder.record(ENVELOPE_RECORD_NAME)
                .namespace(namespace)
                .fields()
                // before field - nullable
                .name(FIELD_BEFORE)
                .type(nullableValueSchema)
                .withDefault(null)
                // after field - nullable
                .name(FIELD_AFTER)
                .type(nullableValueSchema)
                .withDefault(null)
                // op field - required string
                .name(FIELD_OP)
                .type()
                .stringType()
                .noDefault()
                // source field - required record
                .name(FIELD_SOURCE)
                .type(sourceSchema)
                .noDefault()
                .endRecord();
    }

    /**
     * Builds the namespace string from a TableId.
     *
     * @param tableId the table identifier
     * @return the namespace string
     */
    private static String buildNamespace(TableId tableId) {
        String schemaName = tableId.getSchemaName();
        String tableName = tableId.getTableName();

        if (schemaName != null && !schemaName.isEmpty()) {
            return SchemaTypeConverter.sanitizeName(schemaName)
                    + "."
                    + SchemaTypeConverter.sanitizeName(tableName);
        }
        return SchemaTypeConverter.sanitizeName(tableName);
    }

    /**
     * Gets the value schema from an envelope schema.
     *
     * @param envelopeSchema the envelope schema
     * @return the value schema (unwrapped from the nullable union)
     */
    public static org.apache.avro.Schema getValueSchema(org.apache.avro.Schema envelopeSchema) {
        org.apache.avro.Schema afterSchema = envelopeSchema.getField(FIELD_AFTER).schema();

        // The after field is a union [null, ValueSchema]
        if (afterSchema.getType() == org.apache.avro.Schema.Type.UNION) {
            for (org.apache.avro.Schema unionType : afterSchema.getTypes()) {
                if (unionType.getType() != org.apache.avro.Schema.Type.NULL) {
                    return unionType;
                }
            }
        }
        return afterSchema;
    }

    /**
     * Gets the source schema from an envelope schema.
     *
     * @param envelopeSchema the envelope schema
     * @return the source schema
     */
    public static org.apache.avro.Schema getSourceSchema(org.apache.avro.Schema envelopeSchema) {
        return envelopeSchema.getField(FIELD_SOURCE).schema();
    }
}
