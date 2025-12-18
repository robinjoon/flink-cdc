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

package org.apache.flink.cdc.connectors.kafka.registry;

import org.apache.flink.cdc.common.event.TableId;

import org.apache.avro.Schema;

import javax.annotation.Nullable;

import java.util.List;

/**
 * Exception thrown when source schema is incompatible with the schema registered in Schema
 * Registry. This exception will cause the pipeline to terminate immediately.
 */
public class SchemaIncompatibleException extends SchemaValidationException {

    private static final long serialVersionUID = 1L;

    @Nullable private final Schema sourceSchema;
    @Nullable private final Schema registrySchema;
    private final IncompatibilityType incompatibilityType;

    public SchemaIncompatibleException(
            TableId tableId,
            String registrySubject,
            IncompatibilityType incompatibilityType,
            String errorMessage) {
        super(tableId, registrySubject, formatError(incompatibilityType, errorMessage), null);
        this.sourceSchema = null;
        this.registrySchema = null;
        this.incompatibilityType = incompatibilityType;
    }

    public SchemaIncompatibleException(
            TableId tableId,
            String registrySubject,
            @Nullable Schema sourceSchema,
            @Nullable Schema registrySchema,
            List<String> validationErrors) {
        super(tableId, registrySubject, validationErrors);
        this.sourceSchema = sourceSchema;
        this.registrySchema = registrySchema;
        this.incompatibilityType = IncompatibilityType.TYPE_MISMATCH;
    }

    public SchemaIncompatibleException(
            TableId tableId,
            String registrySubject,
            IncompatibilityType incompatibilityType,
            String errorMessage,
            Throwable cause) {
        super(tableId, registrySubject, formatError(incompatibilityType, errorMessage), cause);
        this.sourceSchema = null;
        this.registrySchema = null;
        this.incompatibilityType = incompatibilityType;
    }

    @Nullable
    public Schema getSourceSchema() {
        return sourceSchema;
    }

    @Nullable
    public Schema getRegistrySchema() {
        return registrySchema;
    }

    public IncompatibilityType getIncompatibilityType() {
        return incompatibilityType;
    }

    private static String formatError(IncompatibilityType type, String message) {
        return "[" + type.name() + "] " + message;
    }

    /** Generates a detailed error report for logging and debugging. */
    public String getDetailedReport(String registryUrl) {
        StringBuilder sb = new StringBuilder();
        sb.append("\n");
        sb.append(
                "================================================================================\n");
        sb.append("SCHEMA VALIDATION FAILED - PIPELINE TERMINATED\n");
        sb.append(
                "================================================================================\n");
        sb.append("Table: ").append(getTableId()).append("\n");
        sb.append("Subject: ").append(getRegistrySubject()).append("\n");
        sb.append("Registry URL: ").append(registryUrl).append("\n");
        sb.append("Incompatibility Type: ").append(incompatibilityType).append("\n");
        sb.append("\n");

        sb.append("Validation Errors:\n");
        List<String> errors = getValidationErrors();
        for (int i = 0; i < errors.size(); i++) {
            sb.append("  ").append(i + 1).append(". ").append(errors.get(i)).append("\n");
        }

        if (sourceSchema != null) {
            sb.append("\nSource Schema:\n");
            sb.append(sourceSchema.toString(true)).append("\n");
        }

        if (registrySchema != null) {
            sb.append("\nRegistry Schema:\n");
            sb.append(registrySchema.toString(true)).append("\n");
        }

        sb.append("\nResolution:\n");
        sb.append("  - Update the source schema to match the registry schema, OR\n");
        sb.append("  - Update the registry schema to accommodate the source data\n");
        sb.append(
                "================================================================================\n");

        return sb.toString();
    }
}
