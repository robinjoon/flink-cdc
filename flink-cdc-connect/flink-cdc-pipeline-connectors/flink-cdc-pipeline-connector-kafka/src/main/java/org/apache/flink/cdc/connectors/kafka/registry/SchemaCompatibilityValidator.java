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

import org.apache.flink.cdc.common.annotation.PublicEvolving;
import org.apache.flink.cdc.common.event.TableId;

import org.apache.avro.LogicalType;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Validates compatibility between source schema and registry schema.
 *
 * <p>This validator checks if the source schema from CDC is compatible with the schema registered
 * in Schema Registry, based on the configured compatibility mode.
 */
@PublicEvolving
public class SchemaCompatibilityValidator implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SchemaCompatibilityValidator.class);

    private final SchemaCompatibilityMode mode;

    public SchemaCompatibilityValidator(SchemaCompatibilityMode mode) {
        this.mode = mode;
    }

    /**
     * Validates the compatibility between source and registry schemas.
     *
     * @param sourceSchema the schema derived from the CDC source
     * @param registrySchema the schema registered in Schema Registry
     * @param tableId the table identifier for error reporting
     * @return a list of validation errors (empty if compatible)
     */
    public List<String> validate(Schema sourceSchema, Schema registrySchema, TableId tableId) {
        List<String> errors = new ArrayList<>();

        if (mode == SchemaCompatibilityMode.NONE) {
            LOG.debug("Schema validation skipped for table {} (mode=NONE)", tableId);
            return errors;
        }

        LOG.debug("Validating schema compatibility for table {} with mode {}", tableId, mode);

        if (sourceSchema.getType() != Schema.Type.RECORD
                || registrySchema.getType() != Schema.Type.RECORD) {
            errors.add("Both schemas must be RECORD types");
            return errors;
        }

        validateFields(sourceSchema, registrySchema, errors);

        if (!errors.isEmpty()) {
            LOG.warn(
                    "Schema validation failed for table {} with {} errors", tableId, errors.size());
        }

        return errors;
    }

    private void validateFields(Schema sourceSchema, Schema registrySchema, List<String> errors) {
        Set<String> sourceFieldNames = new HashSet<>();
        for (Schema.Field field : sourceSchema.getFields()) {
            sourceFieldNames.add(field.name());
        }

        Set<String> registryFieldNames = new HashSet<>();
        for (Schema.Field field : registrySchema.getFields()) {
            registryFieldNames.add(field.name());
        }

        for (Schema.Field registryField : registrySchema.getFields()) {
            String fieldName = registryField.name();
            Schema.Field sourceField = sourceSchema.getField(fieldName);

            if (sourceField == null) {
                if (!hasDefaultValue(registryField)) {
                    if (mode == SchemaCompatibilityMode.STRICT
                            || mode == SchemaCompatibilityMode.FORWARD
                            || mode == SchemaCompatibilityMode.FULL) {
                        errors.add(
                                String.format(
                                        "[%s] Field '%s' is required in registry schema but missing in source (no default value)",
                                        IncompatibilityType.MISSING_REQUIRED_FIELD.name(),
                                        fieldName));
                    }
                }
                continue;
            }

            List<String> typeErrors =
                    validateTypeCompatibility(
                            sourceField.schema(), registryField.schema(), fieldName);
            errors.addAll(typeErrors);
        }

        if (mode == SchemaCompatibilityMode.STRICT) {
            for (String sourceFieldName : sourceFieldNames) {
                if (!registryFieldNames.contains(sourceFieldName)) {
                    errors.add(
                            String.format(
                                    "[%s] Field '%s' exists in source but not in registry schema",
                                    IncompatibilityType.EXTRA_FIELD_NOT_ALLOWED.name(),
                                    sourceFieldName));
                }
            }
        }
    }

    private List<String> validateTypeCompatibility(
            Schema sourceType, Schema registryType, String fieldName) {
        List<String> errors = new ArrayList<>();

        Schema sourceActual = unwrapNullable(sourceType);
        Schema registryActual = unwrapNullable(registryType);

        if (sourceActual == null || registryActual == null) {
            return errors;
        }

        if (sourceActual.getType() != registryActual.getType()) {
            if (!isTypePromotionAllowed(sourceActual, registryActual)) {
                errors.add(
                        String.format(
                                "[%s] Field '%s' type mismatch: source=%s, registry=%s",
                                IncompatibilityType.TYPE_MISMATCH.name(),
                                fieldName,
                                getTypeDescription(sourceActual),
                                getTypeDescription(registryActual)));
            }
            return errors;
        }

        validateLogicalTypeCompatibility(sourceActual, registryActual, fieldName, errors);

        if (sourceActual.getType() == Schema.Type.RECORD) {
            validateFields(sourceActual, registryActual, errors);
        } else if (sourceActual.getType() == Schema.Type.ARRAY) {
            List<String> elementErrors =
                    validateTypeCompatibility(
                            sourceActual.getElementType(),
                            registryActual.getElementType(),
                            fieldName + "[]");
            errors.addAll(elementErrors);
        } else if (sourceActual.getType() == Schema.Type.MAP) {
            List<String> valueErrors =
                    validateTypeCompatibility(
                            sourceActual.getValueType(),
                            registryActual.getValueType(),
                            fieldName + "[value]");
            errors.addAll(valueErrors);
        }

        return errors;
    }

    private void validateLogicalTypeCompatibility(
            Schema sourceSchema, Schema registrySchema, String fieldName, List<String> errors) {

        LogicalType sourceLogical = sourceSchema.getLogicalType();
        LogicalType registryLogical = registrySchema.getLogicalType();

        if (sourceLogical == null && registryLogical == null) {
            return;
        }

        if (sourceLogical == null || registryLogical == null) {
            if (registryLogical != null) {
                errors.add(
                        String.format(
                                "[%s] Field '%s' logical type mismatch: source has no logical type, registry expects %s",
                                IncompatibilityType.TYPE_MISMATCH.name(),
                                fieldName,
                                registryLogical.getName()));
            }
            return;
        }

        if (!sourceLogical.getName().equals(registryLogical.getName())) {
            errors.add(
                    String.format(
                            "[%s] Field '%s' logical type mismatch: source=%s, registry=%s",
                            IncompatibilityType.TYPE_MISMATCH.name(),
                            fieldName,
                            sourceLogical.getName(),
                            registryLogical.getName()));
            return;
        }

        if ("decimal".equals(sourceLogical.getName())) {
            validateDecimalPrecision(sourceSchema, registrySchema, fieldName, errors);
        }
    }

    private void validateDecimalPrecision(
            Schema sourceSchema, Schema registrySchema, String fieldName, List<String> errors) {

        Object sourcePrecisionObj = sourceSchema.getObjectProp("precision");
        Object sourceScaleObj = sourceSchema.getObjectProp("scale");
        Object registryPrecisionObj = registrySchema.getObjectProp("precision");
        Object registryScaleObj = registrySchema.getObjectProp("scale");

        int sourcePrecision =
                sourcePrecisionObj != null ? ((Number) sourcePrecisionObj).intValue() : 0;
        int sourceScale = sourceScaleObj != null ? ((Number) sourceScaleObj).intValue() : 0;
        int registryPrecision =
                registryPrecisionObj != null ? ((Number) registryPrecisionObj).intValue() : 0;
        int registryScale = registryScaleObj != null ? ((Number) registryScaleObj).intValue() : 0;

        if (sourcePrecision > registryPrecision || sourceScale > registryScale) {
            errors.add(
                    String.format(
                            "[%s] Field '%s' decimal precision/scale may cause data loss: "
                                    + "source=DECIMAL(%d,%d), registry=DECIMAL(%d,%d)",
                            IncompatibilityType.PRECISION_LOSS.name(),
                            fieldName,
                            sourcePrecision,
                            sourceScale,
                            registryPrecision,
                            registryScale));
        }
    }

    private boolean hasDefaultValue(Schema.Field field) {
        return field.hasDefaultValue();
    }

    private Schema unwrapNullable(Schema schema) {
        if (schema.getType() == Schema.Type.UNION) {
            List<Schema> types = schema.getTypes();
            for (Schema type : types) {
                if (type.getType() != Schema.Type.NULL) {
                    return type;
                }
            }
            return null;
        }
        return schema;
    }

    private boolean isTypePromotionAllowed(Schema sourceType, Schema registryType) {
        if (sourceType.getType() == Schema.Type.INT && registryType.getType() == Schema.Type.LONG) {
            return true;
        }
        if (sourceType.getType() == Schema.Type.FLOAT
                && registryType.getType() == Schema.Type.DOUBLE) {
            return true;
        }
        if (sourceType.getType() == Schema.Type.STRING
                && registryType.getType() == Schema.Type.BYTES) {
            return true;
        }
        return false;
    }

    private String getTypeDescription(Schema schema) {
        LogicalType logicalType = schema.getLogicalType();
        if (logicalType != null) {
            if ("decimal".equals(logicalType.getName())) {
                Object precision = schema.getObjectProp("precision");
                Object scale = schema.getObjectProp("scale");
                return String.format("decimal(%s,%s)", precision, scale);
            }
            return logicalType.getName();
        }
        return schema.getType().getName().toLowerCase();
    }

    /** Gets the compatibility mode used by this validator. */
    public SchemaCompatibilityMode getMode() {
        return mode;
    }
}
