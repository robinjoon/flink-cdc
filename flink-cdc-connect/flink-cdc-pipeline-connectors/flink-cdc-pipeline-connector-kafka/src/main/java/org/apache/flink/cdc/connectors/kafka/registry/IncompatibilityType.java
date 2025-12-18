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

/** Types of schema incompatibility between source and registry schemas. */
public enum IncompatibilityType {

    /** A required field in the registry schema is missing from the source schema. */
    MISSING_REQUIRED_FIELD("Missing required field"),

    /** Field type in source schema does not match the registry schema. */
    TYPE_MISMATCH("Type mismatch"),

    /** Field precision/scale in source may cause data loss when converted to registry schema. */
    PRECISION_LOSS("Potential precision loss"),

    /** Source schema contains fields not present in registry schema (strict mode). */
    EXTRA_FIELD_NOT_ALLOWED("Extra field not allowed in strict mode"),

    /** Schema not found in the registry for the given subject. */
    SCHEMA_NOT_FOUND("Schema not found in registry"),

    /** Actual data value does not conform to the schema type. */
    DATA_TYPE_MISMATCH("Data value does not match schema type"),

    /** Failed to connect to schema registry. */
    REGISTRY_CONNECTION_FAILED("Failed to connect to schema registry");

    private final String description;

    IncompatibilityType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    @Override
    public String toString() {
        return name() + ": " + description;
    }
}
