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

/**
 * Schema compatibility mode for validating source schema against registry schema.
 *
 * <p>This determines how strictly the source schema must match the schema registered in Schema
 * Registry.
 */
@PublicEvolving
public enum SchemaCompatibilityMode {

    /**
     * Source schema and registry schema must match exactly. No additional or missing fields
     * allowed.
     */
    STRICT("strict"),

    /**
     * Forward compatibility: Source schema can have fewer fields than registry schema. Missing
     * fields in source must have default values in registry schema.
     */
    FORWARD("forward"),

    /**
     * Backward compatibility: Source schema can have more fields than registry schema. Additional
     * fields in source will be ignored during serialization.
     */
    BACKWARD("backward"),

    /** Full compatibility: Combination of forward and backward compatibility. */
    FULL("full"),

    /** No schema validation performed. Use with caution. */
    NONE("none");

    private final String value;

    SchemaCompatibilityMode(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static SchemaCompatibilityMode fromValue(String value) {
        for (SchemaCompatibilityMode mode : values()) {
            if (mode.value.equalsIgnoreCase(value)) {
                return mode;
            }
        }
        throw new IllegalArgumentException(
                "Unknown schema compatibility mode: "
                        + value
                        + ". Supported values are: strict, forward, backward, full, none");
    }

    @Override
    public String toString() {
        return value;
    }
}
