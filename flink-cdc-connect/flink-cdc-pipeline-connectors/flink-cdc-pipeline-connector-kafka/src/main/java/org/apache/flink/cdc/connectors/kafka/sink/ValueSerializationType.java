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

package org.apache.flink.cdc.connectors.kafka.sink;

import org.apache.flink.cdc.common.annotation.PublicEvolving;

/**
 * Enumeration of value serialization types supported by the Kafka sink.
 *
 * <p>This enum defines all available serialization formats for CDC events when writing to Kafka.
 */
@PublicEvolving
public enum ValueSerializationType {

    /** Debezium JSON format for CDC events. */
    DEBEZIUM_JSON("debezium-json"),

    /** Canal JSON format for CDC events. */
    CANAL_JSON("canal-json"),

    /** Apache Avro format with Schema Registry integration. */
    AVRO("avro");

    private final String value;

    ValueSerializationType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Checks if this type uses Schema Registry.
     *
     * @return true if Schema Registry is required
     */
    public boolean requiresSchemaRegistry() {
        return this == AVRO;
    }

    /**
     * Checks if this type is a JSON format.
     *
     * @return true if this is a JSON-based format
     */
    public boolean isJsonFormat() {
        return this == DEBEZIUM_JSON || this == CANAL_JSON;
    }

    public static ValueSerializationType fromValue(String value) {
        for (ValueSerializationType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException(
                "Unknown value serialization type: "
                        + value
                        + ". Supported values are: debezium-json, canal-json, avro");
    }

    @Override
    public String toString() {
        return value;
    }
}
