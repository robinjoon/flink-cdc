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

import org.apache.flink.cdc.connectors.kafka.json.JsonSerializationType;

/** Value serialization format for Kafka sink. */
public enum ValueFormat {

    /** Debezium JSON format. */
    DEBEZIUM_JSON("debezium-json"),

    /** Canal JSON format. */
    CANAL_JSON("canal-json"),

    /** Avro format with Schema Registry (record only). */
    AVRO("avro"),

    /** Debezium Avro format with Schema Registry (envelope with before/after/op/source). */
    DEBEZIUM_AVRO("debezium-avro");

    private final String value;

    ValueFormat(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }

    /** Check if this format is a JSON format. */
    public boolean isJsonFormat() {
        return this == DEBEZIUM_JSON || this == CANAL_JSON;
    }

    /** Check if this format is Avro (simple record). */
    public boolean isAvroFormat() {
        return this == AVRO;
    }

    /** Check if this format is Debezium Avro (envelope). */
    public boolean isDebeziumAvroFormat() {
        return this == DEBEZIUM_AVRO;
    }

    /** Check if this format requires Schema Registry. */
    public boolean requiresSchemaRegistry() {
        return this == AVRO || this == DEBEZIUM_AVRO;
    }

    /** Convert to JsonSerializationType if applicable. */
    public JsonSerializationType toJsonSerializationType() {
        switch (this) {
            case DEBEZIUM_JSON:
                return JsonSerializationType.DEBEZIUM_JSON;
            case CANAL_JSON:
                return JsonSerializationType.CANAL_JSON;
            default:
                throw new IllegalStateException(
                        "Cannot convert " + this + " to JsonSerializationType");
        }
    }
}
