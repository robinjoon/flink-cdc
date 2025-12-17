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

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.connectors.kafka.avro.AvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.avro.DebeziumAvroSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.json.canal.CanalJsonSerializationSchema;
import org.apache.flink.cdc.connectors.kafka.json.debezium.DebeziumJsonSerializationSchema;

/**
 * Type of {@link SerializationSchema} to serialize {@link Event} for Kafka.
 *
 * <p>This enum extends the original JSON-only formats to include Avro-based serialization with
 * Schema Registry support.
 */
public enum ValueSerializationType {

    /** Use {@link DebeziumJsonSerializationSchema} to serialize. */
    DEBEZIUM_JSON("debezium-json"),

    /** Use {@link CanalJsonSerializationSchema} to serialize. */
    CANAL_JSON("canal-json"),

    /** Use {@link AvroSerializationSchema} to serialize with Schema Registry. */
    AVRO("avro"),

    /** Use {@link DebeziumAvroSerializationSchema} to serialize in Debezium envelope format. */
    DEBEZIUM_AVRO("debezium-avro");

    private final String value;

    ValueSerializationType(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }

    /**
     * Check if this serialization type requires Schema Registry.
     *
     * @return true if Schema Registry is required
     */
    public boolean requiresSchemaRegistry() {
        return this == AVRO || this == DEBEZIUM_AVRO;
    }

    /**
     * Check if this is an Avro-based serialization type.
     *
     * @return true if Avro-based
     */
    public boolean isAvro() {
        return this == AVRO || this == DEBEZIUM_AVRO;
    }
}
