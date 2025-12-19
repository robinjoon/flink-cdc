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

/**
 * Avro encoding format for serialization.
 *
 * <p>Determines how Avro records are encoded when written to Kafka.
 */
@PublicEvolving
public enum AvroEncoding {

    /**
     * Binary encoding (default).
     *
     * <p>Uses Avro's compact binary format with Schema Registry wire format (magic byte + schema ID
     * prefix). Most efficient for production use.
     */
    BINARY("binary"),

    /**
     * JSON encoding.
     *
     * <p>Uses Avro's JSON encoding format. Human-readable but larger message size. Does NOT include
     * Schema Registry wire format prefix. Useful for debugging and when consumers expect plain
     * JSON.
     */
    JSON("json");

    private final String value;

    AvroEncoding(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return value;
    }

    /** Check if this encoding includes Schema Registry wire format (magic byte + schema ID). */
    public boolean includesSchemaRegistryPrefix() {
        return this == BINARY;
    }
}
