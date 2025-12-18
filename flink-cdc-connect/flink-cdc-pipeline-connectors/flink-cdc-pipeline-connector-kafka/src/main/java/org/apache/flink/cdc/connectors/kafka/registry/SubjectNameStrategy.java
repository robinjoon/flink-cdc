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

/**
 * Strategy for determining the subject name in Schema Registry.
 *
 * <p>The subject name is used to identify schemas in the registry. Different strategies are
 * available based on how you want to organize your schemas.
 */
@PublicEvolving
public enum SubjectNameStrategy {

    /**
     * Uses topic name as the subject. Subject format: {topic}-value or {topic}-key
     *
     * <p>Example: For topic "mydb.users", subject would be "mydb.users-value"
     */
    TOPIC_NAME("topic-name") {
        @Override
        public String getSubject(String topic, TableId tableId, boolean isKey) {
            return topic + (isKey ? "-key" : "-value");
        }
    },

    /**
     * Uses record name (table identifier) as the subject. Subject format:
     * {namespace}.{schema}.{table}-value or {namespace}.{schema}.{table}-key
     *
     * <p>Example: For table "mydb.public.users", subject would be "mydb.public.users-value"
     */
    RECORD_NAME("record-name") {
        @Override
        public String getSubject(String topic, TableId tableId, boolean isKey) {
            return tableId.toString() + (isKey ? "-key" : "-value");
        }
    },

    /**
     * Uses combination of topic and record name. Subject format: {topic}-{record_name}-value
     *
     * <p>Example: For topic "cdc-events" and table "mydb.users", subject would be
     * "cdc-events-mydb.users-value"
     */
    TOPIC_RECORD_NAME("topic-record-name") {
        @Override
        public String getSubject(String topic, TableId tableId, boolean isKey) {
            return topic + "-" + tableId.toString() + (isKey ? "-key" : "-value");
        }
    };

    private final String value;

    SubjectNameStrategy(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Generates the subject name based on the strategy.
     *
     * @param topic the Kafka topic name
     * @param tableId the table identifier
     * @param isKey true for key schema, false for value schema
     * @return the subject name for Schema Registry
     */
    public abstract String getSubject(String topic, TableId tableId, boolean isKey);

    /**
     * Convenience method to get subject for value schema.
     *
     * @param topic the Kafka topic name
     * @param tableId the table identifier
     * @return the subject name for value schema
     */
    public String getValueSubject(String topic, TableId tableId) {
        return getSubject(topic, tableId, false);
    }

    /**
     * Convenience method to get subject for key schema.
     *
     * @param topic the Kafka topic name
     * @param tableId the table identifier
     * @return the subject name for key schema
     */
    public String getKeySubject(String topic, TableId tableId) {
        return getSubject(topic, tableId, true);
    }

    public static SubjectNameStrategy fromValue(String value) {
        for (SubjectNameStrategy strategy : values()) {
            if (strategy.value.equalsIgnoreCase(value)) {
                return strategy;
            }
        }
        throw new IllegalArgumentException(
                "Unknown subject name strategy: "
                        + value
                        + ". Supported values are: topic-name, record-name, topic-record-name");
    }

    @Override
    public String toString() {
        return value;
    }
}
