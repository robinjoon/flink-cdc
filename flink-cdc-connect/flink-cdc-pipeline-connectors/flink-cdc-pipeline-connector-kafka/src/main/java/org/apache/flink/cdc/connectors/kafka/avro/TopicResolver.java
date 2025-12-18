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

import org.apache.flink.cdc.common.event.TableId;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * Serializable topic resolver that determines the Kafka topic for a given table.
 *
 * <p>This class is serializable so it can be used in Flink's distributed environment.
 */
public class TopicResolver implements Function<TableId, String>, Serializable {

    private static final long serialVersionUID = 1L;

    private final String fixedTopic;
    private final Map<String, String> tableMappings;

    private TopicResolver(String fixedTopic, Map<String, String> tableMappings) {
        this.fixedTopic = fixedTopic;
        this.tableMappings = tableMappings;
    }

    @Override
    public String apply(TableId tableId) {
        if (fixedTopic != null && !fixedTopic.isEmpty()) {
            return fixedTopic;
        }

        if (tableMappings != null && !tableMappings.isEmpty()) {
            return tableMappings.getOrDefault(tableId.toString(), tableId.toString());
        }

        return tableId.toString();
    }

    /** Creates a resolver that always returns the fixed topic. */
    public static TopicResolver fixedTopic(String topic) {
        return new TopicResolver(topic, null);
    }

    /** Creates a resolver that uses table mappings. */
    public static TopicResolver withMappings(Map<String, String> mappings) {
        return new TopicResolver(null, new HashMap<>(mappings));
    }

    /** Creates a resolver that uses table ID as topic name. */
    public static TopicResolver tableIdAsTopic() {
        return new TopicResolver(null, null);
    }

    /**
     * Creates an appropriate topic resolver based on configuration.
     *
     * @param topic Fixed topic name (can be null)
     * @param tableMapping Table to topic mapping string (can be null)
     * @param tableMappingDelimiter Delimiter for multiple mappings
     * @param selectorTopicDelimiter Delimiter between table selector and topic
     * @return TopicResolver instance
     */
    public static TopicResolver create(
            String topic,
            String tableMapping,
            String tableMappingDelimiter,
            String selectorTopicDelimiter) {
        if (topic != null && !topic.isEmpty()) {
            return fixedTopic(topic);
        }

        if (tableMapping != null && !tableMapping.isEmpty()) {
            Map<String, String> mappings = new HashMap<>();
            for (String mapping : tableMapping.split(tableMappingDelimiter)) {
                String[] parts = mapping.split(selectorTopicDelimiter, 2);
                if (parts.length == 2) {
                    mappings.put(parts[0].trim(), parts[1].trim());
                }
            }
            return withMappings(mappings);
        }

        return tableIdAsTopic();
    }
}
