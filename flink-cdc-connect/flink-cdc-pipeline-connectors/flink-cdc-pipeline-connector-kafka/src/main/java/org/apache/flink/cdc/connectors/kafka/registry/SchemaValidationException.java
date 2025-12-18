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

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;

/** Exception thrown when schema validation fails. */
public class SchemaValidationException extends SchemaRegistryException {

    private static final long serialVersionUID = 1L;

    private final TableId tableId;
    private final String registrySubject;
    private final List<String> validationErrors;

    public SchemaValidationException(
            TableId tableId, String registrySubject, List<String> validationErrors) {
        super(buildMessage(tableId, registrySubject, validationErrors));
        this.tableId = tableId;
        this.registrySubject = registrySubject;
        this.validationErrors = validationErrors;
    }

    public SchemaValidationException(
            TableId tableId, String registrySubject, String error, @Nullable Throwable cause) {
        super(buildMessage(tableId, registrySubject, Collections.singletonList(error)), cause);
        this.tableId = tableId;
        this.registrySubject = registrySubject;
        this.validationErrors = Collections.singletonList(error);
    }

    public TableId getTableId() {
        return tableId;
    }

    public String getRegistrySubject() {
        return registrySubject;
    }

    public List<String> getValidationErrors() {
        return validationErrors;
    }

    private static String buildMessage(
            TableId tableId, String registrySubject, List<String> errors) {
        StringBuilder sb = new StringBuilder();
        sb.append("Schema validation failed for table '")
                .append(tableId)
                .append("' (subject: ")
                .append(registrySubject)
                .append(")");
        if (!errors.isEmpty()) {
            sb.append(":\n");
            for (int i = 0; i < errors.size(); i++) {
                sb.append("  ").append(i + 1).append(". ").append(errors.get(i));
                if (i < errors.size() - 1) {
                    sb.append("\n");
                }
            }
        }
        return sb.toString();
    }
}
