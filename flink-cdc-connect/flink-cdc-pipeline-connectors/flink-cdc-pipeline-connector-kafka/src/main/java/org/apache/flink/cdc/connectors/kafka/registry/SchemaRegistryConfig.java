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
import org.apache.flink.cdc.common.utils.Preconditions;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Configuration for connecting to Schema Registry. */
@PublicEvolving
public class SchemaRegistryConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String url;
    @Nullable private final String username;
    @Nullable private final String password;
    private final SubjectNameStrategy subjectNameStrategy;
    private final SchemaCompatibilityMode compatibilityMode;
    private final boolean autoRegisterSchema;
    private final Map<String, String> additionalProperties;

    private SchemaRegistryConfig(
            String url,
            @Nullable String username,
            @Nullable String password,
            SubjectNameStrategy subjectNameStrategy,
            SchemaCompatibilityMode compatibilityMode,
            boolean autoRegisterSchema,
            Map<String, String> additionalProperties) {
        this.url = Preconditions.checkNotNull(url, "Schema Registry URL cannot be null");
        this.username = username;
        this.password = password;
        this.subjectNameStrategy = subjectNameStrategy;
        this.compatibilityMode = compatibilityMode;
        this.autoRegisterSchema = autoRegisterSchema;
        this.additionalProperties = new HashMap<>(additionalProperties);
    }

    public String getUrl() {
        return url;
    }

    @Nullable
    public String getUsername() {
        return username;
    }

    @Nullable
    public String getPassword() {
        return password;
    }

    public boolean hasAuthentication() {
        return username != null && password != null;
    }

    public SubjectNameStrategy getSubjectNameStrategy() {
        return subjectNameStrategy;
    }

    public SchemaCompatibilityMode getCompatibilityMode() {
        return compatibilityMode;
    }

    public boolean isAutoRegisterSchema() {
        return autoRegisterSchema;
    }

    public Map<String, String> getAdditionalProperties() {
        return additionalProperties;
    }

    /** Converts this config to a properties map suitable for Schema Registry client. */
    public Map<String, Object> toClientConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", url);

        if (hasAuthentication()) {
            config.put("basic.auth.credentials.source", "USER_INFO");
            config.put("basic.auth.user.info", username + ":" + password);
        }

        // Add any additional properties
        config.putAll(additionalProperties);

        return config;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SchemaRegistryConfig that = (SchemaRegistryConfig) o;
        return autoRegisterSchema == that.autoRegisterSchema
                && Objects.equals(url, that.url)
                && Objects.equals(username, that.username)
                && Objects.equals(password, that.password)
                && subjectNameStrategy == that.subjectNameStrategy
                && compatibilityMode == that.compatibilityMode
                && Objects.equals(additionalProperties, that.additionalProperties);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                url,
                username,
                password,
                subjectNameStrategy,
                compatibilityMode,
                autoRegisterSchema,
                additionalProperties);
    }

    @Override
    public String toString() {
        return "SchemaRegistryConfig{"
                + "url='"
                + url
                + '\''
                + ", username='"
                + (username != null ? "***" : "null")
                + '\''
                + ", subjectNameStrategy="
                + subjectNameStrategy
                + ", compatibilityMode="
                + compatibilityMode
                + ", autoRegisterSchema="
                + autoRegisterSchema
                + '}';
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Builder for {@link SchemaRegistryConfig}. */
    public static class Builder {
        private String url;
        private String username;
        private String password;
        private SubjectNameStrategy subjectNameStrategy = SubjectNameStrategy.TOPIC_NAME;
        private SchemaCompatibilityMode compatibilityMode = SchemaCompatibilityMode.STRICT;
        private boolean autoRegisterSchema = false;
        private final Map<String, String> additionalProperties = new HashMap<>();

        public Builder url(String url) {
            this.url = url;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder auth(String auth) {
            if (auth != null && auth.contains(":")) {
                String[] parts = auth.split(":", 2);
                this.username = parts[0];
                this.password = parts[1];
            }
            return this;
        }

        public Builder subjectNameStrategy(SubjectNameStrategy strategy) {
            this.subjectNameStrategy = strategy;
            return this;
        }

        public Builder subjectNameStrategy(String strategy) {
            this.subjectNameStrategy = SubjectNameStrategy.fromValue(strategy);
            return this;
        }

        public Builder compatibilityMode(SchemaCompatibilityMode mode) {
            this.compatibilityMode = mode;
            return this;
        }

        public Builder compatibilityMode(String mode) {
            this.compatibilityMode = SchemaCompatibilityMode.fromValue(mode);
            return this;
        }

        public Builder autoRegisterSchema(boolean autoRegister) {
            this.autoRegisterSchema = autoRegister;
            return this;
        }

        public Builder property(String key, String value) {
            this.additionalProperties.put(key, value);
            return this;
        }

        public Builder properties(Map<String, String> properties) {
            this.additionalProperties.putAll(properties);
            return this;
        }

        public SchemaRegistryConfig build() {
            return new SchemaRegistryConfig(
                    url,
                    username,
                    password,
                    subjectNameStrategy,
                    compatibilityMode,
                    autoRegisterSchema,
                    additionalProperties);
        }
    }
}
