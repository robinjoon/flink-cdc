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

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaMetadata;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.Collection;
import java.util.Optional;

/**
 * A wrapper around Confluent Schema Registry client providing simplified API for CDC pipeline
 * usage.
 *
 * <p>This client handles schema registration, retrieval, and caching operations with Schema
 * Registry.
 */
@PublicEvolving
public class SchemaRegistryClient implements Closeable, Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SchemaRegistryClient.class);
    private static final int DEFAULT_CACHE_CAPACITY = 1000;
    private static final int SCHEMA_NOT_FOUND_ERROR_CODE = 40401;

    private final SchemaRegistryConfig config;
    private transient CachedSchemaRegistryClient client;

    public SchemaRegistryClient(SchemaRegistryConfig config) {
        this.config = config;
    }

    /** Initializes the underlying Schema Registry client. Must be called before any operations. */
    public void open() {
        if (client == null) {
            LOG.info("Initializing Schema Registry client for URL: {}", config.getUrl());
            client =
                    new CachedSchemaRegistryClient(
                            config.getUrl(), DEFAULT_CACHE_CAPACITY, config.toClientConfig());
        }
    }

    /**
     * Checks if the connection to Schema Registry is valid.
     *
     * @return true if connected, false otherwise
     */
    public boolean isConnected() {
        try {
            open();
            client.getAllSubjects();
            return true;
        } catch (Exception e) {
            LOG.warn("Failed to connect to Schema Registry: {}", e.getMessage());
            return false;
        }
    }

    /**
     * Gets the URL of the Schema Registry.
     *
     * @return the registry URL
     */
    public String getUrl() {
        return config.getUrl();
    }

    /**
     * Gets the latest schema for a subject.
     *
     * @param subject the subject name
     * @return the latest schema, or empty if not found
     */
    public Optional<Schema> getLatestSchema(String subject) {
        try {
            open();
            SchemaMetadata metadata = client.getLatestSchemaMetadata(subject);
            Schema schema = new Schema.Parser().parse(metadata.getSchema());
            LOG.debug(
                    "Retrieved schema for subject '{}': version {}",
                    subject,
                    metadata.getVersion());
            return Optional.of(schema);
        } catch (RestClientException e) {
            if (e.getErrorCode() == SCHEMA_NOT_FOUND_ERROR_CODE) {
                LOG.debug("Schema not found for subject: {}", subject);
                return Optional.empty();
            }
            throw new SchemaRegistryException("Failed to get schema for subject: " + subject, e);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while getting schema for subject: " + subject, e);
        }
    }

    /**
     * Gets schema metadata for a subject.
     *
     * @param subject the subject name
     * @return the schema metadata, or empty if not found
     */
    public Optional<SchemaMetadata> getLatestSchemaMetadata(String subject) {
        try {
            open();
            SchemaMetadata metadata = client.getLatestSchemaMetadata(subject);
            return Optional.of(metadata);
        } catch (RestClientException e) {
            if (e.getErrorCode() == SCHEMA_NOT_FOUND_ERROR_CODE) {
                return Optional.empty();
            }
            throw new SchemaRegistryException(
                    "Failed to get schema metadata for subject: " + subject, e);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while getting schema metadata for subject: " + subject, e);
        }
    }

    /**
     * Gets a schema by its ID.
     *
     * @param schemaId the schema ID
     * @return the schema
     */
    public Schema getSchemaById(int schemaId) {
        try {
            open();
            org.apache.avro.Schema schema = client.getById(schemaId);
            return schema;
        } catch (RestClientException e) {
            throw new SchemaRegistryException("Failed to get schema by ID: " + schemaId, e);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while getting schema by ID: " + schemaId, e);
        }
    }

    /**
     * Gets a schema by its ID, returning empty if not found.
     *
     * @param schemaId the schema ID
     * @return the schema, or empty if not found
     */
    public Optional<Schema> getSchemaByIdIfExists(int schemaId) {
        try {
            return Optional.of(getSchemaById(schemaId));
        } catch (SchemaRegistryException e) {
            return Optional.empty();
        }
    }

    /**
     * Registers a schema for a subject.
     *
     * @param subject the subject name
     * @param schema the schema to register
     * @return the schema ID
     */
    public int registerSchema(String subject, Schema schema) {
        try {
            open();
            int id = client.register(subject, schema);
            LOG.info("Registered schema for subject '{}' with ID: {}", subject, id);
            return id;
        } catch (RestClientException e) {
            throw new SchemaRegistryException(
                    "Failed to register schema for subject: " + subject, e);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while registering schema for subject: " + subject, e);
        }
    }

    /**
     * Gets or registers a schema for a subject.
     *
     * @param subject the subject name
     * @param schema the schema to register if not exists
     * @return the schema ID
     */
    public int getOrRegisterSchema(String subject, Schema schema) {
        try {
            open();
            int id = client.getId(subject, schema);
            LOG.debug("Found existing schema for subject '{}' with ID: {}", subject, id);
            return id;
        } catch (RestClientException e) {
            // Schema not found, try to register
            return registerSchema(subject, schema);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while getting/registering schema for subject: " + subject, e);
        }
    }

    /**
     * Gets the schema ID for an existing schema.
     *
     * @param subject the subject name
     * @param schema the schema to look up
     * @return the schema ID, or empty if not found
     */
    public Optional<Integer> getSchemaId(String subject, Schema schema) {
        try {
            open();
            int id = client.getId(subject, schema);
            return Optional.of(id);
        } catch (RestClientException e) {
            if (e.getErrorCode() == SCHEMA_NOT_FOUND_ERROR_CODE) {
                return Optional.empty();
            }
            throw new SchemaRegistryException("Failed to get schema ID for subject: " + subject, e);
        } catch (IOException e) {
            throw new SchemaRegistryException(
                    "IO error while getting schema ID for subject: " + subject, e);
        }
    }

    /**
     * Checks if a subject exists in the registry.
     *
     * @param subject the subject name
     * @return true if the subject exists
     */
    public boolean subjectExists(String subject) {
        try {
            open();
            Collection<String> subjects = client.getAllSubjects();
            return subjects.contains(subject);
        } catch (RestClientException | IOException e) {
            throw new SchemaRegistryException("Failed to check if subject exists: " + subject, e);
        }
    }

    /**
     * Gets all versions of a schema for a subject.
     *
     * @param subject the subject name
     * @return list of version numbers
     */
    public java.util.List<Integer> getAllVersions(String subject) {
        try {
            open();
            return client.getAllVersions(subject);
        } catch (RestClientException | IOException e) {
            throw new SchemaRegistryException(
                    "Failed to get all versions for subject: " + subject, e);
        }
    }

    /**
     * Gets the subject name using the configured strategy.
     *
     * @param topic the Kafka topic
     * @param tableId the table identifier
     * @param isKey true for key schema, false for value schema
     * @return the subject name
     */
    public String getSubject(String topic, TableId tableId, boolean isKey) {
        return config.getSubjectNameStrategy().getSubject(topic, tableId, isKey);
    }

    /**
     * Gets the value subject name using the configured strategy.
     *
     * @param topic the Kafka topic
     * @param tableId the table identifier
     * @return the value subject name
     */
    public String getValueSubject(String topic, TableId tableId) {
        return getSubject(topic, tableId, false);
    }

    /**
     * Gets the key subject name using the configured strategy.
     *
     * @param topic the Kafka topic
     * @param tableId the table identifier
     * @return the key subject name
     */
    public String getKeySubject(String topic, TableId tableId) {
        return getSubject(topic, tableId, true);
    }

    /**
     * Gets the compatibility mode from config.
     *
     * @return the compatibility mode
     */
    public SchemaCompatibilityMode getCompatibilityMode() {
        return config.getCompatibilityMode();
    }

    /**
     * Checks if auto-registration is enabled.
     *
     * @return true if auto-registration is enabled
     */
    public boolean isAutoRegisterEnabled() {
        return config.isAutoRegisterSchema();
    }

    /**
     * Gets the underlying config.
     *
     * @return the schema registry config
     */
    public SchemaRegistryConfig getConfig() {
        return config;
    }

    @Override
    public void close() {
        // CachedSchemaRegistryClient doesn't have explicit close, but we clear the reference
        client = null;
        LOG.debug("Closed Schema Registry client");
    }
}
