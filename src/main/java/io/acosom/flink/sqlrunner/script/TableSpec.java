/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.script;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Distilled view of a {@code CREATE TABLE} statement: which connector, which
 * Kafka topic, whether the topic should be auto-created, and the connector
 * properties needed to talk to the broker.
 *
 * <p>Constructed by {@link ScriptParser} as it walks the SQL statement list.
 * Consumed by topic provisioners that act on the {@code auto-create.*} hint
 * properties before the Flink job actually starts.</p>
 */
public final class TableSpec {

    private final String connector;
    private final String topicName;
    private final boolean autoCreateEnabled;
    private final Optional<Integer> autoCreatePartitions;
    private final Optional<Short> autoCreateReplicationFactor;
    private final Properties brokerProperties;
    private final Map<String, String> topicConfig;

    private TableSpec(Builder b) {
        this.connector = b.connector;
        this.topicName = b.topicName;
        this.autoCreateEnabled = b.autoCreateEnabled;
        this.autoCreatePartitions = b.autoCreatePartitions;
        this.autoCreateReplicationFactor = b.autoCreateReplicationFactor;
        this.brokerProperties = b.brokerProperties;
        this.topicConfig = Collections.unmodifiableMap(b.topicConfig);
    }

    public String getConnector() {
        return connector;
    }

    public String getTopicName() {
        return topicName;
    }

    public boolean isAutoCreateEnabled() {
        return autoCreateEnabled;
    }

    public Optional<Integer> getAutoCreatePartitions() {
        return autoCreatePartitions;
    }

    public Optional<Short> getAutoCreateReplicationFactor() {
        return autoCreateReplicationFactor;
    }

    public Properties getBrokerProperties() {
        return brokerProperties;
    }

    public Map<String, String> getTopicConfig() {
        return topicConfig;
    }

    static Builder builder() {
        return new Builder();
    }

    static final class Builder {
        private String connector;
        private String topicName;
        private boolean autoCreateEnabled = false;
        private Optional<Integer> autoCreatePartitions = Optional.empty();
        private Optional<Short> autoCreateReplicationFactor = Optional.empty();
        private final Properties brokerProperties = new Properties();
        private final Map<String, String> topicConfig = new HashMap<>();

        Builder connector(String v) { this.connector = v; return this; }
        Builder topicName(String v) { this.topicName = v; return this; }
        Builder autoCreateEnabled(boolean v) { this.autoCreateEnabled = v; return this; }
        Builder autoCreatePartitions(int v) { this.autoCreatePartitions = Optional.of(v); return this; }
        Builder autoCreateReplicationFactor(short v) { this.autoCreateReplicationFactor = Optional.of(v); return this; }
        Builder brokerProperty(String key, String value) { this.brokerProperties.put(key, value); return this; }
        Builder topicConfigEntry(String key, String value) { this.topicConfig.put(key, value); return this; }

        TableSpec build() {
            return new TableSpec(this);
        }
    }
}
