/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.kafka;

import io.acosom.flink.sqlrunner.script.TableSpec;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;

/**
 * Creates Kafka topics declared in CREATE TABLE statements via the
 * {@code auto-create.*} hint options. Idempotent — if the topic already
 * exists, it is left untouched.
 *
 * <p>Only acts on Kafka-family connectors and only when {@code auto-create.enable}
 * is set to {@code true}. Everything else is a no-op.</p>
 */
public final class TopicProvisioner {

    private static final Logger LOG = LoggerFactory.getLogger(TopicProvisioner.class);

    private static final Set<String> KAFKA_CONNECTORS = Set.of(
            "kafka", "kafka-safe",
            "upsert-kafka", "upsert-kafka-safe", "upsert-kafka-selective");

    public void provision(TableSpec spec) throws Exception {
        if (!KAFKA_CONNECTORS.contains(spec.getConnector()) || !spec.isAutoCreateEnabled()) {
            return;
        }

        String topicName = spec.getTopicName();
        if (topicName == null) {
            throw new IllegalStateException("auto-create.enable=true but no 'topic' option set");
        }

        try (AdminClient admin = AdminClient.create(spec.getBrokerProperties())) {
            Set<String> existing = admin.listTopics().names().get();
            if (existing.contains(topicName)) {
                LOG.info("Topic '{}' already exists; skipping creation.", topicName);
                return;
            }

            int partitions = spec.getAutoCreatePartitions().orElseThrow(
                    () -> new IllegalStateException("auto-create.partitions is required when auto-creating " + topicName));
            short rf = spec.getAutoCreateReplicationFactor().orElseThrow(
                    () -> new IllegalStateException("auto-create.replication-factor is required when auto-creating " + topicName));

            LOG.info("Creating topic '{}' (partitions={}, replicationFactor={})", topicName, partitions, rf);
            NewTopic newTopic = new NewTopic(topicName, partitions, rf).configs(spec.getTopicConfig());
            admin.createTopics(List.of(newTopic)).values().get(topicName).get();
        }
    }
}
