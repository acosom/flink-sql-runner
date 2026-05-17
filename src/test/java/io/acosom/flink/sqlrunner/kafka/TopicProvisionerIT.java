/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.kafka;

import io.acosom.flink.sqlrunner.script.Script;
import io.acosom.flink.sqlrunner.script.ScriptParser;
import io.acosom.flink.sqlrunner.script.TableSpec;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end Kafka test: parse a real {@code CREATE TABLE} with
 * {@code auto-create.*} hints via {@link ScriptParser}, hand the resulting
 * {@link TableSpec} to {@link TopicProvisioner}, and verify the topic actually
 * lands on a live broker with the right partitions, replication factor, and
 * topic-level config.
 */
@Testcontainers
class TopicProvisionerIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.8.0"));

    @Test
    void createsTopicWithDeclaredPartitionsReplicationAndConfig() throws Exception {
        String topic = "auto-created-topic";
        TableSpec spec = parseSpec(
                "CREATE TABLE t (id BIGINT) WITH ("
                        + "  'connector' = 'kafka',"
                        + "  'topic' = '" + topic + "',"
                        + "  'properties.bootstrap.servers' = '" + KAFKA.getBootstrapServers() + "',"
                        + "  'auto-create.enable' = 'true',"
                        + "  'auto-create.partitions' = '3',"
                        + "  'auto-create.replication-factor' = '1',"
                        + "  'auto-create.config.cleanup.policy' = 'compact'"
                        + ")");

        new TopicProvisioner().provision(spec);

        try (AdminClient admin = AdminClient.create(adminProps())) {
            TopicDescription desc = admin.describeTopics(Set.of(topic))
                    .allTopicNames().get().get(topic);
            assertThat(desc.partitions()).hasSize(3);
            assertThat(desc.partitions().get(0).replicas()).hasSize(1);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Config cfg = admin.describeConfigs(Set.of(resource)).all().get().get(resource);
            ConfigEntry cleanup = cfg.get("cleanup.policy");
            assertThat(cleanup).isNotNull();
            assertThat(cleanup.value()).isEqualTo("compact");
        }
    }

    @Test
    void isIdempotentWhenTopicAlreadyExists() throws Exception {
        TableSpec spec = parseSpec(
                "CREATE TABLE t (id BIGINT) WITH ("
                        + "  'connector' = 'kafka',"
                        + "  'topic' = 'pre-existing-topic',"
                        + "  'properties.bootstrap.servers' = '" + KAFKA.getBootstrapServers() + "',"
                        + "  'auto-create.enable' = 'true',"
                        + "  'auto-create.partitions' = '2',"
                        + "  'auto-create.replication-factor' = '1'"
                        + ")");

        TopicProvisioner provisioner = new TopicProvisioner();
        provisioner.provision(spec);
        provisioner.provision(spec); // second call must be a quiet no-op
    }

    @Test
    void skipsWhenAutoCreateDisabled() throws Exception {
        String topic = "should-not-exist";
        TableSpec spec = parseSpec(
                "CREATE TABLE t (id BIGINT) WITH ("
                        + "  'connector' = 'kafka',"
                        + "  'topic' = '" + topic + "',"
                        + "  'properties.bootstrap.servers' = '" + KAFKA.getBootstrapServers() + "'"
                        + ")");

        new TopicProvisioner().provision(spec);

        try (AdminClient admin = AdminClient.create(adminProps())) {
            assertThat(admin.listTopics().names().get()).doesNotContain(topic);
        }
    }

    @Test
    void skipsForNonKafkaConnectors() throws Exception {
        TableSpec spec = parseSpec(
                "CREATE TABLE t (id BIGINT) WITH ("
                        + "  'connector' = 'datagen',"
                        + "  'auto-create.enable' = 'true'"
                        + ")");

        new TopicProvisioner().provision(spec); // no broker contact, no error
    }

    @Test
    void rejectsAutoCreateWithoutPartitions() throws Exception {
        TableSpec spec = parseSpec(
                "CREATE TABLE t (id BIGINT) WITH ("
                        + "  'connector' = 'kafka',"
                        + "  'topic' = 'no-partitions-topic',"
                        + "  'properties.bootstrap.servers' = '" + KAFKA.getBootstrapServers() + "',"
                        + "  'auto-create.enable' = 'true',"
                        + "  'auto-create.replication-factor' = '1'"
                        + ")");

        assertThatThrownBy(() -> new TopicProvisioner().provision(spec))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("auto-create.partitions");
    }

    private static TableSpec parseSpec(String ddl) throws Exception {
        Script script = new ScriptParser().parse(ddl);
        return script.getTableSpecs().get(0);
    }

    private static Properties adminProps() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        return props;
    }
}
