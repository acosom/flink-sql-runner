package io.acosom.flink.sqlrunner.script;

import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.flink.util.FileUtils;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.SetEnvironmentVariable;

import java.io.IOException;
import java.nio.file.Paths;

import static org.assertj.core.api.Assertions.assertThat;

class ScriptParserTest {

    @Test
    void parsesACreateTableAndCapturesItsTableSpec() throws SqlParseException {
        ScriptParser parser = new ScriptParser();

        Script script = parser.parse(
                "CREATE TABLE test WITH('topic'='test-topic', 'auto-create.enable'='true')");

        assertThat(script.getStatements()).hasSize(1);
        assertThat(script.getStatements().get(0).toString()).isEqualTo(
                "CREATE TABLE `test` WITH (\n  'topic' = 'test-topic'\n)");
        assertThat(script.getTableSpecs()).hasSize(1);
        assertThat(script.getTableSpecs().get(0).getTopicName()).isEqualTo("test-topic");
        assertThat(script.getTableSpecs().get(0).isAutoCreateEnabled()).isTrue();
    }

    @Test
    @SetEnvironmentVariable.SetEnvironmentVariables({
            @SetEnvironmentVariable(key = "AUTO_CREATE_PARTITIONS", value = "12"),
            @SetEnvironmentVariable(key = "AUTO_CREATE_REPLICATION_FACTOR", value = "3"),
            @SetEnvironmentVariable(key = "PROPERTIES_BOOTSTRAP_SERVERS", value = "http://my-kafka:9092"),
            @SetEnvironmentVariable(key = "PROPERTIES_SECURITY_PROTOCOL", value = "SASL_SSL"),
            @SetEnvironmentVariable(key = "VALUE_AVRO_CONFLUENT_URL", value = "http://my-registry"),
            @SetEnvironmentVariable(key = "PROPERTIES_KAFKA_USERNAME", value = "user"),
            @SetEnvironmentVariable(key = "PROPERTIES_KAFKA_PASSWORD", value = "pa$s")
    })
    void parsesAFullKafkaSourceSinkFixture() throws IOException, SqlParseException {
        ScriptParser parser = new ScriptParser();
        String rawScript = FileUtils.readFileUtf8(
                Paths.get("src/test/resources/sql-files/kafka-source-sink.sql").toFile());

        Script script = parser.parse(rawScript);

        assertThat(script.getStatements()).hasSize(3);

        assertThat(script.getStatements().get(0).toString()).isEqualTo(
                "CREATE TABLE `SOURCE_TABLE_V1` (\n"
                        + "  `id` STRING NOT NULL,\n"
                        + "  `name` ROW(`de` STRING NOT NULL, `fr` STRING NOT NULL, `it` STRING NOT NULL),\n"
                        + "  PRIMARY KEY (`id`) NOT ENFORCED\n"
                        + ") WITH (\n"
                        + "  'connector' = 'upsert-kafka',\n"
                        + "  'topic' = 'my-source-topic',\n"
                        + "  'properties.bootstrap.servers' = 'http://my-kafka:9092',\n"
                        + "  'properties.group.id' = 'my-group-id',\n"
                        + "  'properties.security.protocol' = 'SASL_SSL',\n"
                        + "  'properties.sasl.mechanism' = 'SCRAM-SHA-512',\n"
                        + "  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username=\"user\" password=\"pa$s\";',\n"
                        + "  'value.format' = 'avro-confluent',\n"
                        + "  'value.avro-confluent.url' = 'http://my-registry',\n"
                        + "  'key.format' = 'raw'\n"
                        + ")");

        assertThat(script.getStatements().get(1).toString()).isEqualTo(
                "CREATE TABLE `SINK_TABLE_V1` (\n"
                        + "  `id` STRING NOT NULL,\n"
                        + "  `name` ROW(`de` STRING NOT NULL, `fr` STRING NOT NULL, `it` STRING NOT NULL) NOT NULL,\n"
                        + "  PRIMARY KEY (`id`) NOT ENFORCED\n"
                        + ") WITH (\n"
                        + "  'connector' = 'upsert-kafka',\n"
                        + "  'topic' = 'my-sink-topic',\n"
                        + "  'properties.bootstrap.servers' = 'http://my-kafka:9092',\n"
                        + "  'properties.group.id' = 'my-group-id',\n"
                        + "  'properties.security.protocol' = 'SASL_SSL',\n"
                        + "  'properties.sasl.mechanism' = 'SCRAM-SHA-512',\n"
                        + "  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username=\"user\" password=\"pa$s\";',\n"
                        + "  'value.format' = 'avro-confluent',\n"
                        + "  'value.avro-confluent.url' = 'http://my-registry',\n"
                        + "  'value.avro-confluent.schema' = '@@VALUE_AVRO_SCHEMA@@',\n"
                        + "  'value.avro-confluent.auto.register.schema' = 'false',\n"
                        + "  'key.format' = 'raw'\n"
                        + ")");

        assertThat(script.getStatements().get(2).toString()).isEqualTo(
                "EXECUTE STATEMENT SET BEGIN\n"
                        + "INSERT INTO `SINK_TABLE_V1`\n"
                        + "(SELECT `id`, `name`\n"
                        + "FROM `SOURCE_TABLE_V1`)\n"
                        + ";\n"
                        + "END");

        assertThat(script.getTableSpecs()).hasSize(2);

        TableSpec source = script.getTableSpecs().get(0);
        assertThat(source.getTopicName()).isEqualTo("my-source-topic");
        assertThat(source.isAutoCreateEnabled()).isFalse();

        TableSpec sink = script.getTableSpecs().get(1);
        assertThat(sink.getTopicName()).isEqualTo("my-sink-topic");
        assertThat(sink.isAutoCreateEnabled()).isTrue();
        assertThat(sink.getAutoCreatePartitions()).contains(12);
        assertThat(sink.getAutoCreateReplicationFactor()).contains((short) 3);
        assertThat(sink.getTopicConfig().get("cleanup.policy")).isEqualTo("compact");
        assertThat(sink.getBrokerProperties().get("bootstrap.servers")).isEqualTo("http://my-kafka:9092");
        assertThat(sink.getBrokerProperties().get("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
    }

    @Test
    void emitsNoTableSpecsForNonCreateTableStatements() throws SqlParseException {
        ScriptParser parser = new ScriptParser();

        Script script = parser.parse("SELECT 1");

        assertThat(script.getStatements()).hasSize(1);
        assertThat(script.getTableSpecs()).isEmpty();
    }
}
