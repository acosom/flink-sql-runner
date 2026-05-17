-- kafka-safe + avro: proves the DLQ flow catches Avro binary decoder
-- failures, completing the format matrix alongside the JSON and protobuf
-- DLQ tests. NOT NULL columns so the Avro schema Flink infers is plain
-- (`long`, `string`) instead of unions-with-null — keeps the test
-- encoder simple.

CREATE TABLE input_avro_safe (
    id      BIGINT NOT NULL,
    payload STRING NOT NULL
) WITH (
    'connector' = 'kafka-safe',
    'topic' = 'e2e-avro-safe-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e-avro-safe',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'avro',
    'scan.deser-failure.handler' = 'KAFKA',
    'scan.deser-failure.topic' = 'e2e-avro-safe-input-dlq',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_avro_safe (
    id      BIGINT NOT NULL,
    payload STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-avro-safe-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'format' = 'avro',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

INSERT INTO output_avro_safe SELECT id, payload FROM input_avro_safe;
