-- Companion to e2e-pipeline.sql that exercises the upsert-kafka-safe
-- connector: PRIMARY KEY → keyed Kafka records, separate key/value formats,
-- value parse errors still routed to the DLQ.

CREATE TABLE input_upserts (
    id      BIGINT,
    payload STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka-safe',
    'topic' = 'e2e-upsert-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e-upsert',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.json.fail-on-missing-field' = 'false',
    'value.json.ignore-parse-errors' = 'false',
    'scan.deser-failure.handler' = 'KAFKA',
    'scan.deser-failure.topic' = 'e2e-upsert-input-dlq',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_upserts (
    id      BIGINT,
    payload STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'e2e-upsert-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'key.format' = 'json',
    'value.format' = 'json',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

INSERT INTO output_upserts SELECT id, payload FROM input_upserts;
