-- Negative control for the DLQ flow.
--
-- Same shape as e2e-pipeline.sql but using the plain `kafka` connector
-- without scan.deser-failure.* options. With restart-strategy=none (set via
-- `flink run -D` at submit time), the first deserialization failure should
-- fail the task → fail the job → reach terminal FAILED state. This is the
-- behaviour the `kafka-safe` connector exists to avoid.

CREATE TABLE input_unsafe (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-unsafe-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e-unsafe',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_unsafe (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-unsafe-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'format' = 'json',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

INSERT INTO output_unsafe SELECT id, payload FROM input_unsafe;
