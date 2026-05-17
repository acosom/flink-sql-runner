-- End-to-end pipeline exercised by SqlRunnerE2EIT.
--
-- Source uses the runner's `kafka-safe` connector so that records which fail
-- to deserialize are routed to the DLQ topic rather than failing the task.
-- Both source and sink declare `auto-create.enable=true` so the runner's
-- TopicProvisioner creates the topics before the job starts — the DLQ topic
-- is created on-demand by Redpanda's broker-side auto-create.

CREATE TABLE input_events (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka-safe',
    'topic' = 'e2e-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false',
    'scan.deser-failure.handler' = 'KAFKA',
    'scan.deser-failure.topic' = 'e2e-input-dlq',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_events (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'format' = 'json',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

-- UDF JAR is loaded by SqlRunnerMain via `--udfpath` (which runs ADD JAR
-- before any statements). The CREATE FUNCTION statement here exercises that
-- the JAR's classes are actually visible to the planner at parse time.
CREATE TEMPORARY FUNCTION shout AS 'io.acosom.test.udf.ShoutUdf';

INSERT INTO output_events SELECT id, shout(payload) AS payload FROM input_events;
