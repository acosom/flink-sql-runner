-- Round-trips protobuf-encoded records through Kafka. Proves that:
--   1. flink-protobuf is actually bundled in the shaded JAR (otherwise
--      'format' = 'protobuf' wouldn't resolve at all).
--   2. A user-supplied schema JAR mounted into /opt/flink/usrlib/ is loadable
--      by Flink's user-code classloader at job runtime — exactly how
--      proto-generated classes ship in a production FlinkDeployment.

CREATE TABLE input_proto (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-proto-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e-proto',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'protobuf',
    'protobuf.message-class-name' = 'io.acosom.test.proto.TestEvent',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_proto (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-proto-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'format' = 'protobuf',
    'protobuf.message-class-name' = 'io.acosom.test.proto.TestEvent',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

INSERT INTO output_proto SELECT id, payload FROM input_proto;
