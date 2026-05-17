-- kafka-safe + protobuf: proves that the DLQ flow catches
-- InvalidProtocolBufferException from the protobuf decoder, not just
-- JSON parse errors. Same shape as e2e-proto-pipeline.sql but using
-- the runner's kafka-safe connector and scan.deser-failure.* options.

CREATE TABLE input_proto_safe (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka-safe',
    'topic' = 'e2e-proto-safe-input',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'sql-runner-e2e-proto-safe',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'protobuf',
    'protobuf.message-class-name' = 'io.acosom.test.proto.TestEvent',
    'scan.deser-failure.handler' = 'KAFKA',
    'scan.deser-failure.topic' = 'e2e-proto-safe-input-dlq',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

CREATE TABLE output_proto_safe (
    id      BIGINT,
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'e2e-proto-safe-output',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'format' = 'protobuf',
    'protobuf.message-class-name' = 'io.acosom.test.proto.TestEvent',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '1',
    'auto-create.replication-factor' = '1'
);

INSERT INTO output_proto_safe SELECT id, payload FROM input_proto_safe;
