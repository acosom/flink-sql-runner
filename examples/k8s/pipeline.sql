CREATE TABLE source_events (
    id   STRING NOT NULL,
    name STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    'topic' = 'source-events',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'properties.group.id' = 'pipeline-consumer',
    'scan.startup.mode' = 'earliest-offset',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '@@SCHEMA_REGISTRY_URL@@'
);

CREATE TABLE sink_events (
    id   STRING NOT NULL,
    name STRING NOT NULL
) WITH (
    'connector' = 'kafka',
    'topic' = 'sink-events',
    'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '@@SCHEMA_REGISTRY_URL@@',
    'auto-create.enable' = 'true',
    'auto-create.partitions' = '3',
    'auto-create.replication-factor' = '1'
);

INSERT INTO sink_events SELECT id, name FROM source_events;
