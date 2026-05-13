CREATE TABLE SOURCE_TABLE_V1
(
    id      STRING NOT NULL,
    name    ROW(`de` STRING NOT NULL, `fr` STRING NOT NULL, `it` STRING NOT NULL),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
      'connector' = 'upsert-kafka',
      'topic' = 'my-source-topic',
      'properties.bootstrap.servers' = '@@PROPERTIES_BOOTSTRAP_SERVERS@@',
      'properties.group.id' = 'my-group-id',
      'properties.security.protocol' = '@@PROPERTIES_SECURITY_PROTOCOL@@',
      'properties.sasl.mechanism' = 'SCRAM-SHA-512',
      'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="@@PROPERTIES_KAFKA_USERNAME@@" password="@@PROPERTIES_KAFKA_PASSWORD@@";',
      'value.format' = 'avro-confluent',
      'value.avro-confluent.url' = '@@VALUE_AVRO_CONFLUENT_URL@@',
      'key.format' = 'raw'
      );

CREATE TABLE SINK_TABLE_V1
(
    id      STRING NOT NULL,
    name ROW(`de` STRING NOT NULL, `fr` STRING NOT NULL, `it` STRING NOT NULL) NOT NULL,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
      'connector' = 'upsert-kafka',
      'topic' = 'my-sink-topic',
      'properties.bootstrap.servers' = '@@PROPERTIES_BOOTSTRAP_SERVERS@@',
      'properties.group.id' = 'my-group-id',
      'properties.security.protocol' = '@@PROPERTIES_SECURITY_PROTOCOL@@',
      'properties.sasl.mechanism' = 'SCRAM-SHA-512',
      'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="@@PROPERTIES_KAFKA_USERNAME@@" password="@@PROPERTIES_KAFKA_PASSWORD@@";',
      'value.format' = 'avro-confluent',
      'value.avro-confluent.url' = '@@VALUE_AVRO_CONFLUENT_URL@@',
      'value.avro-confluent.schema' = '@@VALUE_AVRO_SCHEMA@@',
      'value.avro-confluent.auto.register.schema' = 'false',
      'key.format' = 'raw',
      'auto-create.enable' = 'true',
      'auto-create.partitions' = '@@AUTO_CREATE_PARTITIONS@@',
      'auto-create.replication-factor' = '@@AUTO_CREATE_REPLICATION_FACTOR@@',
      'auto-create.config.cleanup.policy' = 'compact'
      );

EXECUTE STATEMENT SET
BEGIN
INSERT INTO SINK_TABLE_V1
SELECT id
     , name
FROM SOURCE_TABLE_V1;
END;
