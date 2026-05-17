/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner;

import io.acosom.test.proto.TestEvent;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full end-to-end test: deploys the shaded {@code flink-sql-runner} JAR onto a
 * real Flink JobManager + TaskManager (in containers) and submits a SQL
 * pipeline that consumes from Redpanda, with topic auto-create and the
 * {@code kafka-safe} DLQ flow enabled.
 *
 * <p>The test verifies the deployment path used in production:
 * <ul>
 *   <li>Runner is invoked via {@code flink run} from inside the JM, exactly
 *       like the {@code FlinkDeployment} CR in {@code examples/k8s/}.</li>
 *   <li>{@code TopicProvisioner} runs against a real broker and creates the
 *       declared input/output topics with the requested partitions.</li>
 *   <li>Well-formed records flow source→sink onto the output topic.</li>
 *   <li>Records that fail JSON deserialization are routed to the DLQ topic
 *       by {@code SafeKafkaDynamicSource} instead of failing the job.</li>
 * </ul>
 *
 * <p>Slow — the Flink image is ~600MB and JM/TM startup is the bulk of the
 * runtime. Lives in the {@code e2e} profile so it's not in the per-PR loop.
 */
class SqlRunnerE2EIT {

    private static final Logger LOG = LoggerFactory.getLogger(SqlRunnerE2EIT.class);

    private static final String FLINK_IMAGE = "flink:1.20.4-scala_2.12-java17";
    // Default external listener already owns 9092 inside the container, so
    // the docker-network listener is bound to a separate port.
    private static final String INTERNAL_KAFKA_BOOTSTRAP = "redpanda:29092";
    private static final String INPUT_TOPIC = "e2e-input";
    private static final String OUTPUT_TOPIC = "e2e-output";
    private static final String DLQ_TOPIC = "e2e-input-dlq";
    private static final String UPSERT_INPUT_TOPIC = "e2e-upsert-input";
    private static final String UPSERT_OUTPUT_TOPIC = "e2e-upsert-output";
    private static final String UPSERT_DLQ_TOPIC = "e2e-upsert-input-dlq";
    private static final String UNSAFE_INPUT_TOPIC = "e2e-unsafe-input";
    private static final String PROTO_INPUT_TOPIC = "e2e-proto-input";
    private static final String PROTO_OUTPUT_TOPIC = "e2e-proto-output";
    private static final String PROTO_SAFE_INPUT_TOPIC = "e2e-proto-safe-input";
    private static final String PROTO_SAFE_OUTPUT_TOPIC = "e2e-proto-safe-output";
    private static final String PROTO_SAFE_DLQ_TOPIC = "e2e-proto-safe-input-dlq";
    private static final String AVRO_SAFE_INPUT_TOPIC = "e2e-avro-safe-input";
    private static final String AVRO_SAFE_OUTPUT_TOPIC = "e2e-avro-safe-output";
    private static final String AVRO_SAFE_DLQ_TOPIC = "e2e-avro-safe-input-dlq";
    private static final Duration ASSERTION_TIMEOUT = Duration.ofSeconds(90);
    private static final Pattern JOB_ID_PATTERN = Pattern.compile("JobID\\s+([0-9a-fA-F]+)");

    private static Network network;
    private static RedpandaContainer redpanda;
    private static GenericContainer<?> jobManager;
    private static GenericContainer<?> taskManager;

    @BeforeAll
    static void startCluster() throws Exception {
        Path fatJar = Path.of("target", "flink-sql-runner.jar");
        if (!Files.exists(fatJar)) {
            throw new IllegalStateException(
                    "Shaded JAR not found at " + fatJar.toAbsolutePath()
                            + " — run `mvn -Pe2e verify` (which triggers `package` first).");
        }
        Path udfJar = Files.createTempDirectory("udf-").resolve("shout-udf.jar");
        buildShoutUdfJar(udfJar);
        Path schemaJar = Files.createTempDirectory("proto-").resolve("test-schema.jar");
        buildProtoSchemaJar(schemaJar);

        network = Network.newNetwork();

        // withListener adds a second advertised listener bound to the
        // docker-network hostname so the Flink containers reach the broker
        // at `redpanda:9092`. The default host-port listener stays in place
        // for the test JVM's producer/consumer.
        redpanda = new RedpandaContainer(
                DockerImageName.parse("docker.redpanda.com/redpandadata/redpanda:v24.2.7"))
                .withNetwork(network)
                .withNetworkAliases("redpanda")
                .withListener(INTERNAL_KAFKA_BOOTSTRAP);
        redpanda.start();

        // FLINK_PROPERTIES gets appended to config.yaml by the official image's
        // entrypoint. Eight slots so all three e2e jobs (kafka-safe +
        // upsert-kafka-safe + unsafe-control) can run concurrently in the TM.
        String flinkProps = String.join("\n",
                "jobmanager.rpc.address: jobmanager",
                "taskmanager.numberOfTaskSlots: 8");

        jobManager = new GenericContainer<>(DockerImageName.parse(FLINK_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("jobmanager")
                .withCommand("jobmanager")
                .withEnv("FLINK_PROPERTIES", flinkProps)
                .withEnv("KAFKA_BOOTSTRAP", INTERNAL_KAFKA_BOOTSTRAP)
                .withExposedPorts(8081)
                .withCopyFileToContainer(
                        MountableFile.forHostPath(fatJar),
                        "/opt/flink/usrlib/flink-sql-runner.jar")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-pipeline.sql"),
                        "/opt/flink/sql/pipeline.sql")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-upsert-pipeline.sql"),
                        "/opt/flink/sql/upsert.sql")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-unsafe-pipeline.sql"),
                        "/opt/flink/sql/unsafe.sql")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-proto-pipeline.sql"),
                        "/opt/flink/sql/proto.sql")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-proto-safe-pipeline.sql"),
                        "/opt/flink/sql/proto-safe.sql")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("sql-files/e2e-avro-safe-pipeline.sql"),
                        "/opt/flink/sql/avro-safe.sql")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(udfJar),
                        "/opt/flink/udfs/shout-udf.jar")
                // Production (Flink K8s operator, application mode) auto-loads
                // /opt/flink/usrlib/ — we mirror that path. The protobuf test
                // additionally passes `-C file://...test-schema.jar` to
                // `flink run` so the JAR joins the user-code classloader on
                // every node (where protobuf-java from the runner fat JAR
                // also lives, so TestEvent's superclass resolves).
                .withCopyFileToContainer(
                        MountableFile.forHostPath(schemaJar),
                        "/opt/flink/usrlib/test-schema.jar")
                .waitingFor(Wait.forHttp("/overview").forPort(8081).withStartupTimeout(Duration.ofMinutes(2)));
        jobManager.start();

        taskManager = new GenericContainer<>(DockerImageName.parse(FLINK_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("taskmanager")
                .withCommand("taskmanager")
                .withEnv("FLINK_PROPERTIES", flinkProps)
                .withCopyFileToContainer(
                        MountableFile.forHostPath(schemaJar),
                        "/opt/flink/usrlib/test-schema.jar")
                .waitingFor(Wait.forLogMessage(".*Successful registration at resource manager.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(2)));
        taskManager.start();
    }

    @AfterAll
    static void stopCluster() {
        if (taskManager != null) taskManager.stop();
        if (jobManager != null) jobManager.stop();
        if (redpanda != null) redpanda.stop();
        if (network != null) network.close();
    }

    @Test
    void kafkaSafeRoutesValidRecordsToSinkAndBadRecordsToDlq() throws Exception {
        String jobId = submitJob("/opt/flink/sql/pipeline.sql", "/opt/flink/udfs");
        awaitJobRunning(jobId);

        try (KafkaProducer<String, String> producer = newProducer()) {
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "{\"id\":1,\"payload\":\"hello\"}")).get();
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "{\"id\":2,\"payload\":\"world\"}")).get();
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "this-is-not-json")).get();
        }

        // The pipeline runs payload through the UDF (uppercase), so the sink
        // contains HELLO / WORLD — proving the --udfpath JAR was loaded and
        // the function was resolvable when the planner compiled the SELECT.
        List<ConsumerRecord<String, String>> outputs = consumeUntil(OUTPUT_TOPIC, 2);
        assertThat(outputs).extracting(ConsumerRecord::value)
                .anyMatch(v -> v.contains("\"id\":1") && v.contains("HELLO"))
                .anyMatch(v -> v.contains("\"id\":2") && v.contains("WORLD"));

        List<ConsumerRecord<String, String>> dlq = consumeUntil(DLQ_TOPIC, 1);
        assertThat(dlq).extracting(ConsumerRecord::value)
                .anyMatch(v -> v.equals("this-is-not-json"));
    }

    /**
     * Negative control for the DLQ flow: the plain {@code kafka} connector has
     * no {@code scan.deser-failure.*} handling, so a malformed record must
     * fail the source task. With {@code restart-strategy=none} that failure is
     * terminal, and the job reaches the {@code FAILED} state — which is
     * exactly the production outage the Safe* variant exists to prevent.
     */
    @Test
    void plainKafkaConnectorFailsTheJobOnBadDeserialization() throws Exception {
        String jobId = submitJob(
                "/opt/flink/sql/unsafe.sql",
                null,
                "-Drestart-strategy=none");
        awaitJobRunning(jobId);

        try (KafkaProducer<String, String> producer = newProducer()) {
            producer.send(new ProducerRecord<>(UNSAFE_INPUT_TOPIC, "definitely-not-json")).get();
        }

        awaitJobFailed(jobId);
    }

    /**
     * Round-trips protobuf-encoded records through Kafka. Proves both that
     * {@code flink-protobuf} is actually in the shaded JAR and that a user
     * schema JAR (the protoc-generated {@code TestEvent}) mounted alongside
     * the Flink lib dir is reachable from the user-code classloader.
     */
    @Test
    void protobufFormatRoundTripsThroughKafka() throws Exception {
        String jobId = submitJob(
                "/opt/flink/sql/proto.sql",
                null,
                "-C", "file:///opt/flink/usrlib/test-schema.jar");
        awaitJobRunning(jobId);

        try (KafkaProducer<byte[], byte[]> producer = newByteProducer()) {
            byte[] alpha = TestEvent.newBuilder().setId(1L).setPayload("alpha").build().toByteArray();
            byte[] beta = TestEvent.newBuilder().setId(2L).setPayload("beta").build().toByteArray();
            producer.send(new ProducerRecord<>(PROTO_INPUT_TOPIC, null, alpha)).get();
            producer.send(new ProducerRecord<>(PROTO_INPUT_TOPIC, null, beta)).get();
        }

        List<ConsumerRecord<byte[], byte[]>> outputs = consumeBytesUntil(PROTO_OUTPUT_TOPIC, 2);
        List<TestEvent> decoded = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r : outputs) {
            decoded.add(TestEvent.parseFrom(r.value()));
        }
        assertThat(decoded)
                .anyMatch(e -> e.getId() == 1L && "alpha".equals(e.getPayload()))
                .anyMatch(e -> e.getId() == 2L && "beta".equals(e.getPayload()));
    }

    /**
     * Same Safe-wrapper guarantee for protobuf as for JSON: bytes that the
     * protobuf decoder rejects route to the DLQ instead of failing the job.
     *
     * <p>Protobuf is permissive about wire-type mismatches on unknown tags
     * (forward-compat), so a "different schema" doesn't reliably fail. The
     * deterministic trigger is invalid UTF-8 inside what TestEvent declares
     * as a {@code string} field — exactly what happens when a producer with
     * a {@code bytes}-typed schema writes into a topic our consumer reads as
     * {@code string}.</p>
     */
    @Test
    void protobufFormatWithKafkaSafeRoutesMalformedBytesToDlq() throws Exception {
        String jobId = submitJob(
                "/opt/flink/sql/proto-safe.sql",
                null,
                "-C", "file:///opt/flink/usrlib/test-schema.jar");
        awaitJobRunning(jobId);

        byte[] valid = TestEvent.newBuilder().setId(7L).setPayload("good").build().toByteArray();
        // Hand-crafted: tag 2 (TestEvent.payload, length-delimited) with a
        // 3-byte length declaring three bytes that are NOT valid UTF-8. The
        // protobuf parser reads the tag fine, then throws on UTF-8 decode.
        byte[] badUtf8InString = new byte[] {
                0x12,                        // field 2, wire type 2 (length-delimited)
                0x03,                        // length = 3
                (byte) 0xFF, (byte) 0xFE, (byte) 0xFD,
        };

        try (KafkaProducer<byte[], byte[]> producer = newByteProducer()) {
            producer.send(new ProducerRecord<>(PROTO_SAFE_INPUT_TOPIC, null, valid)).get();
            producer.send(new ProducerRecord<>(PROTO_SAFE_INPUT_TOPIC, null, badUtf8InString)).get();
        }

        List<ConsumerRecord<byte[], byte[]>> outputs = consumeBytesUntil(PROTO_SAFE_OUTPUT_TOPIC, 1);
        assertThat(outputs).hasSize(1);
        TestEvent decoded = TestEvent.parseFrom(outputs.get(0).value());
        assertThat(decoded.getId()).isEqualTo(7L);
        assertThat(decoded.getPayload()).isEqualTo("good");

        List<ConsumerRecord<byte[], byte[]>> dlq = consumeBytesUntil(PROTO_SAFE_DLQ_TOPIC, 1);
        assertThat(dlq).anyMatch(r -> java.util.Arrays.equals(r.value(), badUtf8InString));
    }

    /**
     * Avro completes the format matrix: like JSON and protobuf, malformed
     * Avro bytes must hit the DLQ rather than fail the job. The trigger is a
     * truncated record — encoded `long` is present but the string-length
     * varint that should follow is missing, so Avro's BinaryDecoder throws
     * on EOF and the Safe wrapper routes the original bytes aside.
     */
    @Test
    void avroFormatWithKafkaSafeRoutesMalformedBytesToDlq() throws Exception {
        String jobId = submitJob("/opt/flink/sql/avro-safe.sql", null);
        awaitJobRunning(jobId);

        Schema avroSchema = avroSchemaFor("record", "id", "long", "payload", "string");
        byte[] valid = encodeAvro(avroSchema, "id", 7L, "payload", "good");
        // Just the encoded `long` (zigzag varint), no following string at all.
        // Avro's BinaryDecoder reads the long, then tries to read the string
        // length varint, hits EOF → throws → kafka-safe routes to DLQ.
        byte[] truncated = new byte[] { 0x0E };

        try (KafkaProducer<byte[], byte[]> producer = newByteProducer()) {
            producer.send(new ProducerRecord<>(AVRO_SAFE_INPUT_TOPIC, null, valid)).get();
            producer.send(new ProducerRecord<>(AVRO_SAFE_INPUT_TOPIC, null, truncated)).get();
        }

        List<ConsumerRecord<byte[], byte[]>> outputs = consumeBytesUntil(AVRO_SAFE_OUTPUT_TOPIC, 1);
        assertThat(outputs).hasSize(1);
        GenericRecord decoded = decodeAvro(avroSchema, outputs.get(0).value());
        assertThat(decoded.get("id")).isEqualTo(7L);
        assertThat(decoded.get("payload").toString()).isEqualTo("good");

        List<ConsumerRecord<byte[], byte[]>> dlq = consumeBytesUntil(AVRO_SAFE_DLQ_TOPIC, 1);
        assertThat(dlq).anyMatch(r -> java.util.Arrays.equals(r.value(), truncated));
    }

    private static Schema avroSchemaFor(String recordName, String... pairs) {
        StringBuilder fields = new StringBuilder();
        for (int i = 0; i < pairs.length; i += 2) {
            if (i > 0) fields.append(',');
            fields.append("{\"name\":\"").append(pairs[i])
                    .append("\",\"type\":\"").append(pairs[i + 1]).append("\"}");
        }
        return new Schema.Parser().parse(
                "{\"type\":\"record\",\"name\":\"" + recordName + "\",\"fields\":[" + fields + "]}");
    }

    private static byte[] encodeAvro(Schema schema, Object... fields) throws Exception {
        GenericData.Record record = new GenericData.Record(schema);
        for (int i = 0; i < fields.length; i += 2) {
            record.put((String) fields[i], fields[i + 1]);
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        encoder.flush();
        return baos.toByteArray();
    }

    private static GenericRecord decodeAvro(Schema schema, byte[] bytes) throws Exception {
        return new GenericDatumReader<GenericRecord>(schema).read(null,
                DecoderFactory.get().binaryDecoder(bytes, null));
    }

    @Test
    void upsertKafkaSafeRoutesKeyedRecordsAndBadValuesToDlq() throws Exception {
        String jobId = submitJob("/opt/flink/sql/upsert.sql", null);
        awaitJobRunning(jobId);

        try (KafkaProducer<String, String> producer = newProducer()) {
            // Upsert-kafka expects records keyed by the PK columns. Both key
            // and value are JSON-encoded per the table's key.format/value.format.
            producer.send(new ProducerRecord<>(UPSERT_INPUT_TOPIC,
                    "{\"id\":1}", "{\"id\":1,\"payload\":\"alpha\"}")).get();
            producer.send(new ProducerRecord<>(UPSERT_INPUT_TOPIC,
                    "{\"id\":2}", "{\"id\":2,\"payload\":\"beta\"}")).get();
            // Valid key, malformed value → SafeUpsertKafkaDynamicSource should
            // route the raw bytes to the DLQ instead of failing the job.
            producer.send(new ProducerRecord<>(UPSERT_INPUT_TOPIC,
                    "{\"id\":3}", "totally-not-json")).get();
        }

        List<ConsumerRecord<String, String>> outputs = consumeUntil(UPSERT_OUTPUT_TOPIC, 2);
        assertThat(outputs).extracting(ConsumerRecord::value)
                .anyMatch(v -> v.contains("\"id\":1") && v.contains("alpha"))
                .anyMatch(v -> v.contains("\"id\":2") && v.contains("beta"));
        assertThat(outputs).extracting(ConsumerRecord::key)
                .anyMatch(k -> k.contains("\"id\":1"))
                .anyMatch(k -> k.contains("\"id\":2"));

        List<ConsumerRecord<String, String>> dlq = consumeUntil(UPSERT_DLQ_TOPIC, 1);
        assertThat(dlq).anyMatch(r ->
                "totally-not-json".equals(r.value()) && r.key() != null && r.key().contains("\"id\":3"));
    }

    private static String submitJob(String sqlPath, String udfPath, String... extraFlinkArgs) throws Exception {
        List<String> argv = new ArrayList<>(List.of(
                "/opt/flink/bin/flink", "run", "-d"));
        argv.addAll(List.of(extraFlinkArgs));
        argv.add("/opt/flink/usrlib/flink-sql-runner.jar");
        argv.add("--sqlfile");
        argv.add(sqlPath);
        if (udfPath != null) {
            argv.add("--udfpath");
            argv.add(udfPath);
        }
        Container.ExecResult submit = jobManager.execInContainer(argv.toArray(String[]::new));
        LOG.info("flink run stdout:\n{}", submit.getStdout());
        LOG.info("flink run stderr:\n{}", submit.getStderr());
        assertThat(submit.getExitCode())
                .as("flink run should accept %s\nstderr: %s", sqlPath, submit.getStderr())
                .isZero();
        Matcher m = JOB_ID_PATTERN.matcher(submit.getStdout());
        assertThat(m.find())
                .as("flink run stdout should contain a JobID: %s", submit.getStdout())
                .isTrue();
        return m.group(1);
    }

    private static void awaitJobRunning(String jobId) throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        URI uri = URI.create("http://" + jobManager.getHost()
                + ":" + jobManager.getMappedPort(8081) + "/jobs/" + jobId);
        long deadline = System.nanoTime() + ASSERTION_TIMEOUT.toNanos();
        String lastBody = "<no response>";
        while (System.nanoTime() < deadline) {
            HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder(uri).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            lastBody = resp.body();
            if (resp.statusCode() == 200 && lastBody.contains("\"state\":\"RUNNING\"")) {
                return;
            }
            if (lastBody.contains("\"state\":\"FAILED\"") || lastBody.contains("\"state\":\"FAILING\"")) {
                throw new AssertionError("Job " + jobId + " entered FAILED state. Response: " + lastBody
                        + "\n--- JM logs (tail) ---\n" + tailJmLogs());
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Job " + jobId + " did not reach RUNNING within " + ASSERTION_TIMEOUT
                + ". Last response: " + lastBody
                + "\n--- JM logs (tail) ---\n" + tailJmLogs());
    }

    private static void awaitJobFailed(String jobId) throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        URI uri = URI.create("http://" + jobManager.getHost()
                + ":" + jobManager.getMappedPort(8081) + "/jobs/" + jobId);
        long deadline = System.nanoTime() + ASSERTION_TIMEOUT.toNanos();
        String lastBody = "<no response>";
        while (System.nanoTime() < deadline) {
            HttpResponse<String> resp = http.send(
                    HttpRequest.newBuilder(uri).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            lastBody = resp.body();
            if (resp.statusCode() == 200 && lastBody.contains("\"state\":\"FAILED\"")) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Job " + jobId + " did not reach FAILED within " + ASSERTION_TIMEOUT
                + ". Last response: " + lastBody);
    }

    private static String tailJmLogs() {
        try {
            String all = jobManager.getLogs();
            int from = Math.max(0, all.length() - 4000);
            return all.substring(from);
        } catch (Exception e) {
            return "<failed to fetch JM logs: " + e.getMessage() + ">";
        }
    }

    private static KafkaProducer<String, String> newProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    private static KafkaProducer<byte[], byte[]> newByteProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    /**
     * Builds a one-class JAR containing a {@code ScalarFunction} that uppercases
     * its input. Doing this in-test (rather than depending on a pre-built
     * fixture JAR) keeps the {@code --udfpath} coverage self-contained and
     * keeps a binary out of the repo.
     */
    private static void buildShoutUdfJar(Path jarOut) throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            throw new IllegalStateException("A JDK (not just a JRE) is required to build the test UDF JAR.");
        }
        Path workDir = Files.createTempDirectory("udf-src-");
        Path srcDir = workDir.resolve("src/io/acosom/test/udf");
        Files.createDirectories(srcDir);
        Path srcFile = srcDir.resolve("ShoutUdf.java");
        Files.writeString(srcFile,
                "package io.acosom.test.udf;\n"
                        + "import org.apache.flink.table.functions.ScalarFunction;\n"
                        + "public class ShoutUdf extends ScalarFunction {\n"
                        + "    public String eval(String s) { return s == null ? null : s.toUpperCase(); }\n"
                        + "}\n");

        Path classesDir = workDir.resolve("classes");
        Files.createDirectories(classesDir);

        try (StandardJavaFileManager fm = compiler.getStandardFileManager(null, null, null)) {
            fm.setLocation(StandardLocation.CLASS_OUTPUT, List.of(classesDir.toFile()));
            Iterable<? extends JavaFileObject> units =
                    fm.getJavaFileObjectsFromFiles(List.of(srcFile.toFile()));
            // --release 17 keeps the UDF .class loadable by the Flink image's
            // Java 17 runtime, even when this test JVM is on a newer JDK.
            List<String> options = List.of(
                    "-classpath", System.getProperty("java.class.path"),
                    "--release", "17");
            boolean ok = compiler.getTask(null, fm, null, options, null, units).call();
            if (!ok) {
                throw new IllegalStateException("Failed to compile in-test UDF source.");
            }
        }

        Files.createDirectories(jarOut.getParent());
        try (JarOutputStream jar = new JarOutputStream(new FileOutputStream(jarOut.toFile()))) {
            String classPath = "io/acosom/test/udf/ShoutUdf.class";
            jar.putNextEntry(new JarEntry(classPath));
            jar.write(Files.readAllBytes(classesDir.resolve(classPath)));
            jar.closeEntry();
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> consumeBytesUntil(String topic, int minRecords)
            throws InterruptedException {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-bytes-asserter-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        List<ConsumerRecord<byte[], byte[]>> collected = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + ASSERTION_TIMEOUT.toNanos();
            while (System.nanoTime() < deadline && collected.size() < minRecords) {
                ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofSeconds(2));
                batch.forEach(collected::add);
            }
        }
        assertThat(collected)
                .as("Expected at least %d record(s) on topic %s within %s", minRecords, topic, ASSERTION_TIMEOUT)
                .hasSizeGreaterThanOrEqualTo(minRecords);
        return collected;
    }

    /**
     * Packages the protoc-generated {@code TestEvent} (+ inner classes,
     * {@code TestEventOrBuilder}, {@code TestEventProto}) into a JAR so it can
     * be mounted into the Flink containers' lib dir. Mirrors the
     * {@code ShoutUdf} pattern — generate, locate, jar, mount.
     */
    private static void buildProtoSchemaJar(Path jarOut) throws Exception {
        Path generatedClasses = Path.of("target/test-classes/io/acosom/test/proto");
        if (!Files.isDirectory(generatedClasses)) {
            throw new IllegalStateException(
                    "Expected protoc-generated classes at " + generatedClasses.toAbsolutePath()
                            + " — the protobuf-maven-plugin must run during test-compile.");
        }
        Files.createDirectories(jarOut.getParent());
        try (JarOutputStream jar = new JarOutputStream(new FileOutputStream(jarOut.toFile()));
                java.util.stream.Stream<Path> files = Files.list(generatedClasses)) {
            for (Path classFile : (Iterable<Path>) files::iterator) {
                if (!classFile.getFileName().toString().endsWith(".class")) {
                    continue;
                }
                String entryName = "io/acosom/test/proto/" + classFile.getFileName();
                jar.putNextEntry(new JarEntry(entryName));
                jar.write(Files.readAllBytes(classFile));
                jar.closeEntry();
            }
        }
    }

    private static List<ConsumerRecord<String, String>> consumeUntil(String topic, int minRecords)
            throws InterruptedException {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, redpanda.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-asserter-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + ASSERTION_TIMEOUT.toNanos();
            while (System.nanoTime() < deadline && collected.size() < minRecords) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofSeconds(2));
                batch.forEach(collected::add);
            }
        }
        assertThat(collected)
                .as("Expected at least %d record(s) on topic %s within %s", minRecords, topic, ASSERTION_TIMEOUT)
                .hasSizeGreaterThanOrEqualTo(minRecords);
        return collected;
    }
}
