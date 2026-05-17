# flink-sql-runner

![Flink SQL Runner](docs/flink-sql-runner-banner.png)

[![CI](https://img.shields.io/github/actions/workflow/status/acosom/flink-sql-runner/ci.yml?branch=flink-1.20&style=flat-square&label=CI&logo=github)](https://github.com/acosom/flink-sql-runner/actions/workflows/ci.yml?query=branch%3Aflink-1.20)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg?style=flat-square)](https://www.apache.org/licenses/LICENSE-2.0)
[![Java](https://img.shields.io/badge/Java-17-007396?style=flat-square&logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/17/)
[![Flink](https://img.shields.io/badge/Apache_Flink-1.20-E6526F?style=flat-square&logo=apacheflink&logoColor=white)](https://flink.apache.org/)
[![Latest release](https://img.shields.io/github/v/tag/acosom/flink-sql-runner?filter=*flink-1.20*&style=flat-square&label=release&color=blueviolet)](https://github.com/acosom/flink-sql-runner/tags)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg?style=flat-square)](https://github.com/acosom/flink-sql-runner/pulls)

A standalone Flink job that loads a `.sql` script or a pre-compiled JSON plan
from disk and executes it against a Flink `TableEnvironment`. Designed to be
deployed once and pointed at any number of SQL pipelines without per-pipeline
Java code.

Value-add features beyond plain `tEnv.executeSql(...)`:

- **`@@VARIABLE@@` placeholder resolution** — substitute environment variables
  into the script at runtime. Single quotes inside values are escaped so the
  result stays safe inside SQL string literals.
- **Auto-create Kafka topics** declared via `auto-create.*` hint properties on
  a `CREATE TABLE`. Hints are stripped before the statement reaches Flink so
  the planner doesn't complain about unknown options.
- **`kafka-safe` and `upsert-kafka-safe` connectors** with dead-letter-queue
  behavior — a single un-deserializable message no longer kills the job.
- **UDF directory loading** — point the runner at a folder of JARs and they
  all get registered on the `TableEnvironment` before your SQL runs.
- **Compiled-plan execution** — run a pre-compiled Flink JSON plan (more
  stable for production deployments than raw SQL).

License: Apache 2.0.

The `kafka-safe` connector code is adapted from
[DataSQRL/flink-sql-runner](https://github.com/DataSQRL/flink-sql-runner)
(Apache 2.0).

---

## Flink version compatibility

The runner ships Flink format/connector classes on its classpath, so a given
build is pinned to one Flink major.minor:

| Branch       | Flink line | Java | Maven version           | Tag prefix          |
|--------------|------------|------|-------------------------|---------------------|
| `main`       | 2.0.x      | 17   | `0.1.0-flink-2.0`       | `vX.Y.Z-flink-2.0`  |
| `flink-1.20` | 1.20.x     | 17   | `0.1.0-flink-1.20`      | `vX.Y.Z-flink-1.20` |

Pick the branch matching your cluster's Flink. Patch-level Flink bumps don't
require rebuilding the runner; minor/major bumps do.

---

## Usage

```bash
java io.acosom.flink.sqlrunner.SqlRunnerMain --sqlfile /opt/flink/sql/my-pipeline.sql
```

### CLI arguments

| Flag | Default | What it does |
|---|---|---|
| `-s, --sqlfile` | — | Path to a SQL script to execute. |
| `-p, --planfile` | — | Path to a [compiled Flink JSON plan](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/compiled-plans/) to execute. Mutually exclusive with `--sqlfile`. |
| `-c, --config-dir` | — | Directory containing a Flink configuration YAML file. |
| `-u, --udfpath` | — | Directory of UDF JARs to register on the `TableEnvironment` before script execution. |
| `-m, --mode` | `STREAMING` | Flink execution mode: `STREAMING`, `BATCH`, or `AUTOMATIC`. |

In a Flink Kubernetes Operator `FlinkDeployment`:

```yaml
spec:
  jarURI: local:///opt/flink/usrlib/flink-sql-runner.jar
  entryClass: io.acosom.flink.sqlrunner.SqlRunnerMain
  args:
    - --sqlfile
    - /opt/flink/sql/my-pipeline.sql
```

Bring your own deployment manifests — mount the SQL as a `ConfigMap` (or
secret, or PVC) wherever the args path resolves, and set the `@@VAR@@`
placeholders as pod env vars.

A working starting point lives in [`examples/k8s/`](examples/k8s/):
[`pipeline.sql`](examples/k8s/pipeline.sql) is a standalone Flink SQL file,
and [`flink-sql-pipeline.yaml`](examples/k8s/flink-sql-pipeline.yaml) is the
`FlinkDeployment` that mounts it as a `ConfigMap` and runs it through the
runner. Apply with:

```bash
kubectl create configmap pipeline-sql --from-file=pipeline.sql
kubectl apply -f flink-sql-pipeline.yaml
```

Sizing, monitoring, storage class and security are deliberately left for you
to add per your cluster's conventions.

---

## SQL extensions

### Placeholder substitution

```sql
CREATE TABLE events (...) WITH (
  'connector' = 'kafka',
  'topic' = 'my-events',
  'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
  'properties.security.protocol' = '@@KAFKA_SECURITY_PROTOCOL@@'
);
```

Set `KAFKA_BOOTSTRAP` / `KAFKA_SECURITY_PROTOCOL` as env vars on the Flink
pods and the runner substitutes them at start time. Unknown placeholders are
left in place (no error).

### Auto-creating Kafka topics

```sql
CREATE TABLE my_sink (...) WITH (
  'connector' = 'kafka',
  'topic' = 'my-sink-topic',
  'properties.bootstrap.servers' = '@@KAFKA_BOOTSTRAP@@',
  'auto-create.enable' = 'true',
  'auto-create.partitions' = '12',
  'auto-create.replication-factor' = '3',
  'auto-create.config.cleanup.policy' = 'compact'
);
```

Recognised hint properties:

| Key | Required when auto-creating | Notes |
|---|---|---|
| `auto-create.enable` | yes | Set to `true` to opt in. |
| `auto-create.partitions` | yes | Integer. |
| `auto-create.replication-factor` | yes | Short. |
| `auto-create.config.<topic-config-key>` | no | Maps to a Kafka topic config (e.g. `cleanup.policy`, `retention.ms`). |

Auto-create only fires for `connector` values in `{kafka, upsert-kafka, upsert-kafka-selective}`.

### Dead-letter-queue Kafka connectors

If a Flink job hits a message it can't deserialize on a Kafka source, the
default behavior is to fail the whole job. The bundled `kafka-safe` and
`upsert-kafka-safe` connectors extend Flink's Kafka connectors with optional
dead-letter-queue handling:

```sql
CREATE TABLE events_in (...) WITH (
  'connector' = 'kafka-safe',          -- or 'upsert-kafka-safe'
  'topic' = 'events',
  'properties.bootstrap.servers' = '...',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '...',
  'scan.deser-failure.handler' = 'kafka',
  'scan.deser-failure.topic'   = 'events-dlq'
);
```

| Option | Default | Meaning |
|---|---|---|
| `scan.deser-failure.handler` | `none` | `none` = fail the job (default Flink behavior). `log` = log and drop. `kafka` = forward the raw bytes to a DLQ topic. |
| `scan.deser-failure.topic` | — | DLQ topic name. Required when handler is `kafka`. The DLQ producer reuses the source's broker config. |

---

## SQL parsing notes

- Statements are separated by `;`.
- `--` line comments and `/* … */` block comments are supported (handled by
  Flink's Calcite-based parser).
- The last statement does not need a trailing semicolon.

---

## Building

### Prerequisites

- JDK 17
- Maven 3.8+

### Commands

```bash
mvn test            # unit tests
mvn package         # builds target/flink-sql-runner.jar (fat JAR)
mvn jib:dockerBuild # builds a container image based on the Flink runtime
```

### What's in the fat JAR

- Runner classes (`io.acosom.flink.sqlrunner.*`)
- `flink-connector-kafka` + `flink-avro` + `flink-avro-confluent-registry` +
  `flink-protobuf` — the three Kafka formats (JSON is built into the runtime)
  work out of the box
- Commons-lang3

**Not included** by default:
- Other Flink format/connector modules (Parquet, ORC, JDBC, …) — add as needed

### Shipping user schema JARs (Avro/Protobuf)

`flink-protobuf` provides the format wiring; you still have to provide the
generated message classes (`protoc`-output for protobuf, `avro-tools`-output
for Avro SpecificRecord). The standard place to drop them in a production
deployment is **`/opt/flink/usrlib/`** — the Flink Kubernetes Operator and
application-mode images add everything in that directory to the user-code
classloader automatically.

A `FlinkDeployment` excerpt:

```yaml
spec:
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          volumeMounts:
            - { name: schemas, mountPath: /opt/flink/usrlib/schemas }
      volumes:
        - name: schemas
          configMap: { name: my-proto-classes }
```

Your SQL then references the generated class by FQN:

```sql
CREATE TABLE events (...) WITH (
  'connector' = 'kafka',
  'format' = 'protobuf',
  'protobuf.message-class-name' = 'com.example.events.OrderCreated',
  ...
);
```

---

## Project structure

```
src/main/java/
├── io/acosom/flink/sqlrunner/
│   ├── SqlRunnerMain.java              # Picocli CLI entry point
│   ├── script/                         # ScriptParser, Script, TableSpec
│   ├── template/                       # PlaceholderResolver (@@VAR@@)
│   ├── kafka/                          # TopicProvisioner (auto-create.*)
│   └── connector/kafka/                # DeserFailureHandler + DLQ machinery
└── org/apache/flink/streaming/connectors/kafka/table/
    ├── SafeKafkaDynamicTableFactory.java       # registers 'kafka-safe'
    ├── SafeUpsertKafkaDynamicTableFactory.java # registers 'upsert-kafka-safe'
    └── SafeKafkaDynamicSource.java + helpers   # source with DLQ-aware deserializer
```

---

## Contributing

PRs welcome.

- `mvn test` must pass before pushing.
- Stick to the Flink version pinned by the branch you're on. Cross-version
  changes go to `main` first, then get cherry-picked.
- Behaviour changes should land with a test pinning them.
