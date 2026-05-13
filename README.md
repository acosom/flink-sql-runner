# flink-sql-runner

A standalone Flink job that loads a `.sql` script from disk and executes its
statements against a Flink `TableEnvironment`. Designed to be deployed once
and pointed at any number of SQL pipelines without per-pipeline Java code.

Two value-add features beyond plain `tEnv.executeSql(...)`:

- **`@@VARIABLE@@` placeholder resolution** — substitute environment variables
  into the script at runtime. Single quotes inside values are escaped so the
  result stays safe inside SQL string literals.
- **Auto-create Kafka topics** declared via `auto-create.*` hint properties on
  a `CREATE TABLE`. Hints are stripped before the statement reaches Flink so
  the planner doesn't complain about unknown options.

License: Apache 2.0.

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
java io.acosom.flink.sqlrunner.SqlRunnerMain /opt/flink/sql/my-pipeline.sql
```

In a Flink Kubernetes Operator `FlinkDeployment`, point the job spec at the
runner JAR and pass the path to your mounted SQL file as the single argument:

```yaml
spec:
  jarURI: local:///opt/flink/usrlib/flink-sql-runner.jar
  entryClass: io.acosom.flink.sqlrunner.SqlRunnerMain
  args:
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
- `flink-connector-kafka` + `flink-avro` + `flink-avro-confluent-registry` so
  user SQL can reference Kafka tables with Avro / Schema Registry encoding
- Commons-lang3

**Not included** by default:
- `flink-protobuf` — add to your fork if your SQL uses `'format' = 'protobuf'`
- Other Flink format/connector modules — add as needed

---

## Project structure

```
src/main/java/io/acosom/flink/sqlrunner/
├── SqlRunnerMain.java                  # CLI entry point
├── script/
│   ├── ScriptParser.java               # Calcite parse + table-spec extraction
│   ├── Script.java                     # parsed statements + sidecar table specs
│   └── TableSpec.java                  # one CREATE TABLE's distilled info
├── template/
│   └── PlaceholderResolver.java        # @@VAR@@ substitution
└── kafka/
    └── TopicProvisioner.java           # acts on auto-create.* hints via Kafka AdminClient
```

---

## Contributing

PRs welcome.

- `mvn test` must pass before pushing.
- Stick to the Flink version pinned by the branch you're on. Cross-version
  changes go to `main` first, then get cherry-picked.
- Behaviour changes should land with a test pinning them.
