/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives {@link SqlRunnerMain} end-to-end against an in-process Flink
 * MiniCluster (created automatically by the Table API when no remote rest
 * endpoint is configured). Uses {@code table.dml-sync=true} so that
 * {@code executeSql} blocks until the bounded job completes — letting us
 * assert on the runner's exit code rather than poll for completion.
 */
class SqlRunnerScriptIT {

    @Test
    void runsABoundedDatagenToBlackholePipeline(@TempDir Path tempDir) throws Exception {
        Path sqlFile = tempDir.resolve("pipeline.sql");
        Files.writeString(sqlFile,
                "CREATE TABLE src (id BIGINT, msg STRING) WITH ("
                        + "  'connector' = 'datagen',"
                        + "  'number-of-rows' = '50',"
                        + "  'fields.id.kind' = 'sequence',"
                        + "  'fields.id.start' = '1',"
                        + "  'fields.id.end' = '50'"
                        + ");"
                        + "CREATE TABLE sink (id BIGINT, msg STRING) WITH ("
                        + "  'connector' = 'blackhole'"
                        + ");"
                        + "INSERT INTO sink SELECT id, msg FROM src;");

        Path configDir = tempDir.resolve("flink-conf");
        Files.createDirectories(configDir);
        Files.writeString(configDir.resolve("config.yaml"), "table.dml-sync: true\n");

        int exit = new CommandLine(new SqlRunnerMain()).execute(
                "--sqlfile", sqlFile.toString(),
                "--config-dir", configDir.toString());

        assertThat(exit).isZero();
    }

    @Test
    void rejectsAMissingSqlFile(@TempDir Path tempDir) {
        int exit = new CommandLine(new SqlRunnerMain()).execute(
                "--sqlfile", tempDir.resolve("does-not-exist.sql").toString());

        assertThat(exit).isNotZero();
    }

    @Test
    void rejectsBothSqlFileAndPlanFile(@TempDir Path tempDir) throws Exception {
        Path sqlFile = tempDir.resolve("a.sql");
        Path planFile = tempDir.resolve("a.json");
        Files.writeString(sqlFile, "SELECT 1;");
        Files.writeString(planFile, "{}");

        int exit = new CommandLine(new SqlRunnerMain()).execute(
                "--sqlfile", sqlFile.toString(),
                "--planfile", planFile.toString());

        assertThat(exit).isNotZero();
    }
}
