/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exercises {@link SqlRunnerMain}'s JSON compiled-plan branch.
 *
 * <p>First we compile a tiny bounded {@code datagen -> blackhole} pipeline to a
 * JSON plan via a throwaway {@link TableEnvironment}, then point the runner at
 * the plan file and assert it executes cleanly. {@code table.dml-sync=true} on
 * the runner side blocks until the loaded plan finishes.</p>
 */
class SqlRunnerPlanIT {

    @Test
    void executesACompiledJsonPlan(@TempDir Path tempDir) throws Exception {
        Path planFile = tempDir.resolve("pipeline.json");
        compilePlanTo(planFile);

        Path configDir = tempDir.resolve("flink-conf");
        Files.createDirectories(configDir);
        Files.writeString(configDir.resolve("config.yaml"), "table.dml-sync: true\n");

        int exit = new CommandLine(new SqlRunnerMain()).execute(
                "--planfile", planFile.toString(),
                "--config-dir", configDir.toString());

        assertThat(exit).isZero();
        assertThat(planFile).exists();
    }

    private static void compilePlanTo(Path planFile) {
        TableEnvironment tableEnv = TableEnvironment.create(new Configuration());
        tableEnv.executeSql(
                "CREATE TABLE src (id BIGINT, msg STRING) WITH ("
                        + "  'connector' = 'datagen',"
                        + "  'number-of-rows' = '10',"
                        + "  'fields.id.kind' = 'sequence',"
                        + "  'fields.id.start' = '1',"
                        + "  'fields.id.end' = '10'"
                        + ")");
        tableEnv.executeSql(
                "CREATE TABLE sink (id BIGINT, msg STRING) WITH ("
                        + "  'connector' = 'blackhole'"
                        + ")");
        tableEnv.compilePlanSql("INSERT INTO sink SELECT id, msg FROM src")
                .writeToFile(planFile.toFile());
    }
}
