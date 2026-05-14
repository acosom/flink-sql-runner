/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner;

import io.acosom.flink.sqlrunner.kafka.TopicProvisioner;
import io.acosom.flink.sqlrunner.script.Script;
import io.acosom.flink.sqlrunner.script.ScriptParser;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExecutionOptions;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.util.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.Callable;
import java.util.stream.Stream;

/**
 * Entry point. Accepts either a raw SQL script (<code>--sqlfile</code>) or a
 * pre-compiled Flink plan (<code>--planfile</code>) and executes it.
 *
 * <p>Optionally loads UDF JARs from a directory (<code>--udfpath</code>),
 * applies an execution mode (<code>--mode</code>), and reads cluster-style
 * Flink configuration from a directory (<code>--config-dir</code>).</p>
 *
 * <p>For SQL-script mode, the runner also resolves <code>@@VAR@@</code>
 * placeholders against the environment, and pre-provisions Kafka topics for
 * any <code>auto-create.*</code>-hinted CREATE TABLE statements.</p>
 */
@Command(
        name = "flink-sql-runner",
        mixinStandardHelpOptions = true,
        description = "Runs a Flink SQL script or compiled plan via the Table API.")
public final class SqlRunnerMain implements Callable<Integer> {

    private static final Logger LOG = LoggerFactory.getLogger(SqlRunnerMain.class);

    @Option(names = {"-s", "--sqlfile"}, description = "Path to a SQL script to execute.")
    String sqlFile;

    @Option(names = {"-p", "--planfile"}, description = "Path to a compiled JSON plan to execute.")
    String planFile;

    @Option(names = {"-c", "--config-dir"}, description = "Directory containing Flink configuration YAML.")
    String configDir;

    @Option(names = {"-u", "--udfpath"}, description = "Directory of UDF JARs to add to the table environment.")
    String udfPath;

    @Option(names = {"-m", "--mode"}, defaultValue = "STREAMING",
            description = "Flink execution mode: STREAMING (default), BATCH, AUTOMATIC.")
    RuntimeExecutionMode mode;

    public static void main(String[] args) {
        int exit = new CommandLine(new SqlRunnerMain()).execute(args);
        if (exit != 0) {
            System.exit(exit);
        }
    }

    @Override
    public Integer call() throws Exception {
        if ((sqlFile == null) == (planFile == null)) {
            throw new IllegalArgumentException(
                    "Exactly one of --sqlfile or --planfile must be provided.");
        }

        Configuration config = loadFlinkConfig(configDir);
        config.set(ExecutionOptions.RUNTIME_MODE, mode);

        TableEnvironment tableEnv = TableEnvironment.create(config);
        addUdfJars(tableEnv, udfPath);

        if (sqlFile != null) {
            runSqlScript(tableEnv, sqlFile);
        } else {
            runCompiledPlan(tableEnv, planFile);
        }
        return 0;
    }

    private static void runSqlScript(TableEnvironment tableEnv, String sqlFilePath) throws Exception {
        String rawScript = FileUtils.readFileUtf8(new File(sqlFilePath));
        LOG.info("Executing SQL script {}", sqlFilePath);

        Script script = new ScriptParser().parse(rawScript);

        TopicProvisioner provisioner = new TopicProvisioner();
        for (var spec : script.getTableSpecs()) {
            provisioner.provision(spec);
        }

        for (var statement : script.getStatements()) {
            tableEnv.executeSql(statement.toString());
        }
    }

    private static void runCompiledPlan(TableEnvironment tableEnv, String planFilePath) {
        LOG.info("Executing compiled plan {}", planFilePath);
        tableEnv.loadPlan(org.apache.flink.table.api.PlanReference.fromFile(planFilePath))
                .execute();
    }

    private static void addUdfJars(TableEnvironment tableEnv, String udfPath) throws Exception {
        if (udfPath == null) {
            return;
        }
        Path dir = Paths.get(udfPath);
        if (!Files.isDirectory(dir)) {
            LOG.warn("UDF path {} is not a directory; skipping.", udfPath);
            return;
        }
        try (Stream<Path> entries = Files.list(dir)) {
            entries.filter(p -> p.toString().endsWith(".jar"))
                    .forEach(jar -> {
                        LOG.info("Adding UDF JAR {}", jar);
                        tableEnv.executeSql(String.format("ADD JAR '%s'", jar.toAbsolutePath()));
                    });
        }
    }

    private static Configuration loadFlinkConfig(String configDir) {
        if (configDir == null) {
            return new Configuration();
        }
        return org.apache.flink.configuration.GlobalConfiguration.loadConfiguration(configDir);
    }
}
