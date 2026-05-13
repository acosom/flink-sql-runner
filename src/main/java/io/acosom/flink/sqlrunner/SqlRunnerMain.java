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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.util.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

/**
 * Entry point. Reads the SQL script from {@code args[0]}, resolves
 * placeholders, optionally pre-provisions Kafka topics for any
 * {@code auto-create.*}-tagged CREATE TABLE, then executes the statements
 * via Flink's {@link TableEnvironment}.
 *
 * <pre>{@code
 *   java io.acosom.flink.sqlrunner.SqlRunnerMain /path/to/script.sql
 * }</pre>
 */
public final class SqlRunnerMain {

    private static final Logger LOG = LoggerFactory.getLogger(SqlRunnerMain.class);

    private SqlRunnerMain() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException(
                    "Expected exactly one argument: the path to a SQL script. Got " + args.length + ".");
        }

        String rawScript = FileUtils.readFileUtf8(new File(args[0]));
        execute(rawScript);
    }

    static void execute(String rawScript) throws Exception {
        LOG.info("Executing SQL script:\n{}", rawScript);

        ScriptParser parser = new ScriptParser();
        Script script = parser.parse(rawScript);

        TopicProvisioner provisioner = new TopicProvisioner();
        for (var spec : script.getTableSpecs()) {
            provisioner.provision(spec);
        }

        TableEnvironment tableEnv = TableEnvironment.create(new Configuration());
        for (var statement : script.getStatements()) {
            tableEnv.executeSql(statement.toString());
        }
    }
}
