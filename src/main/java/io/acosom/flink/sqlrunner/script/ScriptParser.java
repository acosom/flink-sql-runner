/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.script;

import io.acosom.flink.sqlrunner.template.PlaceholderResolver;
import org.apache.calcite.config.Lex;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.flink.sql.parser.ddl.SqlCreateTable;
import org.apache.flink.sql.parser.ddl.SqlTableOption;
import org.apache.flink.sql.parser.impl.FlinkSqlParserImpl;
import org.apache.flink.sql.parser.validate.FlinkSqlConformance;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses a raw Flink SQL script into a {@link Script}:
 * <ol>
 *   <li>Resolves {@code @@VAR@@} placeholders against the environment.</li>
 *   <li>Parses statements using Flink's Calcite-based SQL parser.</li>
 *   <li>For every {@code CREATE TABLE}, extracts a {@link TableSpec} from its
 *       {@code WITH (...)} options and strips any {@code auto-create.*} hint
 *       properties (Flink would otherwise reject them as unknown).</li>
 * </ol>
 */
public final class ScriptParser {

    private static final String PREFIX_PROPERTIES = "properties.";
    private static final String PREFIX_AUTO_CREATE_CONFIG = "auto-create.config.";

    private final SqlParser.Config calciteConfig;

    public ScriptParser() {
        // Manual parser config — re-using the one inside TableEnvironmentImpl
        // creates classloading conflicts when the runner ships as a fat JAR.
        this.calciteConfig = SqlParser.config()
                .withParserFactory(FlinkSqlParserImpl.FACTORY)
                .withConformance(FlinkSqlConformance.DEFAULT)
                .withLex(Lex.JAVA)
                .withIdentifierMaxLength(256);
    }

    public Script parse(String rawScript) throws SqlParseException {
        String resolved = PlaceholderResolver.resolve(rawScript);
        SqlNodeList statementList = SqlParser.create(resolved, calciteConfig).parseStmtList();

        List<SqlNode> statements = new ArrayList<>(statementList.size());
        List<TableSpec> tableSpecs = new ArrayList<>();

        for (SqlNode node : statementList) {
            if (node.getKind() == SqlKind.CREATE_TABLE) {
                SqlCreateTable createTable = (SqlCreateTable) node;
                tableSpecs.add(extractTableSpec(createTable.getPropertyList()));
                statements.add(stripAutoCreateHints(createTable));
            } else {
                statements.add(node);
            }
        }
        return new Script(tableSpecs, statements);
    }

    private static TableSpec extractTableSpec(SqlNodeList options) {
        TableSpec.Builder b = TableSpec.builder();
        for (SqlNode option : options) {
            SqlTableOption opt = (SqlTableOption) option;
            String key = opt.getKeyString();
            String value = opt.getValueString();

            switch (key) {
                case "connector":
                    b.connector(value);
                    break;
                case "topic":
                    b.topicName(value);
                    break;
                case "auto-create.enable":
                    b.autoCreateEnabled("true".equals(value));
                    break;
                case "auto-create.partitions":
                    b.autoCreatePartitions(Integer.parseInt(value));
                    break;
                case "auto-create.replication-factor":
                    b.autoCreateReplicationFactor(Short.parseShort(value));
                    break;
                default:
                    if (key.startsWith(PREFIX_PROPERTIES)) {
                        b.brokerProperty(key.substring(PREFIX_PROPERTIES.length()), value);
                    } else if (key.startsWith(PREFIX_AUTO_CREATE_CONFIG)) {
                        b.topicConfigEntry(key.substring(PREFIX_AUTO_CREATE_CONFIG.length()), value);
                    }
                    break;
            }
        }
        return b.build();
    }

    /**
     * Removes {@code auto-create.*} entries from a {@code CREATE TABLE}'s
     * options so Flink's planner doesn't complain about unknown keys.
     */
    private static SqlCreateTable stripAutoCreateHints(SqlCreateTable createTable) {
        SqlNodeList properties = createTable.getPropertyList();
        properties.removeIf(node ->
                node instanceof SqlTableOption
                && ((SqlTableOption) node).getKeyString().startsWith("auto-create."));
        return createTable;
    }
}
