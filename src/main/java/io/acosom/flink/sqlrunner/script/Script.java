/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.acosom.flink.sqlrunner.script;

import org.apache.calcite.sql.SqlNode;

import java.util.Collections;
import java.util.List;

/**
 * The output of parsing a Flink SQL script: the runnable statements and a
 * sidecar list of {@link TableSpec}s describing each {@code CREATE TABLE}.
 *
 * <p>{@code statements} are ready to hand to {@code TableEnvironment.executeSql}
 * — connector-extension options like {@code auto-create.*} have been stripped.
 * The {@link TableSpec} list carries those stripped hints so an upstream
 * topic provisioner can act on them before job submission.</p>
 */
public final class Script {

    private final List<TableSpec> tableSpecs;
    private final List<SqlNode> statements;

    public Script(List<TableSpec> tableSpecs, List<SqlNode> statements) {
        this.tableSpecs = Collections.unmodifiableList(tableSpecs);
        this.statements = Collections.unmodifiableList(statements);
    }

    public List<TableSpec> getTableSpecs() {
        return tableSpecs;
    }

    public List<SqlNode> getStatements() {
        return statements;
    }
}
