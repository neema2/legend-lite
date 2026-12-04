// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.executionplan.ExecutionPlan;

import java.util.List;

/**
 * A PLAN'S TARGET AS ITS DIALECT WRITES IT (C2, 2026-11-12, D4: the charter's A3(c)): the database, the statements every
 * connection to it runs first ({@code SqlDialect.sessionSetup}), its loads, and the two statements exec sends after a
 * failure to read back a raise the database keeps in the session ({@code SqlDialect.raiseReadBack}: MariaDB's and
 * MySQL's), the settings its database must have ({@code SqlDialect.databaseSettings}: H2's), and the statements a host
 * opens, commits and rolls back a transaction with ({@code HostOperations.transaction}: DuckDB's; the re-audit's S8) --
 * every fact the dialect decides, written into the plan, so exec sends nothing the plan does not carry.
 */
public final class Targets {

    private Targets() {
    }

    /** {@code database}'s target as {@code dialect} writes it, establishing {@code loads}. */
    public static ExecutionPlan.Target of(ExecutionPlan.Database database, com.legend.sql.dialect.SqlDialect dialect,
            List<ExecutionPlan.Load> loads) {
        // ONE TARGET (piece 2's spike, the target rule): a database the platform makes answers the same on every run, a
        // product's query on it as a test body's (DuckDB's one thread: the user's to rule, it is the product's speed)
        List<String> session = new java.util.ArrayList<>(dialect.sessionSetup());
        if (madeInProcess(database)) {
            session.addAll(dialect.repeatableSessionSetup());
        }
        return new ExecutionPlan.Target(database, session, loads, readBack(dialect),
                settings(database, dialect), transaction(dialect));
    }

    /** The settings {@code database}'s target declares: the dialect's, where the platform MAKES the database (its own
     *  engine, the catalog, an in-memory database a connection names); the database's own -- none written, none read
     *  back -- where a connection DECLARES one the platform does not make (an H2 file, a server), which is never
     *  modified (the third re-audit's MUST-FIX 2, 2026-11-12: until then the dialect's were written on its URL, and H2
     *  applied them to the whole database); null where the dialect declares none. */
    static ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings(ExecutionPlan.Database database,
            com.legend.sql.dialect.SqlDialect dialect) {
        ExecutionPlan.DatabaseSettings declared = settings(dialect);
        if (declared == null) {
            return null;
        }
        return madeInProcess(database) ? declared : ExecutionPlan.DatabaseSettings.THE_DATABASES_OWN;
    }

    /** Whether this process makes {@code database}, in memory: its own engine, the catalog, or a connection's in-memory
     *  database ({@code ConnectionSpecification.madeInProcess}); a file, a server or a warehouse a connection declares
     *  is the user's, never modified. */
    static boolean madeInProcess(ExecutionPlan.Database database) {
        return switch (database) {
            case ExecutionPlan.Database.Platform p -> true;
            case ExecutionPlan.Database.System s -> true;
            case ExecutionPlan.Database.Declared d ->
                    com.legend.executionplan.ConnectionSpecification.madeInProcess(d.connection().specification());
        };
    }

    /** {@code database}'s REPEATABLE target, as {@code dialect} writes it: {@link #of}'s, its session statements
     *  followed by the dialect's repeatable session statements ({@code SqlDialect.repeatableSessionSetup}: DuckDB's one
     *  thread, G10, the compatibility owner's ruling of 2026-11-19) where the platform makes the database -- a target of
     *  its own, so a plan that must answer the same on every run (a test body's) never shares a product plan's session;
     *  a database a connection declares (a file) runs as it is. Named for what it is since step 9's S9 (2026-11-30;
     *  until then {@code forTest}). */
    public static ExecutionPlan.Target repeatable(ExecutionPlan.Database database,
            com.legend.sql.dialect.SqlDialect dialect) {
        List<String> session = new java.util.ArrayList<>(dialect.sessionSetup());
        // only where the platform MAKES the database (its own engine, the catalog, a connection's in-memory database):
        // a file, a server or a warehouse a connection declares is the user's, never modified, as its settings
        // (settings, above) -- DuckDB's threads is the database's own setting, and a file a product plan reads in the
        // same process would share it (PR #127's review, 2026-11-19)
        if (madeInProcess(database)) {
            session.addAll(dialect.repeatableSessionSetup());
        }
        return new ExecutionPlan.Target(database, session, List.of(), readBack(dialect), settings(database, dialect),
                transaction(dialect));
    }

    /** {@code database}'s target as {@code dialect} writes it, with no load. */
    public static ExecutionPlan.Target of(ExecutionPlan.Database database, com.legend.sql.dialect.SqlDialect dialect) {
        return of(database, dialect, List.of());
    }

    /** The settings {@code dialect} declares its database must have, as plan data; null where it needs none. */
    static ExecutionPlan.@com.legend.base.Nullable DatabaseSettings settings(com.legend.sql.dialect.SqlDialect dialect) {
        com.legend.sql.dialect.SqlDialect.DatabaseSettings declared = dialect.databaseSettings();
        return declared == null ? null : new ExecutionPlan.DatabaseSettings(declared.required().stream()
                .map(s -> new ExecutionPlan.Setting(s.name(), s.value())).toList(), declared.readBack());
    }

    /** The transaction a host opens on {@code dialect}'s database, as plan data (the re-audit's S8, 2026-11-12: a run
     *  never asks for it); null where no host runs a plan there. */
    static ExecutionPlan.@com.legend.base.Nullable Transaction transaction(com.legend.sql.dialect.SqlDialect dialect) {
        com.legend.sql.dialect.HostOperations.TransactionStatements spelled =
                com.legend.sql.dialect.HostOperations.of(dialect).transaction();
        return spelled == null ? null
                : new ExecutionPlan.Transaction(spelled.begin(), spelled.commit(), spelled.rollback());
    }

    /** The read-back {@code dialect} declares, as plan data; null where its database's errors carry a raise. */
    static ExecutionPlan.@com.legend.base.Nullable RaiseReadBack readBack(com.legend.sql.dialect.SqlDialect dialect) {
        com.legend.sql.dialect.SqlDialect.RaiseReadBack declared = dialect.raiseReadBack();
        return declared == null ? null : new ExecutionPlan.RaiseReadBack(declared.read(), declared.reset());
    }
}
