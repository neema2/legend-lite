// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.exec;

import com.legend.diagnostics.Census;

import java.util.Map;

/**
 * CENSUS: where every statement sent to a database comes from -- measurement only, printed by the corpus lanes, read
 * by no verdict. The origin is a LABEL the site that decides WHY a statement runs hands down explicitly -- on the
 * statements and the session source it passes ({@code Statements.mark}, {@code PlanSessions.Source.mark}); the runner
 * counts every statement under its label ({@link #sent}); a sender outside the runner counts itself under the label it
 * names ({@link #count}).
 *
 * <p>OPEN (step 9's S8, 2026-11-30, docs/records/step-9-PLAN-2026-11-28.md section 0c.4: a label names why a statement
 * ran, and nothing computes with it): a label is its NAME. Exec declares its own here -- a load's statements, a
 * session's setup, the system database, a probe of the database's metadata, a program's statement on its own, and the
 * residual; a module above exec declares its labels where it lives (the test runner's in {@code testexec.TestRun},
 * the SQL-text replay's in the compatibility harness), so exec names no caller. It was a closed enum of fifteen until then, seven of
 * them the test runner's or the SQL-text replay's and four dead. Nothing decides by a label but {@link #under}, over exec's own
 * two.
 */
public record StatementOrigin(String name) {

    public StatementOrigin {
        if (!name.matches("[A-Z][A-Z_]*")) {
            throw new IllegalArgumentException("a statement origin is named in capitals: '" + name + "'");
        }
    }

    /** The label {@code name}: a module's own, declared where it lives, or one a plan carries by name. */
    public static StatementOrigin named(String name) {
        return new StatementOrigin(name);
    }

    /** A load's statements (PlanRunner.seed: a program's seeds and own loads, a target's), and what a caller seeding a
     *  session runs under it (a fixture's setup). */
    public static final StatementOrigin SEED = named("SEED");
    /** Session setup: attach / use / settings / extension aliases. */
    public static final StatementOrigin SESSION = named("SESSION");
    /** The read-only system metamodel database. */
    public static final StatementOrigin SYSTEM = named("SYSTEM");
    /** A program's statement run on its own, which no site named: the weak outer mark ({@link #under}). */
    public static final StatementOrigin STATEMENT = named("STATEMENT");
    /** A metadata probe: reported columns, pivot keys. */
    public static final StatementOrigin PROBE = named("PROBE");
    /** No site claimed the statement: the census's own residual. */
    public static final StatementOrigin OTHER = named("OTHER");

    /** The origin a site names for what it runs, under {@code inForce}, the mark the caller handed down: the site's
     *  own where no site has marked it yet; {@link #STATEMENT} is the weak outer mark of a program's statement, a label
     *  a site names inside one standing over it (the rule a thread-scoped mark followed until slice 5, 2026-11-09: the
     *  mark is passed explicitly now). */
    public static StatementOrigin under(StatementOrigin inForce, StatementOrigin origin) {
        return inForce.equals(OTHER) || inForce.equals(STATEMENT) && !origin.equals(STATEMENT) ? origin : inForce;
    }

    // (the statement observer, OBSERVED and observing(), deleted 2026-11-09: process-wide mutable state a parity test
    // set; a test that compares the statements two roads send records them on the connection it hands in --
    // testbackend.RecordingConnection)

    // (planning(what) and isPlanning(), RunScope's planning scope under another name, deleted 2026-11-09: no caller --
    // planning holds its own scope, RunScope.plans)

    /** {@code sql} sent to a database under the mark in force: one round trip, its characters and its origin counted
     *  (the Census), and with -Dlegend.diagnostics's SQL dump, printed with the origin it was sent under. Refused while
     *  this thread plans ({@code RunScope.plans}). */
    public static void sent(StatementOrigin origin, String sql) {
        String planning = com.legend.base.RunScope.planningWhat();
        if (planning != null) {
            throw new IllegalStateException("a statement sent while planning " + planning + " (planning sends"
                    + " nothing): [" + origin.name().toLowerCase(java.util.Locale.ROOT) + "] "
                    + (sql.length() > 300 ? sql.substring(0, 300) + "..." : sql));
        }
        Census.inc(Census.Key.SQL_ROUND_TRIPS);
        count(origin);
        Census.add(Census.Key.SQL_CHARS, sql.length());
        if (com.legend.diagnostics.Diagnostics.dumpSql()) {
            // the trace: each statement under its execution's id (RunScope.execution), as upstream's span is tagged with it
            java.util.UUID execution = com.legend.base.RunScope.currentExecution();
            System.err.println("[sql:" + origin.name().toLowerCase(java.util.Locale.ROOT)
                    + (execution == null ? "" : " execution=" + execution) + "] " + sql);
        }
        if (com.legend.diagnostics.Diagnostics.on("sql-sizes")) {
            System.err.println("[sql-size] " + sql.length() + " " + System.getProperty("legend.test.current", "?") + " "
                    + origin.name().toLowerCase(java.util.Locale.ROOT));
        }
    }

    /** One statement sent under {@code origin} -- counted in the Census's {@code statements} family by origin name. */
    public static void count(StatementOrigin origin) {
        Census.incKeyed("statements", origin.name());
    }

    /** The statements counted under {@code origin} so far. */
    public static long counted(StatementOrigin origin) {
        return Census.keyed("statements", origin.name());
    }

    /** The counts so far, by the name of every label counted, sorted by name. */
    public static Map<String, Long> snapshot() {
        return Census.family("statements");
    }

    /** {@code name=count ...} for a snapshot (or a delta of two), by name. */
    public static String census(Map<String, Long> counts) {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            if (sb.length() > 0) {
                sb.append(' ');
            }
            sb.append(e.getKey().toLowerCase(java.util.Locale.ROOT)).append('=').append(e.getValue());
        }
        return sb.toString();
    }
}
