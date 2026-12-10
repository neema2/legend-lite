// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


/**
 * THE SQL-TEXT RATCHET OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link SqlTextRatchetTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemSqlTextRatchetTest extends SqlTextRatchetTest {

    private static final String MOVED = "moved from the core's SqlTextRatchetTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> register() {
        java.util.Map<String, Integer> all = new java.util.LinkedHashMap<>(super.register());
            // (StatementExecutor.java, BodyDriver since 2026-10-29: its two sites were the record-only PRIMARY KEY
            // ALTER strings of a write-only meta ledger — deleted in batch 137)
            // (LineageTreeVerdicts.java: its one site — the tree-print → rows
            // query, DuckDB-only — DELETED in task #14 leg 1, 2026-09-21: the
            // golden print is brought to its lines at compile time and the
            // ordinary collection verdict judges them against the prelude's
            // own rows)
            // batch 67 (2026-09-05): the exec-read arm RECOGNIZES the engine's
            // population statement (`select distinct <col> from <table>`) in
            // a GOLDEN — a referee's read of the spec text's shape (the let
            // it populates supplies our rows), never an emission of ours.
            // (moved 2026-11-09, slice 5: the driver deleted; the recognizer is one of the helpers both halves call, the
            // test plan's Verdicts -- the planner and the run's text arm read it alike)
            // (moved 2026-11-18, J33: the recognizer is the edge's, SqlTextReferee -- only the SQL-text arm and its run call it)
            all.put("compat/SqlTextReferee.java", 1);
            // 2026-12-05, the setup-SQL build: the test planner's reader of a test's text written for H2 -- its three sites are
            // its refusals' words, naming the statement it does not read (a CREATE TABLE IF NOT EXISTS, a DROP without IF
            // EXISTS, an INSERT ... SELECT); it emits no SQL, it reads text into the product's tree, which the dialect writes;
            // accepted by the user 2026-12-06, RULINGS item 27 (on claude/c07-wip-z7trsb), "Okay"
            all.put("testplan/SetupTextReader.java", 3);
        return all;
    }

    // (exempt(rel): compat/RawSqlBoundary.java, the tests' harness's raw-statement translation, legend-engine's H2 text,
    // a dialect's hook read where it stood since step 9's S3, 2026-11-30: deleted with the setup-SQL build, 2026-12-05 -- and no
    // translation took its place: the test planner reads such a text into the product's tree, testplan.ForeignSql; a shrink)
}
