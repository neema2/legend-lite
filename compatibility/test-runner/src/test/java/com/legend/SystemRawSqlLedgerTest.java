// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


/**
 * THE RAW-SQL LEDGER OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link RawSqlLedgerTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemRawSqlLedgerTest extends RawSqlLedgerTest {

    /** The callers of {@code RawSqlBoundary.translated}, the core's {@code LEDGER} rows ({@value #MOVED}); empty
     *  since the one-edition program's raw-SQL build, 2026-12-04 (below). */
    private static final java.util.Map<String, Integer> LEDGER = java.util.Map.of();
    // (HarnessText.java 2, with its history:
    // CsvSeed.adaptRaw: the raw-statement boundary, moved from StatementExecutor (BodyDriver since 2026-10-29)
    // (2026-09-27) with the setup loop it serves (CsvSeed.run); the executor's
    // raw effects call it -- one site still
    // 2026-10-08: CsvSeed/Ddl/RowLoad text half moved exec -> setup, execution plan boundary step 2's opening
    // piece; docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §9: adaptRaw is in setup/CsvSeed.java now
    // (CsvSeed.planned calls it; exec.SetupRunner did until the doors, 2026-10-29); same file name, one site
    // 2026-10-13 (the dialect program's Phase 1c, decision D2): CsvSeed.adaptRaw and the RawSqlAdapt pass are
    // gone. Raw text is translated only when its connection declares the engine's H2, and only through the
    // dialect that runs it (SqlDialect.raw -> fromEngineText): DuckDB's is the one h2ToDuckDb call (Postgres's
    // flavor is RawSqlBoundary.h2ToPostgres, inside the boundary)
    // 2026-10-15 (the dialect program's owner guard, docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md D9-D11):
    // the boundary named DuckDB and Postgres to branch on them (h2ToDuckDb, h2ToPostgres). It is one
    // translation now, RawSqlBoundary.translated, and each dialect passes what is its own (its column types,
    // its folding of a bare name): DuckDB's call and Postgres's, the same two translations as before
    // 2026-11-17 (Phase 6's B4 (ii), the orchestrator's ruling (a)): the product runs a raw statement as written,
    // as legend-engine does; the translation is the edge's, its DuckDB and Postgres dialects' raw arms
    // (edge.PureText.DuckDb, PureText.Postgres) -- the same two translations, one file
    // 2026-11-26 (the edition program's step 9, slice 2): the two raw arms moved to the tests' harness's DuckDB
    // and Postgres (HarnessText, core/src/edge_harness, read below since) -- the same two translations, one
    // file; the edge's own dialects run a raw statement as written, as the product's do
    // 2026-12-04 (the one-edition program's raw-SQL build): HarnessText and RawSqlBoundary deleted, the
    // translation the product's own (sql.dialect.H2Text.adapted, called by DuckDb's and Postgres's raw arms):
    // the row moved back to the core's LEDGER, DuckDb.java 1 and Postgres.java 1 -- a move, the system's count 2
    // before and after)

    private static final String MOVED = "moved from the core's RawSqlLedgerTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> ledger() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.ledger());
        all.putAll(LEDGER);
        return all;
    }
}
