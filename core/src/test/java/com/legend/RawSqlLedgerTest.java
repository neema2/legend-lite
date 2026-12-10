// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * F1.6 — the R0 rule as a shrink-only ledger (Charter C5.2).
 * {@code RawSqlBoundary}'s (deleted by the setup-SQL build, 2026-12-05) contract was "text-level translation of
 * corpus-AUTHORED statements only … never against platform-GENERATED
 * SQL" — and at the F0.1 baseline the contract is not yet true: the
 * translation entry ({@code h2ToDuckDb}) has TWO callers, one clean and
 * one mixed. This ledger pins the caller set so it can only shrink;
 * F7.4 (spell model-derived DDL correctly the first time) drives it to
 * the single legitimate entry and THEN the contract becomes true.
 *
 * <p>Ledger, with text-origin classification:
 * <ul>
 *   <li>{@code StatementExecutor.adaptRaw} (then; {@code CsvSeed.adaptRaw} now, below) — the executeInDb SQL
 *       argument: corpus-AUTHORED test text. LEGITIMATE (origin is
 *       another dialect; adaptation is the boundary's charter).</li>
 *   <li>{@code rcorpus/Runner} seed replay — MIXED: corpus-authored
 *       setup statements AND Java-generated DDL
 *       ({@code Ddl.setUpDataSqlsText} output -- {@code edge.EngineSeedText}'s since 2026-11-18, which S4's loop spells
 *       H2-style ON PURPOSE so the boundary can rewrite it). The
 *       Java-generated share is the F7.4 work item; when it lands this
 *       entry becomes corpus-only and the ledger does NOT shrink —
 *       the FEED narrows instead (verified by F7.4's acceptance).</li>
 * </ul>
 */
@Tag("guardrail")
class RawSqlLedgerTest {

    // F6.6: HostEval joined — the executeInDb READ path adapts the SAME
    // corpus-authored raw H2 the write path does, before running it on
    // the ambient session (the R0 contract holds: corpus-authored text
    // only, now symmetrically on both directions of the boundary).
    // F7.4: Runner LEFT — module DDL is model-derived and is now spelled
    // for its target directly (Ddl.createTable duck flavor); only
    // corpus-AUTHORED text crosses the translator, which is the stated
    // contract, true at last.
    // (the one caller, the tests' harness's DuckDB and Postgres raw arms, HarnessText 2: compatibility's, with its
    // history, SystemRawSqlLedgerTest since step 9's S6, count 8, 2026-11-30 -- no core source called the translation
    // until the one-edition program's raw-SQL build, 2026-12-04)
    // The setup-SQL build, 2026-12-05 (the spike audit's verdict, design B; the user's "okay" to piece 3 of the one-edition
    // close-out: "adapted by the target database's SQL writer, the planner only carrying"): NO text-level translation is
    // left anywhere. The harness's (compat.RawSqlBoundary.translated, called by HarnessText's DuckDB and Postgres raw
    // arms, 2, compatibility's row) is deleted with SqlDialect.raw; build 8's move of it into the product
    // (sql.dialect.H2Text.adapted) never landed. A test's text written for H2, where its plan runs on another database,
    // is READ into the product's DDL/DML tree (testplan.SetupTextReader) and written by that database's dialect
    // (testplan.ForeignSql): a tree, not a rewrite. The ledger is empty, and the pattern keeps every old name of the
    // translation, so none comes back unseen.
    private static final Map<String, Integer> LEDGER = Map.of();

    /** The translation's entries, every name it has had: {@code RawSqlBoundary.translated} (the harness's, until the
     *  setup-SQL build, 2026-12-05), {@code H2Text.adapted} (build 8's, never landed). */
    private static final Pattern SITE =
            Pattern.compile("(RawSqlBoundary|H2Text)(\\.|::)(translated|adapted)");

    /** {@code LEDGER}, as this run reads it: the core's (compatibility's guard target adds the test runner's and
     *  compatibility's rows: step 9's S6, count 8, 2026-11-30). */
    Map<String, Integer> ledger() {
        return LEDGER;
    }

    @Test
    void rawSqlTranslationCallersAreLedgered() throws IOException {
        Map<String, Integer> found = new TreeMap<>();
        for (String root : new String[] {"core/src/main/java", "core/src/main/duckdb", "core/src/edge_harness/java",
                "core/src/test/java"}) {
            try (Stream<Path> files = SourceFiles.underWithMoved(root).stream()) {
                for (Path f : files
                        .filter(p -> p.toString().endsWith(".java"))
                        .filter(p -> !p.getFileName().toString()
                                .equals("RawSqlLedgerTest.java"))
                        .toList()) {
                    Matcher m = SITE.matcher(Files.readString(f)
                            .replaceAll("//.*", "")
                            .replaceAll("(?s)/\\*.*?\\*/", ""));
                    int n = 0;
                    while (m.find()) {
                        n++;
                    }
                    if (n > 0) {
                        found.put(f.getFileName().toString(), n);
                    }
                }
            }
        }
        assertEquals(new TreeMap<>(ledger()), found,
                "the text-level translation of raw SQL came back — the R0"
                + " contract admits corpus-AUTHORED text only; a new"
                + " caller is a violation, a removed caller shrinks the"
                + " ledger (F7.4 narrows Runner's feed, not this list)");
    }

    /** THE RawSql QUARANTINE (One-Platform Plan Phase 1, user-ratified
     * 2026-08-18): {@code SqlSource.RawSql} carries corpus/user-AUTHORED
     * SQL text as a relation source — it must NEVER become a smuggling
     * channel for platform-composed SQL past the compiler. Exact
     * construction-site register, both directions; the companion
     * ArchitectureTest bytecode rule enforces the same boundary below
     * source level, and the SQL-text ratchet patrols the composition
     * side. */
    private static final Map<String, Integer> RAW_SOURCE_CTORS = Map.of(
            // GridProbe.java 1 -> gone (2026-10-30, the planner-driver seam program's S3c): the LIMIT-0 schema
            // probe deleted with the stamp it fed; a raw grid's columns are read when the plan runs
            // Phase 1c: the compiler's TypedRawSqlRelation lowering,
            // carrying the AUTHORED text from the typed node verbatim
            "Lowerer.java", 1,
            // RawSqlAdapt.java 1 -> gone (2026-10-13, the dialect program's Phase 1c): a RawSql carries the
            // database its text is written for, and the renderer translates it in place (SqlDialect.raw)
            // leg 3.4 step 2 (2026-09-20): AliasPrefix REWRAPS an existing RawSql
            // under the frame body's alias prefix — the authored text verbatim
            "AliasPrefix.java", 1,
            // 2026-10-18, the plan path program's step 1b (docs/PLAN_PATH_PROGRAM_2026_10_17.md §3): MirJson.readSource rebuilds a RawSql from the plan's JSON exactly as the planner wrote
            // it (the typed tree read back); it composes no text -- the plan's statement is executable anyway
            "MirJson.java", 1);

    @Test
    void rawSqlSourceConstructionIsQuarantined() throws IOException {
        Pattern ctor = Pattern.compile("new SqlSource\\.RawSql\\(");
        Map<String, Integer> found = new TreeMap<>();
        for (String root : new String[] {"core/src/main/java", "core/src/main/duckdb", "core/src/test/java"}) {
            try (Stream<Path> files = SourceFiles.underWithMoved(root).stream()) {
                for (Path f : files
                        .filter(p -> p.toString().endsWith(".java"))
                        .filter(p -> !p.getFileName().toString()
                                .equals("RawSqlLedgerTest.java"))
                        .toList()) {
                    Matcher m = ctor.matcher(Files.readString(f)
                            .replaceAll("//.*", "")
                            .replaceAll("(?s)/\\*.*?\\*/", ""));
                    int n = 0;
                    while (m.find()) {
                        n++;
                    }
                    if (n > 0) {
                        found.put(f.getFileName().toString(), n);
                    }
                }
            }
        }
        assertEquals(new TreeMap<>(RAW_SOURCE_CTORS), found,
                "SqlSource.RawSql construction site set moved — RawSql"
                + " carries AUTHORED text through the chartered seam"
                + " (ResultNav) only; wrapping platform-composed SQL in"
                + " it is smuggling past the compiler");
    }
}
