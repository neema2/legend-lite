// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * THE OWNERS OF THE TEST RUNNER AND OF COMPATIBILITY (step 9's S6, count 8, 2026-11-30): the rows of the core's
 * {@link DatabaseOwners} that named a file of the test runner or of compatibility, moved here with their dated notes --
 * a path move, no owner's databases changed. {@link #of} answers for them and asks the core's table for every other
 * file; compatibility's twins of the two owner guards read it (SystemDialectOwnerExclusivityTest,
 * SystemDialectLeakRatchetTest).
 */
final class SystemDatabaseOwners {

    private SystemDatabaseOwners() {
    }

    /** The edge's test harness's sources (2026-11-26, the edition program's step 9, slice 2: legend-engine's H2 text's
     *  translation is test machinery, moved there from the edge's product sources). */
    private static final String HARNESS = "compatibility/test-harness/src/main/java/com/legend/";   // core/src/edge_harness until step 9's S5

    /** The dialect package's shared files that own a database their name does not say: the engine text's reader owns
     *  the language it reads, legend-engine's H2 (D2). */
    static final Map<String, Set<String>> NAMED_BY_ROLE = Map.of();
            // moved to the edge with the translation (Phase 6's B4 (ii), 2026-11-17), and to the edge's test harness
            // with it (2026-11-26, the edition program's step 9, slice 2)
            // (HARNESS + "compat/RawSqlBoundary.java", H2)
            // 2026-11-26 (the edition program's step 9, slice 2, the orchestrator's rulings): the tests' harness's
            // dialect registry, home of its two dialects -- the edge's DuckDB and Postgres with the corpus's two hooks,
            // moved here from the edge's own. It owns exactly those two databases: first ruled into EVERY beside
            // PureText, then corrected the same day by the outside audit's finding 3 (PureText is a whole registry,
            // this file names two databases; a third named here is a leak). The product's owner set is unchanged, and
            // PureText names no more databases than before
            // (HARNESS + "compat/HarnessText.java", DuckDB and Postgres)
            // Both rows gone with the setup-SQL build, 2026-12-05: the two files deleted, the
            // translation the product's DuckDB and Postgres dialects' own (testplan.ForeignSql, a dialect file the core's
            // DatabaseOwners holds to H2 by its name, as it held RawSqlBoundary while it sat in sql/dialect); a down move

    /** The replay referee's copy of a seed (2026-11-30, step 9's S7): made by the test runner in the referee's database,
     *  which it names ({@code database.Databases.REPLAY_REFEREE} until then, a registry this table counted as EVERY). A
     *  test backend's kind: the database a test's replay runs on, and that one alone. */
    static final String REFEREE_COPY = "test-runner/src/main/java/com/legend/testplan/RefereeCopy.java";

    /** The test planner's routing of a test's raw setup SQL and its reader of H2's text (the setup-SQL build,
     *  2026-12-05): each owns the one language it reads, H2's. */
    static final String FOREIGN_SQL = "test-runner/src/main/java/com/legend/testplan/ForeignSql.java";
    static final String SETUP_TEXT_READER = "test-runner/src/main/java/com/legend/testplan/SetupTextReader.java";

    /** The replay referee's backend, compatibility's test harness's since step 9's S7 (2026-11-30): the interface whose
     *  one instance, {@code EngineH2Referee}, it hands out ({@code RefereeBackend.instance()}, where the core's {@code
     *  TestBackends.referee()} was). A test backend's kind, as {@link #REFEREE_COPY}: the referee's database, H2. */
    static final String REFEREE_BACKEND =
            "compatibility/test-harness/src/test/java/com/legend/testbackend/RefereeBackend.java";

    /** Every database's tests here: the data delivery matrix, and the edge's spelling hook's test (the core's EVERY rows
     *  until step 9's S6, count 8, 2026-11-30; the hook's test sat at its core path in the row, compatibility's since
     *  step 9's S5). */
    private static final List<String> EVERY = List.of(
            // 2026-11-10, docs/DATA_DELIVERY_DESIGN_2026_11_10.md A1: the data delivery matrix, which runs every door and
            // data kind on each in-process database (and its Postgres leg) by design, its expectations each database's
            // reading of a file or a payload, as ConnectorsTest compares their connectors
            // path moved 2026-11-30 (step 9: the edge's tests that run a test body went to compatibility/test-runner); no count moved
            "compatibility/test-runner/src/test/java/com/legend/integration/DataDeliveryMatrixTest.java",
            // 2026-12-01, A10 of step 8 (the comparison's canaries, the independent audit's S7): a door with a planted
            // dialect leak, which subclasses one database's dialect (DuckDB's) to plant it, by design (the core's row
            // until round 1's final audit, B1, the same day, moved here with the file)
            "compatibility/test-runner/src/test/java/com/legend/doorparitycanary/DoorParityCanaryTest.java",
            // 2026-11-12 (phase D's D1.0, the spelling hook): the edge's dialect registry's test, which compares every
            // database's spellings by design
            "compatibility/test-runner/src/test/java/com/legend/integration/EdgeSpellingHookTest.java",
            // the system's architecture rules (step 9's S6, count 8, 2026-11-30), whose rules name the dialects they hold
            // apart as the core's ArchitectureTest's do (an EVERY row of the core's table)
            "compatibility/test-runner/src/test/java/com/legend/SystemArchitectureTest.java",
            // 2026-12-05, the setup-SQL build: the test planner's routing of a test's raw setup SQL, tested on the databases
            // whose dialects write the tree it reads (their names, keywords, types, and the refusals S181 rules)
            "test-runner/src/test/java/com/legend/testplan/ForeignSqlTest.java");

    /** The owner {@code rel} is, as the core's {@link DatabaseOwners#of} answers, these rows first. */
    static DatabaseOwners.Owner of(String rel, String source) {
        if (EVERY.stream().anyMatch(rel::startsWith)) {
            return new DatabaseOwners.Owner(DatabaseOwners.Kind.EVERY, DatabaseOwners.DATABASES.keySet());
        }
        // legend-engine's H2 text translation (Phase 6's B4 (ii), 2026-11-17: moved from sql/dialect to the edge, owning
        // the language it reads as it did there; 2026-11-26, the edition program's step 9, slice 2: moved to the edge's
        // test harness, the same owner) and the harness's two dialects' file, an owner of the two it names
        if (NAMED_BY_ROLE.containsKey(rel)) {
            Set<String> own = DatabaseOwners.ownAndParent(rel, source);
            own.addAll(NAMED_BY_ROLE.get(rel));
            return new DatabaseOwners.Owner(DatabaseOwners.Kind.DIALECT, own);
        }
        // the test planner's reading of a test's raw setup text written for H2 (the setup-SQL build, 2026-12-05): an input
        // language's owner, H2's, the one language it reads -- the place the deleted RawSqlBoundary's H2 row stood
        if (rel.equals(FOREIGN_SQL) || rel.equals(SETUP_TEXT_READER)) {
            return new DatabaseOwners.Owner(DatabaseOwners.Kind.INPUT_LANGUAGE, Set.of("H2"));
        }
        if (rel.equals(REFEREE_COPY) || rel.equals(REFEREE_BACKEND)) {
            return new DatabaseOwners.Owner(DatabaseOwners.Kind.BACKEND, Set.of("H2"));
        }
        return DatabaseOwners.of(rel, source);
    }
}
