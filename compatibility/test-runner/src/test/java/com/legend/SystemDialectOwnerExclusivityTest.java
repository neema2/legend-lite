// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE DIALECT OWNERS' EXCLUSIVITY OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link DialectOwnerExclusivityTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemDialectOwnerExclusivityTest extends DialectOwnerExclusivityTest {

    /** The test runner's and compatibility's tests' crossings, rows of the core's {@code CROSSINGS} ({@value #MOVED}). */
    private static final List<Crossing> CROSSINGS = List.of(
            // 2026-10-16 (registered as measured, the dialect program's Phase 6, the audit of the branch): two DuckDB
            // session tests whose subject is another database's text on that session: legend-engine's H2 SQL in an
            // executeInDb, translated for DuckDB (D2), and a connection helper whose overloads declare H2 and DuckDB
            // 6 -> 2 (2026-11-19, the stage-A batch of the compatibility program: measured 2 on A4's tree and on the merged
            // batch's, the file unchanged from main, the census's own advisory; a guard moving down only: approved by the
            // user 2026-11-19 ~20:45 ("Approved to move guards down"))
            new Crossing("test-runner/src/test/java/com/legend/exec/ExecuteInDbDuckDbTest.java", "H2", 2,
                    "legend-engine's H2 text run on a DuckDB session, translated (D2)"),
            // 2026-11-17 (F's census line A5, D's ask): ExecuteInDbDuckDbTest's edge-road cases split into their own
            // test, the edge's: the same H2 text on the same DuckDB session, translated on the edge's road
            // path moved 2026-11-30 (step 9: the edge's tests that run a test body went to compatibility/test-runner); no count moved
            new Crossing("compatibility/test-runner/src/test/java/com/legend/exec/ExecuteInDbDuckDbEdgeTest.java", "H2", 6,
                    "legend-engine's H2 text run on a DuckDB session, translated on the edge's road (B4 (ii))"));

    private static final String MOVED = "moved from the core's DialectOwnerExclusivityTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** The test runner's and compatibility's owners first (SystemDatabaseOwners), then the core's. */
    @Override
    DatabaseOwners.Owner owner(String rel, String src) {
        return SystemDatabaseOwners.of(rel, src);
    }

    @Override
    List<Crossing> crossings() {
        List<Crossing> all = new ArrayList<>(super.crossings());
        all.addAll(CROSSINGS);
        return all;
    }

    /** The owners of compatibility's test harness and of the test runner's referee copy ({@value #MOVED}). */
    @org.junit.jupiter.api.Test
    void theSystemsOwnersNameTheirOwnDatabases() {
        // (the file's path since 2026-11-26, the edition program's step 9, slice 2: the edge's test harness)
        assertEquals(Set.of("H2"), SystemDatabaseOwners.of("compatibility/test-harness/src/main/java/com/legend/compat/RawSqlBoundary.java", "")
                .databases());
        // the harness's two dialects' file owns exactly the two (2026-11-26, the same slice; the outside audit's
        // finding 3: not every database, as the edge's whole registry does)
        DatabaseOwners.Owner harness = SystemDatabaseOwners.of("compatibility/test-harness/src/main/java/com/legend/compat/HarnessText.java", "");
        assertEquals(DatabaseOwners.Kind.DIALECT, harness.kind());
        assertEquals(Set.of("DuckDB", "Postgres"), harness.databases());
        // the replay referee's copy of a seed, in the test runner, owns the referee's database alone (2026-11-30, step 9's S7)
        DatabaseOwners.Owner referee = SystemDatabaseOwners.of(SystemDatabaseOwners.REFEREE_COPY, "");
        assertEquals(DatabaseOwners.Kind.BACKEND, referee.kind());
        assertEquals(Set.of("H2"), referee.databases());
        // and the referee's backend, the harness's since the same slice, which hands out legend-engine's H2
        DatabaseOwners.Owner refereeBackend = SystemDatabaseOwners.of(SystemDatabaseOwners.REFEREE_BACKEND, "");
        assertEquals(DatabaseOwners.Kind.BACKEND, refereeBackend.kind());
        assertEquals(Set.of("H2"), refereeBackend.databases());
    }
}
