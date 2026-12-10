// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.HashMap;
import java.util.Map;

/**
 * THE FIXTURES' WRITE CENSUS OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link FixtureWriteCensusTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemFixtureWriteCensusTest extends FixtureWriteCensusTest {

    /** The test runner's and compatibility's test files' literal write sends ({@value #MOVED}). */
    private static final Map<String, Integer> PINNED = Map.ofEntries(
            // path moved 2026-11-30 (step 9: the edge's tests that run a test body went to compatibility/test-runner); no count moved
            Map.entry("compatibility/test-runner/src/test/java/com/legend/AssertVerdictSpliceTest.java", 2),
            // path moved 2026-11-30 (step 9: the edge's tests that run a test body went to compatibility/test-runner); no count moved
            Map.entry("compatibility/test-runner/src/test/java/com/legend/DecimalKindsTest.java", 2),
            // (2026-11-30, step 9's S10: moved with the canon wrap it tests to the test runner's tests -- a path move)
            Map.entry("test-runner/src/test/java/com/legend/testplan/WireDecidedCellTest.java", 6),
            // 2026-11-11, the B2a audit's S3: a user's table of a session table's name (the ceiling's note)
            // 2026-11-11, the B2a audit's S4: a user's table of a session table's name on Postgres (the ceiling's note)
            Map.entry("test-runner/src/test/java/com/legend/exec/ExecuteFrameTest.java", 2),
            Map.entry("test-runner/src/test/java/com/legend/exec/ExecuteInDbDuckDbTest.java", 4),
            // 2026-11-30, step 9's S4: the row moved with its file's fixture -- TaggedListTest split by door, and its two
            // writes are the test runner's half's alone (the product's half reads no table)
            Map.entry("test-runner/src/test/java/com/legend/exec/TaggedListProgramTest.java", 2),
            Map.entry("test-runner/src/test/java/com/legend/integration/RelationCellsSortTest.java", 4),
            Map.entry("test-runner/src/test/java/com/legend/ladder/FrameQuotedColumnTest.java", 2),
            Map.entry("test-runner/src/test/java/com/legend/ladder/LadderRender.java", 2),
            // 2026-11-11, B2d.2's audit (M4): the reload's empty-text-as-NULL case seeds a text cell holding the empty
            // text, which no CSV can seed (the test-data reader loads an empty cell as NULL). TestDataPlannerTest's two
            // (B2d, ruling 3) are its CSV now, the reader quote-aware (H2): their pin went
            // path moved 2026-11-30 (step 9: the edge's tests that run a test body went to compatibility/test-runner); no count moved
            Map.entry("compatibility/test-runner/src/test/java/com/legend/testdatagen/GeneratedTestDataProgramTest.java", 1),
            Map.entry("test-runner/src/test/java/com/legend/testplan/RenderedTextTest.java", 2));

    private static final String MOVED = "moved from the core's FixtureWriteCensusTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    Map<String, Integer> pinned() {
        Map<String, Integer> all = new HashMap<>(super.pinned());
        all.putAll(PINNED);
        return all;
    }
}
