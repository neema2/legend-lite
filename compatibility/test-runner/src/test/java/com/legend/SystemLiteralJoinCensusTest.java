// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.Map;


/**
 * THE LITERAL-JOIN CENSUS OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link LiteralJoinCensusTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemLiteralJoinCensusTest extends LiteralJoinCensusTest {

    /** The test runner's and compatibility's rows of the core's {@code PINS} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> PINS = java.util.Map.ofEntries(
            Map.entry("test-runner/src/main/java/com/legend/testplan/TestKinds.java", 1),
            Map.entry("test-runner/src/main/java/com/legend/testplan/BodyClass.java", 2),
            Map.entry("test-runner/src/main/java/com/legend/testplan/Seeds.java", 4),
            Map.entry("test-runner/src/main/java/com/legend/testplan/BodyDriver.java", 2),
            Map.entry("test-runner/src/main/java/com/legend/testplan/DatabaseJudge.java", 1),
            Map.entry("test-runner/src/main/java/com/legend/testplan/HostJudge.java", 1));
            // (testplan/EngineTextPlanning.java, 4, and compat/SqlTextVerdicts.java, 5 -- the edge's calls of the fold
            // doors with its text sides, HostSides.Fold.EDGE_TEXT, Q-S7a's TEMPORARY carve-out (the audit of 8477c703,
            // 2026-11-23): gone 2026-12-04, the one-seam program's build 1, with the fold and the old arm -- the door's
            // node carries no text of ours; a shrink, 9 sites)

    private static final String MOVED = "moved from the core's LiteralJoinCensusTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> pins() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.pins());
        all.putAll(PINS);
        return all;
    }
}
