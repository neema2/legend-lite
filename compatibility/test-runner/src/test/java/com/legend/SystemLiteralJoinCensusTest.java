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
            Map.entry("test-runner/src/main/java/com/legend/testplan/HostJudge.java", 1),
            Map.entry("test-runner/src/main/java/com/legend/testplan/EngineTextPlanning.java", 4),
            // (the audit of 8477c703, 2026-11-23) the edge's five calls of the fold doors (four with true, the edge's
            // text sides; one passing the collector's flag on), and ContextReading's literal folds of a connection's
            // URL and its test-data setup SQL and CSV -- seed and setup texts, Q-D's carve-outs (13: the two folds'
            // definitions, their recursion and their calls)
            Map.entry("compatibility/test-harness/src/main/java/com/legend/compat/SqlTextVerdicts.java", 5));

    private static final String MOVED = "moved from the core's LiteralJoinCensusTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> pins() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.pins());
        all.putAll(PINS);
        return all;
    }
}
