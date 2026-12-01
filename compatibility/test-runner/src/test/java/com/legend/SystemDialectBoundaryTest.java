// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


/**
 * THE DIALECT BOUNDARY OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link DialectBoundaryTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemDialectBoundaryTest extends DialectBoundaryTest {

    /** The test runner's row of the core's {@code DATABASE_TYPE_DECISIONS} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> DATABASE_TYPE_DECISIONS = java.util.Map.of(
            "RefereeCopy.java", 1);          // the replay referee's database (Databases.REPLAY_REFEREE until step 9's S7)

    private static final String MOVED = "moved from the core's DialectBoundaryTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> databaseTypeDecisions() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.databaseTypeDecisions());
        all.putAll(DATABASE_TYPE_DECISIONS);
        return all;
    }
}
