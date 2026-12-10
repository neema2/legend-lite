// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


/**
 * THE COMPARISON DOOR'S READS RATCHET OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link ComparisonDoorReadsRatchetTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemComparisonDoorReadsRatchetTest extends ComparisonDoorReadsRatchetTest {

    private static final String MOVED = "moved from the core's ComparisonDoorReadsRatchetTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** The test planner, after the type-checker ({@value #MOVED}). */
    @Override
    java.util.List<String> afterTheTypeChecker() {
        java.util.List<String> all = new java.util.ArrayList<>(super.afterTheTypeChecker());
        all.add("test-runner/src/main/java/com/legend/testplan");
        return all;
    }
}
