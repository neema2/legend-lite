// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.List;
import java.util.TreeSet;

/**
 * THE TEST LANE'S ORDER GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link TestLaneOrderGuardrailTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemTestLaneOrderGuardrailTest extends TestLaneOrderGuardrailTest {

    private static final String MOVED = "moved from the core's TestLaneOrderGuardrailTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    TreeSet<String> rowOrderOwners() {
        TreeSet<String> all = super.rowOrderOwners();
        all.addAll(List.of(
                // the assert boundary's key (sql/ScanOrder until step 9's S10, 2026-11-30: a path move to the test planner,
                // its only users the test planner and the compatibility harness)
                "com/legend/testplan/ScanOrder.java"));
        return all;
    }

    @Override
    TreeSet<String> stabilizeSites() {
        TreeSet<String> all = super.stabilizeSites();
        all.addAll(List.of(
                // 2026-10-18 (the plan path program's step 6, both judges on plans): the judges' canon-ordered side,
                // the assert's own wrap over a plan -- a judge's path, no product render
                // (the driver's until slice 5, 2026-11-09: the test's planner's since)
                "com/legend/testplan/JudgePlans.java",
                // (com/legend/compat/StableScanOrder.java: left these sources for the edge's test harness, 2026-11-26,
                // the edition program's step 9, slice 2)
                // the assert's canon wrap (lowering/CanonicalRenderSql's until step 9's S10, 2026-11-30: a path move)
                "com/legend/testplan/CanonWrapSql.java"));
        return all;
    }
}
