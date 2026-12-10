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

    // (rowOrderOwners: com/legend/testplan/ScanOrder.java, the assert boundary's key, and stabilizeSites: the two
    // judges' sites that applied it, com/legend/testplan/JudgePlans.java and com/legend/testplan/CanonWrapSql.java --
    // deleted with ScanOrder by ruling 5, 2026-12-05, the user's "Yes amend s131 and widen lite refusal": a position
    // read of unordered rows is refused in a test body and made order-free at a compatibility door, OrderedAsserts. A
    // shrink: the core's rows, inherited, are the whole of both sets.)
}
