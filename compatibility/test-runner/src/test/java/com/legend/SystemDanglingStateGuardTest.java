// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.ArrayList;
import java.util.List;

/**
 * THE DANGLING-STATE GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link DanglingStateGuardTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemDanglingStateGuardTest extends DanglingStateGuardTest {

    private static final String MOVED = "moved from the core's DanglingStateGuardTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** The test runner and the compatibility trees core/src's test machinery went to (step 9's S5; {@value #MOVED}). */
    @Override
    List<String> modules() {
        List<String> all = new ArrayList<>(super.modules());
        all.addAll(List.of("test-runner", "compatibility/test-runner", "compatibility/test-harness"));
        return all;
    }

    /** The whole system's slots, the floor the core's run held until it read the core alone. */
    @Override
    int slotFloor() {
        return 19;
    }
}
