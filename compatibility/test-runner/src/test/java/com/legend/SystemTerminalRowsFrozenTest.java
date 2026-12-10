// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * THE FROZEN TERMINAL ROWS OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link TerminalRowsFrozenTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemTerminalRowsFrozenTest extends TerminalRowsFrozenTest {

    private static final String MOVED = "moved from the core's TerminalRowsFrozenTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** The test runner's frozen rows ({@value #MOVED}): a constant, so the shrink-only check reads it (the final audit
     *  of step 9, 2026-12-01, M1). */
    static final Map<String, String> TERMINAL = Map.ofEntries(
            // item 3's S8: assertError's "nothing was raised" text, Pure's semantics (the user's Q-B, 2026-11-22)
            Map.entry("testexecutionplan/HostJudgment.java | No error was thrown | 1 | RULED", "Q-B, the user's ruling of"
                    + " 2026-11-22 (\"Q-S8 okay\"): an assertError expecting legend-pure's unraised text passes, as upstream"));

    @Override
    Map<String, String> terminalRows() {
        Map<String, String> all = new HashMap<>(super.terminalRows());
        all.putAll(TERMINAL);
        return all;
    }

    @Override
    List<String> registerRows() {
        List<String> all = new ArrayList<>(super.registerRows());
        all.addAll(SystemCompatSpellingGuardTest.REGISTER);
        return all;
    }
}
