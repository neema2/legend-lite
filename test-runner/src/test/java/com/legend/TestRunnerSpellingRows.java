// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.List;

/** THE TEST RUNNER'S ROWS OF THE SPELLING REGISTER (step 9's S6, count 8, 2026-11-30: rows of the core's
 *  CompatSpellingGuardTest.REGISTER until then, a path move): read by the test runner's constant-pool guard
 *  (TestRunnerCompatConstantPoolTest) and by compatibility's spelling guard over the whole system
 *  (SystemCompatSpellingGuardTest), one definition for both. */
final class TestRunnerSpellingRows {

    private TestRunnerSpellingRows() {
    }

    static final List<String> REGISTER = List.of(
            // item 3's S8 (2026-11-22): assertError's "nothing was raised" text, legend-pure's native's own message, which
            // its matcher reads (AssertError.java:62, CoreGen.java:350, assertError.pure:74): an assertError expecting it
            // passes, as upstream -- Pure's semantics, not a word; RULED by the user, Q-B ("Q-S8 okay", 2026-11-22)
            "testexecutionplan/HostJudgment.java | No error was thrown | 1 | RULED");
}
