// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * THE COMPATIBILITY SPELLING GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link CompatSpellingGuardTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemCompatSpellingGuardTest extends CompatSpellingGuardTest {

    /** The test runner's rows of the core's {@code REGISTER} ({@value #MOVED}). */
    static final List<String> REGISTER = List.of(
            // item 3's S8 (2026-11-22): assertError's "nothing was raised" text, legend-pure's native's own message, which
            // its matcher reads (AssertError.java:62, CoreGen.java:350, assertError.pure:74): an assertError expecting it
            // passes, as upstream -- Pure's semantics, not a word; RULED by the user, Q-B ("Q-S8 okay", 2026-11-22)
            "testexecutionplan/HostJudgment.java | No error was thrown | 1 | RULED");

    private static final String MOVED = "moved from the core's CompatSpellingGuardTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    List<String> register() {
        List<String> all = new ArrayList<>(super.register());
        all.addAll(REGISTER);
        return all;
    }

    /** WORDED BY A HOOK: the test runner's assert facade (census J17, 2026-11-18; {@value #MOVED}). */
    @Override
    Map<String, String> wordedByHook() {
        Map<String, String> all = new HashMap<>(super.wordedByHook());
        all.put("testexec/PureAsserts.java", "J17 2026-11-18 (its failures records of the one catalog since item 3's S2)");
        return all;
    }
}
