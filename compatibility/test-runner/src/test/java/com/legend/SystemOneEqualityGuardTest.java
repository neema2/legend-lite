// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.Map;


/**
 * THE ONE-EQUALITY GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link OneEqualityGuardTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemOneEqualityGuardTest extends OneEqualityGuardTest {

    /** The test checker's rows of the core's {@code OUTSIDE} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> OUTSIDE = java.util.Map.ofEntries(
            // (the census: the user's values 6, the plan's own 9, reads a comparison 1)
            // 17 -> 14 (2026-11-29, every assert's verdict from the product: the emptiness asserts read the
            // product's isEmpty, the JSON assert the product's == and hasSameElements; what is left is named by
            // method, CHECKER below)
            // (2026-11-30, step 9's S10, a path move from lowering/CanonicalRenderSql's 3: the canon wrap's tagged root,
            // its tag compared to a slot's index -- the plan's own)
            Map.entry("testplan/CanonWrapSql.java", 1),
            // 14 -> 9 (2026-12-06, pinned at the setup-SQL build's gate, the orchestrator's word: a shrink already on main
            // 837c14a5, the file untouched by the build, the guard's "tighten the pin")
            Map.entry("testplan/VerdictSql.java", 9));   // the lowering's until step 9's S10, 2026-11-30: a path move

    /** The test checker's file of the core's {@code CHECKER}, its named methods ({@value #MOVED}). */
    private static final java.util.Map<String, java.util.Map<String, String>> CHECKER = java.util.Map.of(
            "testplan/VerdictSql.java", java.util.Map.of(   // a path move, step 9's S10, 2026-11-30
                    "answered", "reads the product's one Boolean as the assert wants it",
                    "typedInstanceOfHeld", "reads the product's one Boolean (instanceOf, planned as a side)",
                    "typedAllOf", "reads the product's Booleans: none is otherwise than wanted",
                    "comparesSides", "reads whether the product's lowering compared whole sides: writes nothing",
                    "typedTdsEquivalent", "the plan's own: two tables' rows joined by position and counted, two "
                            + "cells that both hold nothing alike; each pair of cells is the product's condition"));

    private static final String MOVED = "moved from the core's OneEqualityGuardTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> outside() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.outside());
        all.putAll(OUTSIDE);
        return all;
    }

    @Override
    java.util.Map<String, java.util.Map<String, String>> checker() {
        java.util.Map<String, java.util.Map<String, String>> all = new java.util.HashMap<>(super.checker());
        all.putAll(CHECKER);
        return all;
    }
}
