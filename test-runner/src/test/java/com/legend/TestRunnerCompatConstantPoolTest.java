// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.HashMap;
import java.util.Map;

/**
 * THE CONSTANT-POOL GUARD OVER THE TEST RUNNER'S JARS (step 9's S6, count 8, 2026-11-30): the core's
 * {@link CompatConstantPoolTest} reads the core's jars; its row that named a test-runner class moved here with its dated
 * note -- a path move -- and this subclass, run by the test runner's guard target over its jars, adds it and inherits
 * every check.
 */
class TestRunnerCompatConstantPoolTest extends CompatConstantPoolTest {

    /** The test runner's rows of the core's {@code POOL_ONLY}. */
    private static final Map<String, String> POOL_ONLY = Map.ofEntries(
            Map.entry("com.legend.testplan.JudgePlans | TDSNull", BORROWED_TDS_NULL_FQN));

    @Override
    java.util.List<String> spellingRegister() {
        java.util.List<String> all = new java.util.ArrayList<>(super.spellingRegister());
        all.addAll(TestRunnerSpellingRows.REGISTER);
        return all;
    }

    @Override
    Map<String, String> poolOnly() {
        Map<String, String> all = new HashMap<>(super.poolOnly());
        all.putAll(POOL_ONLY);
        return all;
    }
}
