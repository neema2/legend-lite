// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.tools.deps;

import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CORE'S TESTS REACH NO TEST MACHINERY (step 9's S6, 2026-11-30; the plan's section 3, "the two builds"): every
 * product test TARGET of //core (each not tagged {@code edge_test}), the product test library and its test cases, and
 * all they reach -- Bazel's own answer, the genquery {@code //core:product_test_targets_closure} -- name no target of
 * {@code //test-runner} or {@code //compatibility} but the pinned ones below. A test of the core builds and runs
 * without the test runner and the tests' harness, so a person working on the core works without them.
 */
class CoreTestsReachNoTestMachineryTest {

    /** What the product's tests still reach of the test runner, each with why. It only shrinks: a label gone is deleted
     *  here in the same change; a label added needs the user's own word, quoted beside it.
     *  2026-11-30 (step 9's S6): the guards' jar list, //core:product_jars, carries the test runner's five libraries
     *  beside the core's, so every architecture rule that judged their classes before the move judges them still; they
     *  leave it when the runner's rules move to its own guard target. */
    private static final Set<String> STILL_REACHED = Set.of(
            "//test-runner:test", "//test-runner:test_execution", "//test-runner:test_plan", "//test-runner:testexec",
            "//test-runner:testplan",
            // the same day: //core:guardrails carries the umbrella at run time, because NoEagerTypeReferencesTest LOADS
            // every class of :product_jars, the test runner's among them
            "//test-runner:test_runner");

    @Test
    void theCoresTestsReachNoTestMachinery() throws IOException {
        List<String> labels = Files.readAllLines(Runfile.property("closure.product_tests_closure")).stream()
                .map(String::strip).filter(l -> !l.isEmpty()).toList();
        assertTrue(labels.contains("//core:core_tests_lib") && labels.contains("//core:core")
                        && labels.contains("//core:core_tests_planner") && labels.contains("//core:guardrails"),
                () -> "the product tests' closure does not hold the product test library, core and the guards -- the"
                        + " guard is not looking: " + labels.size() + " labels");
        // a library or a rule, not the sources the source guards read as text (the packages' :srcs filegroups and the
        // files in them: //core:guardrails_sources declares them, so a guard that read a tree before the move reads it
        // where its files went)
        Set<String> reached = new TreeSet<>(labels.stream()
                .filter(l -> l.startsWith("//test-runner") || l.startsWith("//compatibility"))
                .filter(l -> !l.endsWith(":srcs") && !l.substring(l.indexOf(':') + 1).contains(".")).toList());
        assertEquals(new TreeSet<>(STILL_REACHED), reached, "the core's product tests reach the test runner or the tests'"
                + " harness: a test that needs it is the test runner's (test-runner/) or the edge's (core/edge_tests.bzl,"
                + " tagged edge_test). Fewer: delete the gone labels from STILL_REACHED in this change");
    }
}
