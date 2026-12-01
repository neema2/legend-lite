// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.tools.deps;

import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * NO SHIPPED ARTIFACT CARRIES THE TEST RUNNER OR THE TESTS' HARNESS (step 9's S6, 2026-11-30; the plan's section 3,
 * "the two builds"): Bazel's own answer, the genquery {@code //core:shipped_test_machinery_reach} -- what the shipped
 * artifacts (core/BUILD.bazel's {@code _SHIPPED_ARTIFACTS}) reach, met with //test-runner's and //compatibility's
 * libraries -- is empty. A door for user tests, when the user rules one, names its one artifact here. The planted
 * artifact ({@code //core:planted_test_runner_artifact}) proves the query bites.
 */
class ShippedArtifactsHoldNoTestMachineryTest {

    private static List<String> read(String property) throws IOException {
        return Files.readAllLines(Runfile.property(property)).stream().map(String::strip).filter(l -> !l.isEmpty())
                .toList();
    }

    @Test
    void noShippedArtifactCarriesTheTestMachinery() throws IOException {
        assertEquals(List.of(), read("closure.shipped_test_machinery_reach"), "a shipped artifact carries the test"
                + " runner or the tests' harness (core/BUILD.bazel's _SHIPPED_ARTIFACTS): the test runner ships only"
                + " through a door the user rules, the harness never");
    }

    @Test
    void theQueryBitesAPlantedArtifact() throws IOException {
        List<String> planted = read("closure.shipped_test_machinery_reach_planted");
        assertTrue(planted.contains("//test-runner:test_runner") && planted.contains("//test-runner:testplan"),
                "the planted artifact's test runner is found: " + planted);
    }
}
