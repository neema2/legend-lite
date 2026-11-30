// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

/**
 * A class planted for {@code ArchitectureTest.theCoreRuleBitesAPlantedReach} alone (step 9's S6, 2026-11-30): shaped as a
 * core class, it names a class in the test's run's package ({@code com.legend.testexec}), which the core may never
 * reach -- the core tests' own planted one, so this compiles without the test runner (count 8; until then it named the
 * test door, {@code TestExecution}). Never on a product classpath; read by the rule's own import.
 */
final class PlantedTestMachineryReach {

    private PlantedTestMachineryReach() {
    }

    static Class<?> door() {
        return com.legend.testexec.PlantedRunValue.class;
    }
}
