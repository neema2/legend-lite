// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

/**
 * A class planted for {@code ArchitectureTest.theCoreRuleBitesAPlantedReach} alone (step 9's S6, 2026-11-30): shaped as a
 * core class, it names the test door, which the core may never reach. Never on a product classpath; read by the rule's
 * own import.
 */
final class PlantedTestMachineryReach {

    private PlantedTestMachineryReach() {
    }

    static Class<?> door() {
        return TestExecution.class;
    }
}
