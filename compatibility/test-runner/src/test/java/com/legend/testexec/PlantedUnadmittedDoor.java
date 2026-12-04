// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theConnectionDataRulesBiteAPlantedMakerAndDoor} (build 4 of the
 * one-edition program, 2026-12-04, condition 1b of spike A2's audit): a door that plans with legend-engine's connection
 * data and never admits the code first, so the code would be typed in lite's edition and planned as legend-engine's.
 * Test sources only; never in a product jar.
 */
public final class PlantedUnadmittedDoor {

    private PlantedUnadmittedDoor() {
    }

    static Object plan(com.legend.TypedQuery query, String runtime) {
        return query.plan(runtime, com.legend.edge.PureText.PURE_V1);
    }
}
