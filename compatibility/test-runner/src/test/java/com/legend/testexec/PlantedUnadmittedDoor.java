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
        return query.withConnectionData(com.legend.edge.PureText.ENGINE_CONNECTION_DATA).plan(runtime);
    }

    /** The same door taking a writer of the edge's connection data through the edge's method, not its field (the audit
     *  of build 4, fix 4). */
    public static final class Writer {
        private Writer() {
        }

        static Object write() {
            // (any database: the plant names none, the dialect-leak ban's)
            return com.legend.edge.PureText.dialect(com.legend.model.ConnectionDefinition.DatabaseType.values()[0]);
        }
    }
}
