// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theOuterTestsLockBites} (step 9's S11, 2026-11-30): a test class
 * of compatibility's standing in the edge's package, which reads a package-private member of the core's main code
 * ({@code EngineParams.template}) -- the reach the rule {@code noOuterTestReachesTheCoresPackagePrivateCode} must find.
 * Test sources only; never in a product jar.
 */
public final class PlantedCoreInternalsReach {

    private PlantedCoreInternalsReach() {
    }

    static Object reach() {
        return EngineParams.template("planted", com.legend.sql.SqlExpr.PlanParam.ValueType.STRING, false);
    }
}
