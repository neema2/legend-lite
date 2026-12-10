// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theOuterTestsLockBites} (step 9's S11, 2026-11-30): a test class
 * of compatibility's standing in the edge's package, which reads a package-private member of the core's main code
 * ({@code PureMessages.noRowIdentifiers}; until build 3 of the one-edition program, 2026-12-04, a member of the deleted
 * plan-template class, the user's ruling "Okay we can delete the second PlanGen") -- the reach the rule
 * {@code noOuterTestReachesTheCoresPackagePrivateCode} must find. Test sources only; never in a product jar.
 */
public final class PlantedCoreInternalsReach {

    private PlantedCoreInternalsReach() {
    }

    static Object reach() {
        return PureMessages.noRowIdentifiers(null);
    }
}
