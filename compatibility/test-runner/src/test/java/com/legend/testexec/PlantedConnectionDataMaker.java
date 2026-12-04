// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.database.PlanStyle;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theConnectionDataRulesBiteAPlantedMakerAndDoor} (build 4 of the
 * one-edition program, 2026-12-04, condition 1a of spike A2's audit): a class of the test run's package that makes
 * connection data of its own, which only the edge may. (It also handed that data writers of its own, which only
 * compatibility might, until the one-edition program's raw-SQL build, 2026-12-04 deleted the writers.) Test sources only; never in a product jar.
 */
public final class PlantedConnectionDataMaker {

    private PlantedConnectionDataMaker() {
    }

    static PlanStyle make() {
        return new PlanStyle(PlanStyle.PRODUCT.settings(), "planted");
    }
}
