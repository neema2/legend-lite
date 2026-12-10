// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.model.ConnectionData;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theConnectionDataRulesBiteAPlantedMakerAndDoor} (build 4 of the
 * one-edition program, 2026-12-04, condition 1a of spike A2's audit): a class of the test run's package that makes
 * connection data of its own, which only the edge may. (It also handed that data writers of its own, which only
 * compatibility might, until the setup-SQL build, 2026-12-05 deleted the writers.) Test sources only; never in a product jar.
 */
public final class PlantedConnectionDataMaker {

    private PlantedConnectionDataMaker() {
    }

    static ConnectionData make() {
        return new ConnectionData(ConnectionData.PRODUCT.sessionSettings(), "planted");
    }

    /** And overlays a query's connections with data of its own, which only a door's admit may (2026-12-06). */
    static com.legend.TypedQuery overlay(com.legend.TypedQuery query) {
        return query.withConnectionData(make());
    }
}
