// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;


import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * legend-engine's text FACT: the database its test connections declare, the dialect its seed SQL and its deprecated
 * toDDL texts are written in ({@link EnginePlans}, through {@link PureText#dialect}). Its IN-list temp tables, read by
 * legend-engine's plan text for tests alone, went with that generator's last reader (build 3 of the one-edition
 * program, 2026-12-04, the user's ruling "Okay we can delete the second PlanGen"; deleted by its audit's fix F5, the
 * same day); its renderers ({@code PureText.enginePlanText}) went with build 3 itself.
 */
public final class EngineText {

    private EngineText() {
    }

    /** The database legend-engine's test connections declare, so the database its golden TEXT is written for
     *  (plan text, an activity's SQL, setup DDL: "goldens are engine-H2-spelled"). Where the connection behind a text
     *  cannot be read, the text is this database's — the reader gap docs/…_2026_10_03.md §3.2 hands to the rebuild
     *  (W2.1), which reads the real type instead. */
    public static final DatabaseType ENGINE_TEST_DATABASE = DatabaseType.H2;
}
