// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * Classes PLANTED in the planner's package for tests alone (phase D's D1.0, 2026-11-12): a dialect outside the
 * product's dialect package and the edge ({@code ArchitectureTest.theDialectRuleBitesAPlantedDialect}), and a product
 * class calling a door that takes a dialect source ({@code ArchitectureTest.theSpellingDoorRuleBitesAPlantedCaller}).
 * Test classes: the rules' real checks read the product's classes, never these.
 */
public final class PlantedDialect extends com.legend.sql.dialect.DuckDb {

    // (Facet, a product class implementing the step after inlining, ArchitectureTest.theFacetRuleBitesAPlantedImplementer's
    // planted defect: gone with the step and that test, build 3 of the one-edition program's commit Z, 2026-12-04; the rule bites in compatibility's
    // system twin, SystemArchitectureTest's rows onlyTheEdgeImplementsAStylesFacet, a shrink)

    /** A product class spelling a plan through a source of its own: the defect the rule refuses. */
    public static final class Spells {

        private Spells() {
        }

        public static com.legend.executionplan.ExecutionPlan plan(com.legend.TypedQuery typed) {
            // a door's connection data handed outside the edge (2026-12-06: a plan style until PlanStyle was deleted)
            return typed.withConnectionData(new com.legend.model.ConnectionData(
                    com.legend.model.ConnectionData.PRODUCT_SESSION_SETTINGS, "planted"))
                    .executionPlan(null, java.util.Set.of());
        }
    }
}
