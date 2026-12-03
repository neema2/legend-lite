// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.util.List;

/**
 * UPSTREAM'S PLAN TEXT, A HOOK OF THE TESTS' HARNESS (C07b of the one-edition census, L7, 2026-12-03; the user, the same
 * day, "3/ okay", to relabelling it a harness hook): what legend-engine prints at planning, which its own tests compute
 * with or send to the database -- a {@code planToString} or {@code toSQLString} call's text, a deprecated {@code toDDL}
 * statement's, the rows of an {@code executionPlan} handle ({@link com.legend.planner.PlanTexts}, the planner's part),
 * and the setup SQL its tests write for a seed's CSV on their test database. Installed in a run's options by the door
 * definition that runs legend-engine's or legend-pure's tests ({@link PlanningOptions#withUpstreamPlans},
 * {@code compat.HarnessDoor}, and legend-engine's project door; its implementation {@code compat.EnginePlanTexts}), never by a product
 * caller; where none is installed each call is refused by name. Until L7 a facet of the door's plan style
 * ({@code PlanStyle.facet}, the core's {@code planner.UpstreamPlans}), which the product's style refused.
 */
@com.legend.base.OpenLine("B2") public interface UpstreamPlans extends com.legend.planner.PlanTexts {

    /** legend-engine's setup SQL for a seed's CSV on its test database ({@code setUpDataSqls}): the DDL and the
     *  inserts as its text prints them. */
    List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);

    /** {@link #engineSeedSql} for a seed written as records. */
    List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);
}
