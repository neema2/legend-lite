// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.util.List;

/**
 * UPSTREAM'S PLAN TEXT, A HOOK OF THE TESTS' HARNESS (census C07a and C07b of the one-edition program; the user's ruling
 * of 2026-12-03, plan of record item 35, "Yes to the first two"): what legend-engine prints at planning that its own
 * tests and legend-pure's compute with or send to the database. Installed in a run's options by the door definitions
 * that run those tests ({@link PlanningOptions#withUpstreamPlans}: {@code compat.HarnessDoor} and legend-engine's project
 * door; its implementation {@code compat.EnginePlanTexts}), never by a product caller; every other run's is the
 * product's, {@link NoUpstreamPlans#NONE}, which refuses each by name (never an absent hook: the one-edition program's
 * audit, 2026-12-03). Until 2026-12-03 a facet of the door's plan style ({@code PlanStyle.facet}, the core's
 * {@code planner.UpstreamPlans}), asked inside the planner.
 */
@com.legend.base.OpenLine("B2") public interface UpstreamPlans {

    /** The step a program's statements are handed to after inlining ({@code planner.AfterInlining}), which answers a
     *  deprecated {@code toDDL} generator's text (a plan's text, an SQL query's and a plan handle are answered by no
     *  door since build 3 of the one-edition program, 2026-12-04): the program's kinds hand it to the planner
     *  ({@code ProgramKinds#afterInlining}). */
    com.legend.planner.AfterInlining afterInlining();

    /** legend-engine's setup SQL for a seed's CSV on its test database ({@code setUpDataSqls}): the DDL and the inserts
     *  as its text prints them. */
    List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);

    /** {@link #engineSeedSql} for a seed written as records. */
    List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);

    /** The body checked before either judge plans it: what this hook cannot answer refused by name there, once. */
    void check(com.legend.TypedQuery body);
}
