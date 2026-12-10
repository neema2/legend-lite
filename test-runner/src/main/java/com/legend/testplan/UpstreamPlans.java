// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.util.List;

/**
 * UPSTREAM'S SEED SQL TEXT WHERE A TEST ASSERTS ON IT, A HOOK OF THE TESTS' HARNESS (census C07a and C07b of the
 * one-edition program; the user's ruling of 2026-12-03, plan of record item 35, "Yes to the first two"): the setup SQL
 * legend-engine prints for a seed's data on its test database, the DDL and the inserts, where a test body reads it as
 * text -- {@code setUpDataSQLs}' ASSERT surface, compared or printed, reached in one place, {@code SeedSqlForms.assertForm}.
 * (Its EXECUTION surface, the texts mapped over a database effect, is the product's own CSV forms, {@link Seeds#seedForm},
 * and never asks this hook.) It stays a hook because its data can be the test-data generator's output, which exists only
 * after the test planner's generator step ({@code GeneratedTestData}): a rewrite at a compatibility door's input, before
 * the body is planned, cannot read it (measured by build 3's audit, its F1b, 2026-12-04, and dropped: five of
 * {@code GeneratedTestDataProgramTest}'s tests moved; the known remainder in
 * {@code docs/records/edition-homework/builds-2026-12-04/build-3-follow-ups.md}). Installed in a run's options by the door definitions
 * that run those tests ({@link PlanningOptions#withUpstreamPlans}: {@code compat.HarnessDoor} and legend-engine's project
 * door; its implementation {@code compat.EnginePlanTexts}), never by a product caller; every other run's is the
 * product's, {@link NoUpstreamPlans#NONE}, which refuses each by name (never an absent hook: the one-edition program's
 * audit, 2026-12-03). Until 2026-12-03 a facet of the door's plan style ({@code PlanStyle.facet}, the core's
 * {@code planner.UpstreamPlans}), asked inside the planner. It carried legend-engine's plan text too, and its step after
 * inlining and its check of a body, until build 3 of the one-edition program (2026-12-04: the plan text, the user's
 * ruling "Okay we can delete the second PlanGen"; the step, its commit Z; the check, its audit's fix F1); the name is
 * kept (its header said "plan text" until that audit's fix F5).
 */
@com.legend.base.OpenLine("B2") public interface UpstreamPlans {

    // (afterInlining, the step a program's statements were handed to after inlining, planner.AfterInlining: deleted with
    // the step, build 3 of the one-edition program's commit Z, 2026-12-04 -- a compatibility door writes legend-engine's deprecated toDDL texts at
    // its input, compat.UpstreamDdlTexts)

    /** legend-engine's setup SQL for a seed's CSV on its test database ({@code setUpDataSqls}): the DDL and the inserts
     *  as its text prints them. */
    List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);

    /** {@link #engineSeedSql} for a seed written as records. */
    List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup);

    // (check(body), the body checked before either judge planned it: deleted 2026-12-04, the audit of build 3 of the one-edition program, its fix F1 -- its two implementations
    // differed by who was asking, lite's refusing any plan handle, the harness's none)
}
