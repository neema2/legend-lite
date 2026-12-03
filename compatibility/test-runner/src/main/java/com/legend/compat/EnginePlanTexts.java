// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import java.util.List;

/**
 * LEGEND-ENGINE'S PLAN TEXT FOR ITS TESTS (census C07a and C07b of the one-edition program; the user's ruling of
 * 2026-12-03, plan of record item 35, "Yes to the first two"): the answers to the plan-text functions legend-engine's and
 * legend-pure's tests call, given by the step after inlining the planner hands a body's statements to
 * ({@code edge.EnginePlans.AFTER_INLINING}), and their seeds' setup SQL in legend-engine's text, each the edge's own.
 * Installed in a run's options by the doors that run those tests alone: the tests' harness's door definition
 * ({@code compat.HarnessDoor.dressed}) and legend-engine's project door ({@link EngineProjectAudience}); until then a
 * facet of the edge's styles, {@code PureText.UPSTREAM} and {@code ENGINE_TESTS}, asked inside the planner.
 */
public final class EnginePlanTexts implements com.legend.testplan.UpstreamPlans {

    /** The one instance. */
    public static final EnginePlanTexts INSTANCE = new EnginePlanTexts(com.legend.edge.EnginePlans.AFTER_INLINING);

    private final com.legend.planner.AfterInlining step;

    private EnginePlanTexts(com.legend.planner.AfterInlining step) {
        this.step = step;
    }

    /** These plan texts with {@code step} the step after inlining (the one-seam program's spike A, 2026-12-03: the
     *  corpus's harness answers legend-engine's plan texts and then translates its H2 text, compat.H2SetupText). */
    public static EnginePlanTexts with(com.legend.planner.AfterInlining step) {
        return new EnginePlanTexts(step);
    }

    @Override
    public com.legend.planner.AfterInlining afterInlining() {
        return step;
    }

    @Override
    public List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return com.legend.edge.EnginePlans.engineSeedSql(csv, db, lookup);
    }

    @Override
    public List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return com.legend.edge.EnginePlans.engineSeedSqlFromRecords(records, db, lookup);
    }

    /** Every body is admitted: the harness answers what its tests call. */
    @Override
    public void check(com.legend.TypedQuery body) {
    }
}
