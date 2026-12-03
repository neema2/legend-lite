// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdoor;

import com.legend.testplan.PlanningOptions;

/**
 * The execute OPTIONS a caller passes with one test body's execution -- they ride the request, never a static slot (the
 * PctRenderOption thread-local died here, batch 122). Two parts, one per half (the full audit, 2026-11-09: the options
 * held both halves' fields and mapped them, a switch and a check inside the test door's library): what planning reads
 * ({@link PlanningOptions}: the edge, the data stores, the feature flags, the judge, the judging rules) and what the run
 * reads (the data stores its loads resolve through; the host's system connections went with B4, 2026-11-11: every
 * statement reading the system metamodel store runs on the process's in-process catalog). A record of the two and its
 * withers, no logic ({@code JavaEvalLedgerTest.theDoorsHoldNoLogic}). The data stores are each half's own copy of one
 * value: planning reads a referenced file for its digest, the run for its bytes (docs/DATA_IN_THE_PLAN_2026_11_09.md
 * L1, 2026-11-09).
 *
 * @param planning what the body's planning reads
 * @param stores   where the run's loads resolve their references (data)
 */
public record ExecuteOptions(PlanningOptions planning, com.legend.executionplan.DataStores stores) {

    /** Options with {@code edge} (the compatibility edge the run is handed, with the referee's raw-SQL ledger;
     *  {@code NoEdge.NONE}: none, lite's own rules -- an edge implies the compatibility rules, the plan-as-data design's step 8),
     *  {@code stores} (where a load's data reference resolves, for planning and for the run alike) and
     *  {@code features}, judged on the host. */
    public ExecuteOptions(
            com.legend.testexecutionplan.Edge edge,
            com.legend.executionplan.DataStores stores,
            java.util.Set<com.legend.platform.Feature> features) {
        this(new PlanningOptions(edge, stores, features, PlanningOptions.JudgeMode.HOST,
                java.util.Set.of(), com.legend.database.PlanStyle.PRODUCT),
                stores);
    }

    public static final ExecuteOptions NONE = new ExecuteOptions(com.legend.testexecutionplan.NoEdge.NONE,
            com.legend.executionplan.DataStores.none(),
            java.util.Set.of());

    /** The compatibility edge the run is handed, or the product's {@code NoEdge.NONE} (lite's own rules). */
    public com.legend.testexecutionplan.Edge edge() {
        return planning.edge();
    }

    /** The judge the body's asserts are planned for. */
    public PlanningOptions.JudgeMode judgeMode() {
        return planning.judgeMode();
    }

    /** These options judged as {@code run}'s are: its judge mode (a caller above the door names no planning type). */
    public ExecuteOptions judgedAs(ExecuteOptions run) {
        return withJudgeMode(run.judgeMode());
    }

    public ExecuteOptions withJudgeMode(PlanningOptions.JudgeMode mode) {
        return new ExecuteOptions(planning.withJudgeMode(mode), stores);
    }

    /** The runner's DEFAULT feature flags -- merged into every execute call's own ({@code ExecutionContext.features});
     *  the one ambient source (the engine's testable runner has the same knob). */
    public ExecuteOptions withFeatures(java.util.Set<com.legend.platform.Feature> f) {
        return new ExecuteOptions(planning.withFeatures(f), stores);
    }

    /** Lite's own planning options for every query of the run ({@link com.legend.platform.PlanOption}): the tests turn
     *  on {@code DETERMINISTIC_AS_OF}. Planning's, as the features are. */
    public ExecuteOptions withOptions(java.util.Set<com.legend.platform.PlanOption> o) {
        return new ExecuteOptions(planning.withOptions(o), stores);
    }

    /** THE SPELLING HOOK (phase D's D1.0): the body's statements written in {@code spelling}'s dialects -- the
     *  compatibility edge's ({@code com.legend.edge.PureText}) for a harness that compares against upstream's texts;
     *  the product's own ({@code com.legend.database.PlanStyle.PRODUCT}) otherwise, which these options carry from their making. */
    public ExecuteOptions withStyle(com.legend.database.PlanStyle style) {
        return new ExecuteOptions(planning.withStyle(style), stores);
    }

    /** These options with the judges their door allows: options asking another judge are refused by name, wherever they
     *  are made ({@link PlanningOptions#judges}; the one-edition program's L8, 2026-12-02, census C26). Set by the door
     *  that makes the run's options (compat.HarnessDoor, compat.EngineProjectAudience). */
    public ExecuteOptions withJudges(java.util.Set<PlanningOptions.JudgeMode> allowed) {
        return new ExecuteOptions(planning.withJudges(allowed), stores);
    }

    /** These options with the tests' harness's arm for an assert on legend-engine's SQL text installed, or none
     *  ({@code null}): set by the door definition that runs the harness ({@code compat.HarnessDoor}), never by a product
     *  caller (the one-edition program's L8, 2026-12-02, census C09). */
    public ExecuteOptions withSqlTextArm(com.legend.testplan.@com.legend.base.Nullable EngineTestText arm) {
        return new ExecuteOptions(planning.withSqlTextArm(arm), stores);
    }

    /** These options with the tests' harness's plan text installed, or none ({@code null}): legend-engine's answers to
     *  the plan-text natives a body calls, and its seeds' setup SQL in its text. Set by the door definition that runs the
     *  harness ({@code compat.HarnessDoor}) and legend-engine's project door ({@code compat.EngineProjectAudience}), never
     *  by a product caller (the one-edition program's L7, 2026-12-03, census C07b: until then a facet of the style). */
    public ExecuteOptions withUpstreamPlans(com.legend.testplan.@com.legend.base.Nullable UpstreamPlans plans) {
        return new ExecuteOptions(planning.withUpstreamPlans(plans), stores);
    }

    /** These options with the tests' harness's translator of setup SQL written for another database (legend-engine's
     *  H2 text on DuckDB or Postgres) installed, or none ({@code null}): set by the door definition that runs the harness
     *  ({@code compat.HarnessDoor}), never by a product caller (census C04, 2026-12-03: until then the harness's own
     *  subclasses of the product's DuckDB and Postgres dialects translated it, {@code SqlDialect.raw}). */
    public ExecuteOptions withSetupText(com.legend.testplan.@com.legend.base.Nullable SetupText text) {
        return new ExecuteOptions(planning.withSetupText(text), stores);
    }

    /** These options over the corpus's PRELOADED catalog (2026-12-01; {@code TestExecution.preloadCatalog}): the body
     *  names the catalog named for its model and places no registration of the model's rows. Nothing is trusted: where
     *  no preload made that catalog, or the process's catalog is another, exec refuses the run by the catalog's name. */
    public ExecuteOptions withCatalogPreloaded() {
        return new ExecuteOptions(planning.withCatalogPreloaded(), stores);
    }

    /** Whether these options plan a body over the preloaded catalog ({@link #withCatalogPreloaded}). */
    public boolean catalogPreloaded() {
        return planning.catalogPreloaded();
    }

    /** The raw-SQL ledger this execution appends to (Phase 2b) and the data stores its loads resolve through
     *  (2026-11-09: a resource by its name under the store's root, its digest checked; the reference checkout stays
     *  spec, never runtime): the caller owns both, the executor keeps neither. */
    public static ExecuteOptions recording(com.legend.testexecutionplan.Edge edge,
            com.legend.executionplan.DataStores stores) {
        return new ExecuteOptions(edge, stores, java.util.Set.of());
    }
}
