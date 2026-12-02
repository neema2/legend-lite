// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testing;

import com.legend.testdoor.ExecuteOptions;

/**
 * THE EDGE'S TEST HARNESS (Phase 7's build half, 2026-11-17): what an edge test runs a body in. The product's harness
 * ({@link Program}) names no edge class, so a product test cannot reach the edge; an edge test, in the edge's test
 * library, reaches it here.
 */
public final class EdgeProgram {

    private EdgeProgram() {
    }

    /** WHICH COMPATIBILITY DOOR THIS RUN OF THE EDGE'S TESTS IS (the user, 2026-11-28, of the choice between the two:
     *  "Shouldn't we run it in both modes then?"): legend-pure's own tests' door by default -- a body admitted as
     *  legend-pure's tests read it and planned in legend-pure's style, as PCT's legend-pure run does -- and
     *  legend-engine's own tests' door under {@code -Dlegend.harness.door=engine} (the harness's one setting,
     *  {@code compat.HarnessDoor}, since the one-edition program's L8, 2026-12-02; until then
     *  {@code -Dlegend.edge.program.door=engine}) -- admitted as legend-engine's
     *  runners read it and planned in legend-engine's tests' style, as the relational corpus does. The edge's tests
     *  run under each ({@code //compatibility/test-runner:tests}, {@code :tests_as_legend_engine}); a test that
     *  holds at one door alone says so. Until step 6B's slice 7 this helper was neither: it admitted as
     *  legend-engine and planned in legend-pure's style, which is refused now
     *  ({@code planner.PlanEnv.refuseAnothersEdition}). */
    private static final Door DOOR = door(com.legend.compat.HarnessDoor.current(com.legend.compat.HarnessDoor.PURE,
            java.util.EnumSet.of(com.legend.compat.HarnessDoor.PURE, com.legend.compat.HarnessDoor.ENGINE)));

    /** What a door gives the edge's tests (the one-edition program's L8, 2026-12-02: one record, chosen once, where three
     *  sites each asked which door this run is): the door's plan style, the same style in the tests' harness's dialects
     *  ({@code compat.HarnessText}, the edition program's step 9, slice 2: a test that sends legend-engine's H2 text to
     *  DuckDB plans in it), and how the door admits a typed body. */
    private record Door(com.legend.database.PlanStyle style, com.legend.database.PlanStyle harnessStyle,
            java.util.function.UnaryOperator<com.legend.TypedQuery> admits) {
    }

    /** The table from the door to what it gives: the one place the edge's tests name a door. */
    private static Door door(com.legend.compat.HarnessDoor door) {
        return switch (door) {
            case PURE -> new Door(com.legend.edge.PureText.UPSTREAM, com.legend.compat.HarnessText.UPSTREAM,
                    com.legend.compat.UpstreamTestBodies::admittedForPure);
            case ENGINE -> new Door(com.legend.edge.PureText.ENGINE_TESTS, com.legend.compat.HarnessText.ENGINE_TESTS,
                    com.legend.compat.UpstreamTestBodies::admitted);
            case LITE -> throw new IllegalStateException("lite's own door is refused by HarnessDoor.current here");
        };
    }

    /** The plan style of the door this run is. */
    public static com.legend.database.PlanStyle style() {
        return DOOR.style();
    }

    /** The style of the door this run is, in the tests' harness's dialects. */
    public static com.legend.database.PlanStyle harnessStyle() {
        return DOOR.harnessStyle();
    }

    /** A typed body admitted as the door this run is admits one. */
    private static com.legend.TypedQuery admitted(com.legend.TypedQuery typed) {
        return DOOR.admits().apply(typed);
    }

    /** The platform's default options in the plan style of the door this run is ({@link #style}): a body
     *  whose answer is legend-pure's or legend-engine's exact text -- the engine-text natives ({@code toSQLString},
     *  {@code planToString}, the DDL generators), an activity's SQL -- which the product's style refuses by name
     *  (phase D's O3, 2026-11-13: legend-engine's text is the edge's). */
    public static ExecuteOptions upstream() {
        return Program.defaults().withStyle(style());
    }

    /** The compatibility rules' options under {@code mode} (census C1's K14, the orchestrator's ruling of 2026-11-17: a
     *  test of upstream's behaviour is an edge test, never a compatibility run on the product's door): upstream's
     *  leniencies and the edge's plan style. */
    public static ExecuteOptions compat(com.legend.testplan.PlanningOptions.JudgeMode mode) {
        // the compatibility rules' runs carry the compatibility edge, which names its rules (census C1, the orchestrator's
        // ruling of 2026-11-17)
        return ExecuteOptions.recording(new com.legend.compat.CompatEdge(new com.legend.compat.RawLedger.Recorder(),
                com.legend.executionplan.DataStores.none()), com.legend.executionplan.DataStores.none())
                .withJudgeMode(mode).withStyle(style());
    }

    /** {@link #compat(com.legend.testplan.PlanningOptions.JudgeMode)} under the host judge, the only judge in
     *  compatibility (rule 4 of the compatibility program's rules of record; A4 of the compatibility program, stage A
     *  ratified by the user 2026-11-19: until A4 the lane's judge, and the edge's tests ran under each). */
    public static ExecuteOptions compat() {
        return compat(com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    /** {@code body} run on the edge's door: typed, then admitted by the edge's test-body door (upstream's reading of a
     *  body, {@code compat.UpstreamTestBodies}: B3 step 2, 2026-11-24), planned under the compatibility rules'
     *  {@code options} and heard by the edge's run: admitted and planned as the door this run is ({@link #style}). */
    public static Program.Report run(String model, String body, @com.legend.base.Nullable String runtime,
            java.sql.Connection c, ExecuteOptions options) {
        return Program.run(model, body, runtime, c, upstream(options), com.legend.compat.AppealRun.with(null),
                EdgeProgram::admitted);
    }

    /** {@code options} if they plan in upstream's style, else refused by name: a body the edge's door admitted is
     *  upstream's reading, never planned by the product's rules (the review of B3 step 2's M1, 2026-11-24). Upstream's
     *  style in the tests' harness's dialects is upstream's style too ({@code compat.HarnessText.UPSTREAM}, 2026-11-26,
     *  the edition program's step 9, slice 2: a test that sends legend-engine's H2 text to DuckDB plans in it). */
    private static ExecuteOptions upstream(ExecuteOptions options) {
        if (options.planning().style() != style() && options.planning().style() != harnessStyle()) {
            throw new IllegalArgumentException("the edge's door admits a body for upstream's reading; its options plan"
                    + " in " + options.planning().style() + ", not the style of the door this run is (EdgeProgram.compat,"
                    + " upstream or style)");
        }
        return options;
    }

    /** The last statement's side of {@code body} run on the edge's door with {@code options} (the edge's style and its
     *  run hook together: census C1, the orchestrator's ruling of 2026-11-17, a mixed run is refused by name). */
    public static Lean.Result last(String model, String body, @com.legend.base.Nullable String runtime,
            java.sql.Connection c, ExecuteOptions options) {
        return run(model, body, runtime, c, options).side();
    }

    /** {@code body} run on the edge's door with a session of its own per use ({@link Program#runFresh}). */
    public static Program.Report runFresh(String model, String body, @com.legend.base.Nullable String runtime,
            ExecuteOptions options) {
        return Program.runFresh(model, body, runtime, upstream(options), com.legend.compat.AppealRun.with(null),
                EdgeProgram::admitted);
    }

    /** {@link #run} under {@link #compat()}. */
    public static Program.Report run(String model, String body, @com.legend.base.Nullable String runtime,
            java.sql.Connection c) {
        return run(model, body, runtime, c, compat());
    }
}
