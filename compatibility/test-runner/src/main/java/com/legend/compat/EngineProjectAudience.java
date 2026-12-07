// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureText;

/**
 * A LEGEND-ENGINE PROJECT'S OWN TESTS, run as the product runs them (step 9's S3, 2026-11-30; the plan's section 0d.3;
 * the user's ruling D12, 2026-11-28: "Yes running engine user tests is product"). The third {@link
 * com.legend.test.Audience}, beside lite's own ({@code Audience.PRODUCT}) and the relational corpus's: legend-engine's
 * tests' plan style ({@link PureText#ENGINE_CONNECTION_DATA}), nothing recorded and no referee ({@code ExecuteOptions.NONE}'s
 * edge); a run that hears no appeal, prints each side a print was taken off at the edge, and judges by the
 * compatibility host forms ({@link ProjectRun}; defect F01 of the one-edition program's census, fixed in its L8,
 * 2026-12-02: until then lite's run with these forms, which refused every printed side); and the edge's test-body door
 * ({@link UpstreamTestBodies}, each print an assert's argument taken off by {@link UpstreamPrints}).
 *
 * <p>A user's assert on legend-engine's SQL text is refused by name: this style judges no engine text, so the assert
 * takes the ordinary path, where its upstream text native is refused at lowering (lite never promises upstream's SQL
 * text, CP-4). The corpus's audience judges it, with its referee; that is the tests' harness's alone.
 *
 * <p>Product code by D12. It sits in the tests' harness until step 9's S5 gives it {@code compatibility/test-runner},
 * beside the door it reads, which moves with it.
 */
public enum EngineProjectAudience implements com.legend.test.Audience {
    INSTANCE;

    /** LEGEND-ENGINE'S DOOR FOR A TEST BODY, ITS MEANING DEFINED ONCE (the one-edition program's L8, 2026-12-02, census
     *  C30; the user's word to option A, "Okay"): the plan style a body is planned in, with {@link #read}, the body's
     *  reader. The tests' harness's legend-engine door builds on the two (legend-engine's door in
     *  {@code compat.HarnessDoor}, the tests' harness's doors' one definition). The rest of
     *  each is its own and differs by what it runs: a project's tests record nothing and hear no appeal
     *  ({@link ProjectRun}); the harness records the SQL its tests send and hears appeals (its recorder, its referee).
     *  Each takes a final print off by {@link UpstreamPrints}: a project's tests always, the harness's where the harness
     *  asks. */
    // (BODY_STYLE, the plan style a body is planned in, PureText.ENGINE_TESTS: gone build 4 of the one-edition program, 2026-12-04 -- one value with the edge's
    // connection data, PureText.ENGINE_CONNECTION_DATA, which the door hands with a body's connections; its edition is read's)

    /** A test body as legend-engine's runners read it, before it is planned ({@link UpstreamTestBodies}): legend-engine's
     *  door's body reader, defined once. */
    public static com.legend.TypedQuery read(com.legend.TypedQuery typed) {
        return UpstreamTestBodies.admitted(typed);
    }

    /** The options a project's test runs with: legend-engine's body style and plan text, judged by the host alone --
     *  rule 4 of the compatibility program's rules of record, held in the options so that a test runner's own judge
     *  cannot replace it (the one-edition program's L8, 2026-12-02, census C26: the independent audit's finding 1). */
    @Override
    public com.legend.testdoor.ExecuteOptions options(boolean shared) {
        // the host judge: no judge asked for, so the one judge this door allows (withJudges, below; a judge asked for is
        // never replaced there, refused by name where it is another: the backfill audit of 2026-12-07)
        return com.legend.testdoor.ExecuteOptions.NONE
                // legend-engine's plan text for the plan-text functions its tests call (census C07b, 2026-12-03: until
                // then a facet of the body style)
                .withUpstreamPlans(EnginePlanTexts.INSTANCE)
                .withJudges(java.util.EnumSet.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST));
    }

    @Override
    public com.legend.testexec.EdgeRun edgeRun() {
        return ProjectRun.INSTANCE;
    }

    @Override
    public com.legend.TypedQuery admitted(com.legend.TypedQuery typed) {
        // legend-engine's deprecated toDDL texts written in the body (UpstreamDdlTexts: the planner's step after
        // inlining answered them until build 3 of the one-edition program's commit Z, 2026-12-04), then the print rule's
        // marks
        // (on legend-engine's connection data: its door's admit sets it, EngineComparisons.asTheDatabases, the one
        // place -- 2026-12-06, the independent audit of the PlanStyle build, 4b)
        return UpstreamPrints.marked(UpstreamDdlTexts.answered(read(typed)));
    }
}
