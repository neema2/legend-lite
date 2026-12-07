// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

/**
 * WHAT A TEST BODY'S PLANNING READS of the caller's options (the plan-as-data design's slice 5, 2026-11-09): the
 * compatibility edge (its planning hook), the data stores a load's reference is read from for its digest (data, never
 * a function: docs/DATA_IN_THE_PLAN_2026_11_09.md L1, 2026-11-09), the feature flags, the judge, and the rules the asserts
 * are judged by. The door makes it from its own options ({@code ExecuteOptions.planning}); the run's options -- the
 * system connections -- are never planning's.
 *
 * @param spelling     the dialects the program's statements are written in (D1.0's spelling hook)
 * @param options      lite's own planning options for every query of the body ({@link com.legend.platform.PlanOption}:
 *                     the tests turn on {@code DETERMINISTIC_AS_OF})
 * @param style        where the body's statements take their dialects (phase D's D1.0: the product's own, or the
 *                     compatibility edge's)
 * @param judges       the judges the run's door allows (the one-edition program's L8, 2026-12-02, census C26's link "onto
 *                     the setting's judges"): options whose judge is not among them are refused by name wherever they are
 *                     made -- the host's alone at a compatibility door (rule 4 of the compatibility program's rules of
 *                     record: the host judge is compatibility's only judge), every judge at lite's own. Until L8 the test
 *                     planner held rule 4 by asking the run's style whether it was the product's.
 * @param judge        the door's OWN judge, the one its asserts are planned for where none is asked: data the door states
 *                     beside the judges it allows ({@link #withJudges}), never derived from them -- the product's, both
 *                     judges (tenet 5 of the six); a compatibility door's, the host's (the backfill fixes, 2026-12-07,
 *                     the build audit's SHOULD-FIX 3: until then {@link #judgeMode} worked it out from the allowed set,
 *                     a second definition beside {@code compat.HarnessDoor}'s, and the BOTH it fell back to was never
 *                     checked against that set)
 * (sqlTextArm, the arm that judged an assert on legend-engine's SQL text where the tests' harness installed it: deleted
 * with the arm, the one-seam program's build 1, 2026-12-04 -- the corpus's door recognises such an assert itself,
 * {@code compat.SqlTextAtTheDoor})
 * @param upstreamPlans the tests' harness's plan text ({@link UpstreamPlans}: the step after inlining that answers the
 *                     plan-text functions a body calls, and its seeds' setup SQL in legend-engine's text), where the door
 *                     definition that runs legend-engine's or legend-pure's tests installed it; the product's elsewhere,
 *                     {@link NoUpstreamPlans#NONE}, which refuses each such call by name (census C07a and C07b of the
 *                     one-edition program, 2026-12-03: until then a facet of the plan style; never absent since the
 *                     program's audit of that day)
 */
public record PlanningOptions(
        com.legend.testexecutionplan.Edge edge,
        com.legend.executionplan.DataStores stores,
        java.util.Set<com.legend.platform.Feature> features,
        @com.legend.base.Nullable JudgeMode judgeMode,
        java.util.Set<com.legend.platform.PlanOption> options,
        com.legend.database.PlanStyle style,
        boolean catalogPreloaded,
        java.util.Set<JudgeMode> judges,
        JudgeMode judge,
        UpstreamPlans upstreamPlans) {

    public PlanningOptions {
        java.util.Objects.requireNonNull(edge, "edge");
        java.util.Objects.requireNonNull(upstreamPlans, "upstreamPlans");
        java.util.Objects.requireNonNull(stores, "stores");
        java.util.Objects.requireNonNull(style, "style");
        features = java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(features));
        // an enum set: its order the declaration's (NoSaltedIterationOrderTest)
        options = options.isEmpty() ? java.util.Set.of()
                : java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(options));
        if (judges.isEmpty()) {
            throw new IllegalArgumentException("a run whose door allows no judge");
        }
        judges = java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(judges));
        java.util.Objects.requireNonNull(judge, "judge");
        // every judge, the door's own and the one asked for alike, is one the door allows, refused by name otherwise
        for (JudgeMode mode : judgeMode == null ? java.util.List.of(judge) : java.util.List.of(judge, judgeMode)) {
            if (!judges.contains(mode)) {
                throw new IllegalArgumentException("the " + mode + " judge: this run's door allows " + judges + " (the"
                        + " host judge is compatibility's only judge, rule 4 of the compatibility program's rules of"
                        + " record)");
            }
        }
    }

    /** The judge the body's asserts are planned for: the one asked for ({@link #withJudgeMode}), else the door's own
     *  ({@link #judge}). A judge asked for is never replaced (the backfill audit of 2026-12-07: from 2026-12-06 a door
     *  allowing one judge replaced it silently, by call order). */
    @Override
    public JudgeMode judgeMode() {
        return judgeMode != null ? judgeMode : judge;
    }

    /** These options judged as {@code run}'s are: the judge {@code run} asks for, none where it asks for none -- these
     *  options' door's own then, never {@code run}'s door's default made explicit (the backfill fixes, 2026-12-07: a
     *  runner judging as {@code ExecuteOptions.NONE} at a compatibility door had every test refused as "the BOTH
     *  judge"). */
    public PlanningOptions judgedAs(PlanningOptions run) {
        return new PlanningOptions(edge, stores, features, run.judgeMode, options, style, catalogPreloaded, judges,
                judge, upstreamPlans);
    }

    /** Options whose catalog holds no preloaded model: the body's model is registered in its run's turn. */
    public PlanningOptions(com.legend.testexecutionplan.Edge edge, com.legend.executionplan.DataStores stores,
            java.util.Set<com.legend.platform.Feature> features, @com.legend.base.Nullable JudgeMode judgeMode,
            java.util.Set<com.legend.platform.PlanOption> options, com.legend.database.PlanStyle style) {
        this(edge, stores, features, judgeMode, options, style, false,
                java.util.EnumSet.allOf(JudgeMode.class), JudgeMode.BOTH, NoUpstreamPlans.NONE);
    }

    /** The assert judge of a RUN (docs/JUDGING_TWO_MODES): HOST -- the verdict of record, judged in Java over each
     *  side's plan result; DATABASE -- both sides planned and the database returns the verdict row (VerdictSql, a plan
     *  whose one row is the verdict); BOTH -- the agreement gate (the plan path program's step 6, 2026-10-18): both
     *  judges, the host's verdict of record, a disagreement a failure naming both (AgreementArm). One mode per run,
     *  carried on the run's options -- never a JVM global. The one judge-mode enumeration (2026-11-09: the door's
     *  options kept a copy of it, mapped by a switch). */
    public enum JudgeMode { HOST, DATABASE, BOTH }

    /** CONNECTION DATA (piece 2A, 2026-12-05, form (ii)): the session's database already holds the system catalog.
     *  These options over the corpus's PRELOADED catalog (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md):
     *  the body names the catalog named for its model ({@code SystemCatalog.preloaded}) and places no registration of
     *  the model's rows. Nothing is trusted: where no preload made that catalog in the process, or the process's catalog
     *  is another, exec refuses the run by the catalog's name. */
    public PlanningOptions withCatalogPreloaded() {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, true, judges, judge,
                upstreamPlans);
    }

    public PlanningOptions withJudgeMode(JudgeMode mode) {
        return new PlanningOptions(edge, stores, features, mode, options, style, catalogPreloaded, judges, judge,
                upstreamPlans);
    }

    public PlanningOptions withFeatures(java.util.Set<com.legend.platform.Feature> f) {
        return new PlanningOptions(edge, stores, f, judgeMode, options, style, catalogPreloaded, judges, judge,
                upstreamPlans);
    }

    /** Lite's own planning options for every query of the body ({@link com.legend.platform.PlanOption}). */
    public PlanningOptions withOptions(java.util.Set<com.legend.platform.PlanOption> o) {
        return new PlanningOptions(edge, stores, features, judgeMode, o, style, catalogPreloaded, judges, judge,
                upstreamPlans);
    }

    /** These options with the program's statements written in {@code d}'s dialects (the spelling hook, D1.0: the
     *  compatibility edge's, {@code com.legend.edge.PureText}, for PCT and the corpus). */
    public PlanningOptions withStyle(com.legend.database.PlanStyle d) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, d, catalogPreloaded, judges, judge,
                upstreamPlans);
    }

    /** These options with the plan text {@code plans} installed: the tests' harness's (the step after inlining that
     *  answers the plan-text functions a body calls, and its seeds' setup SQL in legend-engine's text), or the
     *  product's, {@link NoUpstreamPlans#NONE}, which refuses each such call by name (census C07b, 2026-12-03). */
    public PlanningOptions withUpstreamPlans(UpstreamPlans plans) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded,
                judges, judge, plans);
    }

    /** These options with the judges their door allows ({@code allowed}) and its own judge ({@code own}, one of them);
     *  refused by name where a judge asked for, or the door's own, is not among them, in either order (the
     *  constructor). Options that asked for none take the door's own ({@link #judgeMode}). */
    public PlanningOptions withJudges(java.util.Set<JudgeMode> allowed, JudgeMode own) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded,
                allowed, own, upstreamPlans);
    }
}
