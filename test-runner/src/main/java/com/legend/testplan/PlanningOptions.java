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
 * @param sqlTextArm   the arm that judges an assert on legend-engine's SQL text, where the tests' harness installed it
 *                     (its door definition, {@code compat.HarnessDoor}, for a harness whose tests assert that text); the
 *                     product's elsewhere, {@link NoEngineTestText#NONE}, which claims no assert, so such an assert
 *                     takes the ordinary path and its upstream text native is refused by name at lowering (the one-edition program's L8, 2026-12-02, census C09: until then a facet of the
 *                     plan style, asked by {@code PlanStyle.answers})
 * @param judges       the judges the run's door allows (the one-edition program's L8, 2026-12-02, census C26's link "onto
 *                     the setting's judges"): options whose judge is not among them are refused by name wherever they are
 *                     made -- the host's alone at a compatibility door (rule 4 of the compatibility program's rules of
 *                     record: the host judge is compatibility's only judge), every judge at lite's own. Until L8 the test
 *                     planner held rule 4 by asking the run's style whether it was the product's.
 * @param afterInlining the tests' harness's plan text ({@code planner.AfterInlining}: the step after inlining that answers the
 *                     plan-text functions a body calls, and its seeds' setup SQL in legend-engine's text), where the door
 *                     definition that runs legend-engine's or legend-pure's tests installed it; the product's elsewhere,
 *                     {@code StepAfterInlining.REFUSING}, which refuses each such call by name (census C07a and C07b of the
 *                     one-edition program, 2026-12-03: until then a facet of the plan style; never absent since the
 *                     program's audit of that day)
 */
public record PlanningOptions(
        com.legend.testexecutionplan.Edge edge,
        com.legend.executionplan.DataStores stores,
        java.util.Set<com.legend.platform.Feature> features,
        JudgeMode judgeMode,
        java.util.Set<com.legend.platform.PlanOption> options,
        com.legend.database.PlanStyle style,
        boolean catalogPreloaded,
        EngineTestText sqlTextArm,
        java.util.Set<JudgeMode> judges,
        com.legend.planner.AfterInlining afterInlining) {

    public PlanningOptions {
        java.util.Objects.requireNonNull(edge, "edge");
        java.util.Objects.requireNonNull(afterInlining, "afterInlining");
        java.util.Objects.requireNonNull(sqlTextArm, "sqlTextArm");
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
        if (!judges.contains(judgeMode)) {
            throw new IllegalArgumentException("the " + judgeMode + " judge: this run's door allows " + judges + " (the"
                    + " host judge is compatibility's only judge, rule 4 of the compatibility program's rules of record)");
        }
    }

    /** Options whose catalog holds no preloaded model: the body's model is registered in its run's turn. */
    public PlanningOptions(com.legend.testexecutionplan.Edge edge, com.legend.executionplan.DataStores stores,
            java.util.Set<com.legend.platform.Feature> features, JudgeMode judgeMode,
            java.util.Set<com.legend.platform.PlanOption> options, com.legend.database.PlanStyle style) {
        this(edge, stores, features, judgeMode, options, style, false, NoEngineTestText.NONE,
                java.util.EnumSet.allOf(JudgeMode.class), com.legend.planner.StepAfterInlining.REFUSING);
    }

    /** The assert judge of a RUN (docs/JUDGING_TWO_MODES): HOST -- the verdict of record, judged in Java over each
     *  side's plan result; DATABASE -- both sides planned and the database returns the verdict row (VerdictSql, a plan
     *  whose one row is the verdict); BOTH -- the agreement gate (the plan path program's step 6, 2026-10-18): both
     *  judges, the host's verdict of record, a disagreement a failure naming both (AgreementArm). One mode per run,
     *  carried on the run's options -- never a JVM global. The one judge-mode enumeration (2026-11-09: the door's
     *  options kept a copy of it, mapped by a switch). */
    public enum JudgeMode { HOST, DATABASE, BOTH }

    /** These options over the corpus's PRELOADED catalog (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md):
     *  the body names the catalog named for its model ({@code SystemCatalog.preloaded}) and places no registration of
     *  the model's rows. Nothing is trusted: where no preload made that catalog in the process, or the process's catalog
     *  is another, exec refuses the run by the catalog's name. */
    public PlanningOptions withCatalogPreloaded() {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, true, sqlTextArm, judges,
                afterInlining);
    }

    public PlanningOptions withJudgeMode(JudgeMode mode) {
        return new PlanningOptions(edge, stores, features, mode, options, style, catalogPreloaded, sqlTextArm, judges,
                afterInlining);
    }

    public PlanningOptions withFeatures(java.util.Set<com.legend.platform.Feature> f) {
        return new PlanningOptions(edge, stores, f, judgeMode, options, style, catalogPreloaded, sqlTextArm, judges,
                afterInlining);
    }

    /** Lite's own planning options for every query of the body ({@link com.legend.platform.PlanOption}). */
    public PlanningOptions withOptions(java.util.Set<com.legend.platform.PlanOption> o) {
        return new PlanningOptions(edge, stores, features, judgeMode, o, style, catalogPreloaded, sqlTextArm, judges,
                afterInlining);
    }

    /** These options with the program's statements written in {@code d}'s dialects (the spelling hook, D1.0: the
     *  compatibility edge's, {@code com.legend.edge.PureText}, for PCT and the corpus). */


    public PlanningOptions withStyle(com.legend.database.PlanStyle d) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, d, catalogPreloaded, sqlTextArm, judges,
                afterInlining);
    }

    /** These options with the SQL-text arm {@code arm} installed: the tests' harness's, or the product's, {@link
     *  NoEngineTestText#NONE}, which claims no assert. */
    public PlanningOptions withSqlTextArm(EngineTestText arm) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, arm, judges,
                afterInlining);
    }

    /** These options with the step after inlining {@code step} installed: the tests' harness's (it answers the
     *  plan-text functions a body calls, a plan handle's rows and its seeds' setup SQL in legend-engine's text), or the
     *  product's, {@code StepAfterInlining.REFUSING}, which refuses each such call by name (the one-seam program's build B, 2026-12-04: until
     *  then a hook of four members, {@code UpstreamPlans}). */
    public PlanningOptions withAfterInlining(com.legend.planner.AfterInlining step) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, sqlTextArm,
                judges, step);
    }

    /** These options with the judges their door allows ({@code allowed}); refused by name where the options' own judge is
     *  not among them. */
    public PlanningOptions withJudges(java.util.Set<JudgeMode> allowed) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, sqlTextArm,
                allowed, afterInlining);
    }
}
