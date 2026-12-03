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
 *                     (its door definition, {@code compat.HarnessDoor}, for a harness whose tests assert that text); none
 *                     elsewhere, where such an assert takes the ordinary path and its upstream text native is refused by
 *                     name at lowering (the one-edition program's L8, 2026-12-02, census C09: until then a facet of the
 *                     plan style, asked by {@code PlanStyle.answers})
 * @param upstreamPlans legend-engine's plan text, where the tests' harness installed it (its door definition,
 *                     {@code compat.HarnessDoor}, for a door that runs legend-engine's or legend-pure's tests): the
 *                     answers to the plan-text natives a body calls and its seeds' setup SQL in legend-engine's text;
 *                     none elsewhere, where each is refused by name (the one-edition program's L7, 2026-12-03, census
 *                     C07b: until then a facet of the plan style, {@code PlanStyle.facet})
 * @param setupText    setup SQL written for another database as the run's database runs it, where the tests' harness
 *                     installed a translator ({@link SetupText}, census C04, 2026-12-03); none elsewhere, where every
 *                     statement runs as written
 * @param judges       the judges the run's door allows (the one-edition program's L8, 2026-12-02, census C26's link "onto
 *                     the setting's judges"): options whose judge is not among them are refused by name wherever they are
 *                     made -- the host's alone at a compatibility door (rule 4 of the compatibility program's rules of
 *                     record: the host judge is compatibility's only judge), every judge at lite's own. Until L8 the test
 *                     planner held rule 4 by asking the run's style whether it was the product's.
 */
public record PlanningOptions(
        com.legend.testexecutionplan.Edge edge,
        com.legend.executionplan.DataStores stores,
        java.util.Set<com.legend.platform.Feature> features,
        JudgeMode judgeMode,
        java.util.Set<com.legend.platform.PlanOption> options,
        com.legend.database.PlanStyle style,
        boolean catalogPreloaded,
        @com.legend.base.Nullable EngineTestText sqlTextArm,
        @com.legend.base.Nullable UpstreamPlans upstreamPlans,
        java.util.Set<JudgeMode> judges,
        @com.legend.base.Nullable SetupText setupText) {

    public PlanningOptions {
        java.util.Objects.requireNonNull(edge, "edge");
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
        this(edge, stores, features, judgeMode, options, style, false, null, null,
                java.util.EnumSet.allOf(JudgeMode.class), null);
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
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, true, sqlTextArm, upstreamPlans, judges, setupText);
    }

    public PlanningOptions withJudgeMode(JudgeMode mode) {
        return new PlanningOptions(edge, stores, features, mode, options, style, catalogPreloaded, sqlTextArm, upstreamPlans, judges, setupText);
    }

    public PlanningOptions withFeatures(java.util.Set<com.legend.platform.Feature> f) {
        return new PlanningOptions(edge, stores, f, judgeMode, options, style, catalogPreloaded, sqlTextArm, upstreamPlans, judges, setupText);
    }

    /** Lite's own planning options for every query of the body ({@link com.legend.platform.PlanOption}). */
    public PlanningOptions withOptions(java.util.Set<com.legend.platform.PlanOption> o) {
        return new PlanningOptions(edge, stores, features, judgeMode, o, style, catalogPreloaded, sqlTextArm, upstreamPlans, judges, setupText);
    }

    /** These options with the program's statements written in {@code d}'s dialects (the spelling hook, D1.0: the
     *  compatibility edge's, {@code com.legend.edge.PureText}, for PCT and the corpus). */


    public PlanningOptions withStyle(com.legend.database.PlanStyle d) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, d, catalogPreloaded, sqlTextArm, upstreamPlans, judges, setupText);
    }

    /** These options with the tests' harness's SQL-text arm installed ({@code arm}), or none ({@code null}). */
    public PlanningOptions withSqlTextArm(@com.legend.base.Nullable EngineTestText arm) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, arm, upstreamPlans, judges,
                setupText);
    }

    /** These options with the tests' harness's plan text installed ({@code plans}), or none ({@code null}). */
    public PlanningOptions withUpstreamPlans(@com.legend.base.Nullable UpstreamPlans plans) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, sqlTextArm, plans,
                judges, setupText);
    }

    /** These options with the tests' harness's translator of setup SQL written for another database installed
     *  ({@code text}), or none ({@code null}). */
    public PlanningOptions withSetupText(@com.legend.base.Nullable SetupText text) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, sqlTextArm,
                upstreamPlans, judges, text);
    }

    /** {@code statement}, written for {@code writtenFor}, as a session on {@code session} runs it: translated where the
     *  tests' harness installed a translator, as written otherwise. */
    public String setupStatement(String statement, @com.legend.base.Nullable String writtenFor,
            com.legend.model.ConnectionDefinition.@com.legend.base.Nullable DatabaseType session) {
        return setupText == null ? statement : setupText.translated(statement, writtenFor, session);
    }

    /** The tests' harness's plan text, refused by name where it installed none (a seed's setup SQL in legend-engine's
     *  text, a plan handle). */
    public UpstreamPlans requireUpstreamPlans() {
        if (upstreamPlans == null) {
            throw com.legend.planner.NoPlanTexts.refusal();
        }
        return upstreamPlans;
    }

    /** These options with the judges their door allows ({@code allowed}); refused by name where the options' own judge is
     *  not among them. */
    public PlanningOptions withJudges(java.util.Set<JudgeMode> allowed) {
        return new PlanningOptions(edge, stores, features, judgeMode, options, style, catalogPreloaded, sqlTextArm,
                upstreamPlans, allowed, setupText);
    }
}
