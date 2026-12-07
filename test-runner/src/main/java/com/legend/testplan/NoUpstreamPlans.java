// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.util.List;

/**
 * THE PRODUCT'S ANSWER TO THE SEED-SQL-TEXT HOOK ({@link UpstreamPlans}: legend-engine's seed SQL text where a test asserts
 * on it; the plan-text hook until build 3 of the one-edition program and its audit's fix F5, 2026-12-04; the one-edition
 * program's audit of 2026-12-03: an absent hook, checked where it was read, was a decision by who is asking in each
 * reader -- as {@code testexec.NoEdgeRun.NONE} answers the run hook). It answers nothing: lite writes no text of
 * legend-engine's, so a test body on lite's own door that asserts on a seed's setup SQL text is refused by name, by the
 * refusal of a function whose value the core does not compute ({@code planner.StepAfterInlining#refusal}, register
 * S427).
 * (It refused a body binding a plan handle too, until the audit of build 3 of the one-edition program, its fix F1,
 * 2026-12-04; and the product's step after inlining, {@code StepAfterInlining.REFUSING}, until build 3's commit Z.) Every other implementation is
 * the tests' harness's ({@code compat.EnginePlanTexts}).
 */
public final class NoUpstreamPlans implements UpstreamPlans {

    /** Lite's runs: no seed SQL in legend-engine's text answered. */
    public static final NoUpstreamPlans NONE = new NoUpstreamPlans();

    private NoUpstreamPlans() {
    }

    @Override
    public List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        throw com.legend.compiler.spec.NoValueOfTheCores.refusal();
    }

    @Override
    public List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        throw com.legend.compiler.spec.NoValueOfTheCores.refusal();
    }

    // (check(body), which refused a body binding any plan handle -- the plan an execute runs included -- before either
    // judge planned it (D's hook fold, a4ac096b5, 2026-11-16): deleted 2026-12-04, the audit of build 3 of the one-edition program, its fix F1; the planner and the resolver
    // refuse every handle the plan-execute normalization does not consume, on every door alike)
}
