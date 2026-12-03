// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import java.util.List;

/**
 * THE PRODUCT'S ANSWER TO THE PLAN-TEXT HOOK ({@link UpstreamPlans}; the one-edition program's audit of 2026-12-03: an
 * absent hook, checked where it was read, was a decision by who is asking in each reader -- as {@code
 * testexec.NoEdgeRun.NONE} answers the run hook). It answers nothing: a call of a function whose value the core does not
 * compute is refused by name ({@code planner.StepAfterInlining#refusal}) -- the step after inlining the product's
 * ({@code StepAfterInlining.REFUSING}), a seed's setup SQL in legend-engine's text refused, and a body that binds a plan
 * handle refused before either judge plans it, so every judge reports the same failure. Every other implementation is
 * the tests' harness's ({@code compat.EnginePlanTexts}).
 */
public final class NoUpstreamPlans implements UpstreamPlans {

    /** Lite's runs: no plan text answered. */
    public static final NoUpstreamPlans NONE = new NoUpstreamPlans();

    private NoUpstreamPlans() {
    }

    @Override
    public com.legend.planner.AfterInlining afterInlining() {
        return com.legend.planner.StepAfterInlining.REFUSING;
    }

    @Override
    public List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        throw com.legend.planner.StepAfterInlining.refusal();
    }

    @Override
    public List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        throw com.legend.planner.StepAfterInlining.refusal();
    }

    /** A body that binds a plan handle ({@code executionPlan}'s value: legend-engine's plan, its nodes and its text),
     *  refused BY NAME before either judge plans it (D's hook fold, a4ac096b5, 2026-11-16): one place, so every judge
     *  reports the same failure -- where it had walled late, in the store resolver, under a generic message. */
    @Override
    public void check(com.legend.TypedQuery body) {
        for (com.legend.compiler.spec.typed.TypedSpec statement : body.body()) {
            if (bindsAPlanHandle(statement)) {
                throw com.legend.planner.StepAfterInlining.refusal();
            }
        }
    }

    private static boolean bindsAPlanHandle(com.legend.compiler.spec.typed.TypedSpec s) {
        if (s instanceof com.legend.compiler.spec.typed.TypedNativeCall n
                && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(n.callee().qualifiedName())) {
            return true;
        }
        for (com.legend.compiler.spec.typed.TypedSpec c : s.children()) {
            if (bindsAPlanHandle(c)) {
                return true;
            }
        }
        return false;
    }
}
