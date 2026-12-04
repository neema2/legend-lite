// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * SPIKE E3 (throwaway, a PRICING spike): the corpus door answering NO plan text and NO SQL text. The step after
 * inlining refuses by name (register S427's sentence, {@code StepAfterInlining.refusal}) every statement holding a
 * plan-text or SQL-text routine ({@code planToString} and kin, {@code toSQLString} and kin), and every statement holding
 * a plan handle but as the plan an {@code execute} runs (run from its build's own query, mapping and runtime,
 * {@code FramePlanner}'s plan-execute normalization): no handle is answered, none stands unanswered.
 * Left as they are, and counted: the deprecated DDL text generators (the step's own answer) and the seed SQL.
 */
public final class TextFreeEnginePlans implements com.legend.testplan.UpstreamPlans {

    public static final TextFreeEnginePlans INSTANCE = new TextFreeEnginePlans();

    private TextFreeEnginePlans() {
    }

    @Override
    public com.legend.planner.AfterInlining afterInlining() {
        return (statement, letPrefix, specs, env) -> {
            // SPIKE E3 (revised; the audit of E3's item 4): a plan handle is refused by name wherever it stands -- a
            // handle handed alone at its let's turn, or one inside a statement -- but as the plan an execute runs,
            // which the planner plans from its build (FramePlanner's plan-execute normalization): no rows are answered
            if (holdsAText(statement) || holdsAHandle(statement)) {
                throw com.legend.planner.StepAfterInlining.refusal();
            }
            return com.legend.edge.EnginePlans.AFTER_INLINING.statement(statement, letPrefix, specs, env);
        };
    }

    /** Whether {@code n} holds a plan-text or SQL-text routine's call, outside a call that owns its arguments'
     *  evaluation (assertError's catch: its arguments are handed out where it plans them). */
    private static boolean holdsAText(TypedSpec n) {
        if (com.legend.compiler.spec.NativeDispatch.RoutineCall.routineOf(n).isPresent()) {
            return true;
        }
        if (n instanceof TypedNativeCall co
                && com.legend.builtin.NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return false;
        }
        for (TypedSpec c : n.children()) {
            if (holdsAText(c)) {
                return true;
            }
        }
        return false;
    }

    /** SPIKE E3 (revised): whether {@code n} holds a plan handle ({@code executionPlan(...)}) other than as the plan
     *  an {@code execute(plan, ...)} runs, outside a call that owns its arguments' evaluation. */
    private static boolean holdsAHandle(TypedSpec n) {
        if (n instanceof TypedNativeCall nc) {
            String fqn = nc.callee().qualifiedName();
            if (com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(fqn)) {
                return true;
            }
            if (com.legend.builtin.NativeFn.ContextOwner.of(nc.callee().id()).isPresent()) {
                return false;
            }
            if (com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(fqn)
                    && !nc.args().isEmpty() && nc.args().get(0) instanceof TypedNativeCall plan
                    && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(plan.callee().qualifiedName())) {
                for (TypedSpec c : plan.args()) {
                    if (holdsAHandle(c)) {
                        return true;
                    }
                }
                for (TypedSpec c : nc.args().subList(1, nc.args().size())) {
                    if (holdsAHandle(c)) {
                        return true;
                    }
                }
                return false;
            }
        }
        for (TypedSpec c : n.children()) {
            if (holdsAHandle(c)) {
                return true;
            }
        }
        return false;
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

    @Override
    public void check(com.legend.TypedQuery body) {
    }
}
