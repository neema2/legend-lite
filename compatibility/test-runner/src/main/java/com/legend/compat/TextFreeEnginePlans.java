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
            // SPIKE E3 (revised; the audit of E3's item 4): no plan handle is answered, and one is refused by name
            // wherever a statement reads it -- written in place or read through a let bound to it -- but as the plan an
            // execute runs, which the planner plans from its build (FramePlanner's plan-execute normalization, which
            // traces the plan through the lets). A handle handed alone at its let's turn stands unanswered: its readers
            // are refused here; a let of one that nothing reads is refused at the door (SqlTextAtTheDoor.marked)
            if (statement instanceof TypedNativeCall ep
                    && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(ep.callee().qualifiedName())) {
                return statement;
            }
            if (holdsAText(statement) || holdsAHandle(statement, letPrefix)) {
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

    /** SPIKE E3 (revised): whether {@code n} reads a plan handle ({@code executionPlan(...)}, or a variable a let of
     *  {@code letPrefix} binds to one) other than as the plan an {@code execute(plan, ...)} runs, outside a call that owns
     *  its arguments' evaluation. */
    private static boolean holdsAHandle(TypedSpec n, List<TypedSpec> letPrefix) {
        if (isAHandle(n, letPrefix)) {
            return true;
        }
        if (n instanceof TypedNativeCall nc) {
            if (com.legend.builtin.NativeFn.ContextOwner.of(nc.callee().id()).isPresent()) {
                return false;
            }
            if (com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(nc.callee().qualifiedName())
                    && !nc.args().isEmpty() && isAHandle(nc.args().get(0), letPrefix)) {
                List<TypedSpec> rest = new java.util.ArrayList<>(nc.args().subList(1, nc.args().size()));
                if (nc.args().get(0) instanceof TypedNativeCall build) {
                    rest.addAll(build.args());
                }
                for (TypedSpec c : rest) {
                    if (holdsAHandle(c, letPrefix)) {
                        return true;
                    }
                }
                return false;
            }
        }
        for (TypedSpec c : n.children()) {
            if (holdsAHandle(c, letPrefix)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code n} is a plan handle: an {@code executionPlan(...)} call, or a variable bound to one. */
    private static boolean isAHandle(TypedSpec n, List<TypedSpec> letPrefix) {
        TypedSpec v = n instanceof com.legend.compiler.spec.typed.TypedVariable
                ? com.legend.compiler.spec.typed.Lets.bound(n, letPrefix) : n;
        return v instanceof TypedNativeCall c
                && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(c.callee().qualifiedName());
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
