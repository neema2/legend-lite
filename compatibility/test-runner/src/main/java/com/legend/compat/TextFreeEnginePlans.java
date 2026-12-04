// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * SPIKE E3 (throwaway, a PRICING spike): the corpus door answering NO plan text and NO SQL text. The step after
 * inlining refuses by name (register S427's sentence, {@code StepAfterInlining.refusal}) every statement holding a
 * plan-text or SQL-text routine ({@code planToString} and kin, {@code toSQLString} and kin), and answers no plan handle
 * (a handle handed alone is handed back with no rows: a plan executed for its rows is run from its build's own query,
 * mapping and runtime, {@code FramePlanner}'s plan-execute normalization; a handle's nodes read as text find no rows).
 * Left as they are, and counted: the deprecated DDL text generators (the step's own answer) and the seed SQL.
 */
public final class TextFreeEnginePlans implements com.legend.testplan.UpstreamPlans {

    public static final TextFreeEnginePlans INSTANCE = new TextFreeEnginePlans();

    private TextFreeEnginePlans() {
    }

    @Override
    public com.legend.planner.AfterInlining afterInlining() {
        return (statement, letPrefix, specs, env) -> {
            if (statement instanceof TypedNativeCall ep
                    && com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(ep.callee().qualifiedName())) {
                return statement;   // a plan handle: no rows
            }
            if (holdsAText(statement)) {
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
