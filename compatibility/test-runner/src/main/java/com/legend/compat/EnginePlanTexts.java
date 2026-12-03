// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.planner.PlanEnv;

import java.util.List;

/**
 * LEGEND-ENGINE'S PLAN TEXT FOR ITS TESTS (C07b of the one-edition census, L7, 2026-12-03; the user, the same
 * day, "3/ okay", to relabelling it a harness hook): the answers to the plan-text natives legend-engine's and
 * legend-pure's tests call, and their seeds' setup SQL in legend-engine's text, each the edge's own
 * ({@code edge.EnginePlans}). Installed in a run's options by the doors that run those tests alone: the tests' harness's
 * door definition ({@code compat.HarnessDoor.dressed}) and legend-engine's project door ({@link EngineProjectAudience});
 * until L7 a facet of the edge's tests' styles, {@code PureText.UPSTREAM} and {@code ENGINE_TESTS}.
 */
public final class EnginePlanTexts implements com.legend.testplan.UpstreamPlans {

    /** The one instance. */
    public static final EnginePlanTexts INSTANCE = new EnginePlanTexts();

    private EnginePlanTexts() {
    }

    @Override
    public String routineText(com.legend.builtin.NativeFn.JavaRoutine routine, NativeDispatch.RoutineCall call,
            List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        return com.legend.edge.EnginePlans.TEXTS.routineText(routine, call, letPrefix, specs, env);
    }

    @Override
    public String ddlText(TypedNativeCall ds, PlanEnv env) {
        return com.legend.edge.EnginePlans.TEXTS.ddlText(ds, env);
    }

    @Override
    public java.util.Map<String, List<List<String>>> planRows(String scope, TypedNativeCall executionPlan,
            @com.legend.base.Nullable String timeZone, @com.legend.base.Nullable String mappingFqn,
            List<String> enumParameterFqns, SpecCompiler specs, PlanEnv env) {
        return com.legend.edge.EnginePlans.TEXTS.planRows(scope, executionPlan, timeZone, mappingFqn, enumParameterFqns,
                specs, env);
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
}
