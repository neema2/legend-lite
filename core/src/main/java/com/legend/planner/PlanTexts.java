// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE PLAN-TEXT NATIVES' ANSWERS, given by the caller that plans a test body (C07b of the one-edition census, L7,
 * 2026-12-03; the user, the same day, "3/ okay", to relabelling them a hook of the tests' harness): a {@code planToString}
 * or {@code toSQLString} call's text, a deprecated {@code toDDL} statement's, the rows of an {@code executionPlan}
 * handle. They are legend-engine's own tests' and its own Java's, never a user's: legend-engine refuses a query or a
 * model that calls one when it compiles it ("Function does not exist"; register S427). So every query door refuses them
 * by name ({@link NoPlanTexts#NONE}, a planning environment's own), and only the test planner hands the planner an answer, the
 * one the tests' harness installed in its options ({@code testplan.PlanningOptions#upstreamPlans}). The planner asks
 * here only where the code it plans calls one; it names none of legend-engine's text. Until L7 a facet of the door's
 * plan style ({@code PlanStyle.facet}, its kind {@code planner.UpstreamPlans}), which lite's style refused and
 * legend-engine's query door refused by name ({@code edge.PureText.refusePlanText}).
 */
@com.legend.base.OpenLine("B2") public interface PlanTexts {

    /** A plan-text native's text ({@code planToString} and its unformatted form, {@code toSQLString} and its forms),
     *  for the planner's routine table ({@link PlanTextRoutines}). */
    String routineText(com.legend.builtin.NativeFn.JavaRoutine routine, NativeDispatch.RoutineCall call,
            List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env);

    /** A deprecated {@code toDDL} statement's text ({@code createTableStatement} and its family). */
    String ddlText(TypedNativeCall ds, PlanEnv env);

    /** The rows of an {@code executionPlan} call's handle under {@code scope} (table to rows: the plan, its nodes, its
     *  template functions, ...). The planner hands over the plan's facts as data: the execution context's
     *  {@code timeZone}, the query's {@code mappingFqn} and its enum-typed parameters' enumerations,
     *  {@code enumParameterFqns}. */
    java.util.Map<String, List<List<String>>> planRows(String scope, TypedNativeCall executionPlan,
            @com.legend.base.Nullable String timeZone, @com.legend.base.Nullable String mappingFqn,
            List<String> enumParameterFqns, SpecCompiler specs, PlanEnv env);
}
