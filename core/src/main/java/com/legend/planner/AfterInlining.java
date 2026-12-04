// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * ONE NEUTRAL STEP AFTER INLINING (census C07a and C07b of the one-edition program; the user's ruling of 2026-12-03,
 * plan of record item 35, "Yes to the first two": the plan texts "answered on the body after inlining, where the core
 * answered them before the spike, through one neutral core step that hands the body out and takes it back checked (no
 * user call left, its types intact). The harness alone uses it; nothing in it names legend-engine").
 *
 * <p>The planner hands each statement of a body, inlined and unrolled, with the lets before it and the planner's own
 * environment, to the step the program installed ({@link PlanEnv#afterInlining}; a program's kinds hand it in, {@link
 * ProgramKinds#afterInlining}), at its one point after inlining ({@link StepAfterInlining#afterInlining}, reached three
 * ways: the statement road, the side road and a helper's assert root; and a let's turn), and plans
 * what it takes back: the statement's type intact and no user call in it. The product's programs install {@link
 * StepAfterInlining#REFUSING}. Some functions the platform declares have no value the core computes -- a plan's text
 * and a table's DDL (the catalog's routines, {@code NativeFn.JavaRoutine} and {@code NativeFn.DdlStatement}), a plan's
 * handle ({@code executionPlan}) and a seed's setup SQL in legend-engine's text ({@code setUpDataSQLs}, where it is a
 * statement's value): a call of one the step leaves in the statement, or any the product's step meets, is refused by
 * name ({@link StepAfterInlining#refusal}), at every door (register S427). The step's contract is exactly its signature
 * (the one-seam program's build B, 2026-12-04): a plan handle's rows are data it RETURNS in the handle's place ({@code
 * compiler.spec.typed.TypedPlanHandleRows}), which the planner registers itself under the handle's scope; it writes
 * nothing into the planner's environment (until then it wrote a handle's rows there, where the planner handed it the
 * handle's call alone).
 *
 * <p>Which doors admit those functions is which doors install a step: the two door definitions that run legend-engine's
 * and legend-pure's own tests, and no other ({@code compat.HarnessDoor}, the harness's door table, and {@code
 * compat.EngineProjectAudience}, a legend-engine project's own tests -- "the harness" in the ruling above), pinned by guards: who installs one ({@code
 * HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts}) and who implements one (the system architecture test's
 * host-door rule "onlyTheEdgeImplementsAStylesFacet AfterInlining"); each installs it in the run's options ({@code
 * testplan.PlanningOptions#withAfterInlining}; until 2026-12-04 through {@code testplan.UpstreamPlans}). Until
 * 2026-12-03 a facet of the door's plan style answered them inside the planner ({@code planner.UpstreamPlans}, {@code
 * PlanStyle.facet}), which the product's style refused.
 */
@FunctionalInterface
public interface AfterInlining {

    /** The statement the planner plans in place of {@code statement}, one of a body's statements after inlining
     *  and unrolling, {@code letPrefix} the lets before it, answered in the planner's own environment {@code env}
     *  (read, never written). */
    TypedSpec statement(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env);
}
