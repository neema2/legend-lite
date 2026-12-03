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
 * ProgramKinds#afterInlining}), and plans what it takes back: the statement's type intact and no user call in it
 * ({@link StepAfterInlining#handed}). The product's programs install none. Some functions the platform declares have no
 * value the core computes -- a plan's text and a table's DDL (the catalog's routines, {@code NativeFn.JavaRoutine} and
 * {@code NativeFn.DdlStatement}) and a plan's handle ({@code executionPlan}): a call of one the step leaves in the
 * statement, or any where no step is installed, is refused by name ({@link StepAfterInlining#refusal}), at every door
 * (register S427). A plan handle's rows are data the step registers under the handle's scope ({@link
 * PlanEnv#planRows}), where the planner hands it the handle's call alone ({@code PlanAllocations.registerPlanRows}): the
 * step's contract is so wider than its signature -- it also writes those rows into the planner's environment (the
 * independent audit of 2026-12-03; the one-seam program's spike 4 narrows it).
 *
 * <p>Which doors admit those functions is which doors install a step: the two door definitions that run legend-engine's
 * and legend-pure's own tests, and no other ({@code compat.HarnessDoor}, the harness's door table, and {@code
 * compat.EngineProjectAudience}, a legend-engine project's own tests -- "the harness" in the ruling above), pinned by guards: who installs one ({@code
 * HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts}) and who implements one (the system architecture test's
 * host-door rule "onlyTheEdgeImplementsAStylesFacet AfterInlining"). Until 2026-12-03 a facet of the door's plan style
 * answered them inside the planner ({@code planner.UpstreamPlans}, {@code PlanStyle.facet}), which the product's style
 * refused.
 */
@FunctionalInterface
public interface AfterInlining {

    /** The statement the planner plans in place of {@code statement}, one of a body's statements after inlining
     *  and unrolling (or a plan handle's call, handed alone for its rows), {@code letPrefix} the lets before it,
     *  answered in the planner's own environment {@code env}. */
    TypedSpec statement(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env);
}
