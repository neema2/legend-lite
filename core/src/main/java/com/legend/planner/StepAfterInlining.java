// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import java.util.List;


/**
 * THE REFUSAL AFTER PLACEMENT: a call left in a statement, once inlined, resolved and placed, of a function whose value
 * the core does not compute -- legend-engine's plan and SQL texts, its DDL text generators and its plan handle -- is refused by name,
 * register S427, the same on every door: a text by S427's sentence, a plan by its own ({@code NativeFn.PLAN_NOT_A_VALUE},
 * the audit of build 3's follow-ups, its F-3, 2026-12-04). The one exception is the plan an execute runs, which the
 * planner's plan-execute normalization plans as its query ({@code FramePlanner.chain}), decided by the predicate the
 * normalization reads ({@code FramePlanner.executedPlan}; one predicate since the audit of build 3 of the one-edition
 * program, its fix F3, 2026-12-04); a plan it does not consume is refused by the plan's sentence where the resolver
 * meets it ({@code StoreResolver}, the executionPlan case).
 *
 * <p>Until build 3 of the one-edition program's commit Z (2026-12-04, the orchestrator's ruling on the user's "Okay we
 * can delete the second PlanGen") each statement was first handed to the step after inlining a program installed
 * ({@code planner.AfterInlining}, census C07a and C07b, 2026-12-03), which answered legend-engine's texts for its tests
 * and, last, its deprecated toDDL texts alone; those are written at a compatibility door's input since
 * ({@code compat.UpstreamDdlTexts}), and the step, its hook and its carriers are deleted. The class keeps its name.
 */
public final class StepAfterInlining {

    private StepAfterInlining() {
    }

    /** {@code body}, inlined, resolved and placed (the placement pass after store resolution has written each call as
     *  it is where it runs), with no call left in any statement of a function whose value the core does not compute
     *  (each refused by name), but the plan an execute runs, read with the statement's preceding lets as the
     *  normalization reads it. (Statement by statement, with no lets, until the audit of build 3 of the one-edition
     *  program, its fix F3, 2026-12-04. Before store resolution until the placement-pass build, 2026-12-07, where a call
     *  the pass deletes -- the operand of a comparison across types it answers false outside a store query -- was
     *  refused first: its two callers, ProductStatements and BodyPlanner.stagedSide, ask it after the resolver.) */
    public static List<TypedSpec> checked(List<TypedSpec> body) {
        for (int i = 0; i < body.size(); i++) {
            refuseAny(body.get(i), body.subList(0, i));
        }
        return body;
    }

    /** The refusal by name of a call of a function whose value the core does not compute (register S427). */
    public static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException(NativeFn.NOT_A_USERS_TO_CALL);
    }

    /** The refusal by name of {@code call}: a plan, or an execute of one, by the plan's sentence
     *  ({@link NativeFn#PLAN_NOT_A_VALUE}: what lite does not do, the audit of build 3's follow-ups, its F-3,
     *  2026-12-04); any other function whose value the core does not compute by S427's ({@link #refusal}). */
    static com.legend.error.NotImplementedException refusalOf(TypedSpec call) {
        return planHandle(call) || call instanceof TypedNativeCall ex
                && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())
                ? new com.legend.error.NotImplementedException(NativeFn.PLAN_NOT_A_VALUE) : refusal();
    }

    /** What lite says of a plan executed WITH parameter values: lite's gap, not a ruled refusal -- legend-engine runs
     *  such a plan, and legend-engine's and legend-pure's editions admit the plan (the second audit of build 3's fixes,
     *  its item 2, 2026-12-04: S427's sentence, which says legend-engine refuses the call, was untrue for it; until
     *  that build's audit, fix F3, the normalization's own wall said "parametersValues binding pending"). */
    public static final String PLAN_VALUES_NOT_BOUND = "meta::pure::executionPlan::execute with parameter values is not"
            + " run yet: lite plans the plan an execute runs as its query, and binds no parameter values into it";

    /** The refusal by name of a plan executed with parameter values ({@link #PLAN_VALUES_NOT_BOUND}). */
    public static com.legend.error.NotImplementedException planValuesNotBound() {
        return new com.legend.error.NotImplementedException(PLAN_VALUES_NOT_BOUND);
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, a
     *  plan handle, or the plan of a test-data generation ({@code planTestDataGeneration}, typed as the generator's node
     *  of the "plan" kind: its plan's text and fetches went with legend-engine's plan text for tests). (A {@code handles}
     *  flag said, until build 3 of the one-edition program, 2026-12-04, whether a handle was refused: the harness's
     *  doors let one through for its rows, which went with the deletion.) */
    public static boolean noValueOfTheCores(TypedSpec call) {
        return NativeDispatch.RoutineCall.routineOf(call).isPresent()
                || call instanceof TypedNativeCall nc && NativeFn.DdlStatement.of(nc.callee().id()).isPresent()
                || planHandle(call);
    }

    /** Whether {@code call} builds a plan: {@code executionPlan}, or the generator's plan. */
    private static boolean planHandle(TypedSpec call) {
        return call instanceof TypedNativeCall nc && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName())
                || call instanceof com.legend.compiler.spec.typed.TypedTestDataGen g && "plan".equals(g.flavor());
    }

    private static void refuseAny(TypedSpec n, List<TypedSpec> letPrefix) {
        if (noValueOfTheCores(n)) {
            throw refusalOf(n);
        }
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            // the call owns its arguments' evaluation context (assertError's catch): they are handed out where it plans
            // them (the rule of the routines' staging, which went 2026-12-04, kept)
            return;
        }
        if (n instanceof TypedNativeCall ex && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())) {
            TypedNativeCall plan = FramePlanner.executedPlan(ex, letPrefix);
            if (plan == null && FramePlanner.executedBuild(ex, letPrefix) != null) {
                // a build executed with parameter values: lite's gap, by a sentence of its own
                throw planValuesNotBound();
            }
            if (plan != null) {
                // the plan an execute runs is its query executed: the planner's plan-execute normalization plans the
                // build (FramePlanner.chain), on every door; the build's own arguments and the execute's others are
                // checked
                for (TypedSpec c : plan.children()) {
                    refuseAny(c, letPrefix);
                }
                for (TypedSpec c : ex.args().subList(1, ex.args().size())) {
                    refuseAny(c, letPrefix);
                }
                return;
            }
        }
        for (TypedSpec c : n.children()) {
            refuseAny(c, letPrefix);
        }
    }
}
