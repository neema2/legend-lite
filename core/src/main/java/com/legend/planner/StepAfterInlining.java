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
 * THE REFUSAL AFTER INLINING: a call left in a statement, once inlined, of a function whose value the core does not
 * compute -- legend-engine's plan and SQL texts, its DDL text generators and its plan handle -- is refused by name,
 * register S427, the same on every door. The one exception is the plan an execute runs, which the planner's
 * plan-execute normalization plans as its query ({@code FramePlanner.chain}), decided by the predicate the
 * normalization reads ({@code FramePlanner.executedPlan}; one predicate since the audit of build 3 of the one-edition
 * program, its fix F3, 2026-12-04); a plan it does not consume is refused by the same sentence where the resolver meets
 * it ({@code StoreResolver}, the executionPlan case).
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

    /** {@code body}, inlined, with no call left in any statement of a function whose value the core does not compute
     *  (each refused by name), but the plan an execute runs, read with the statement's preceding lets as the
     *  normalization reads it. (Statement by statement, with no lets, until the audit of build 3 of the one-edition
     *  program, its fix F3, 2026-12-04.) */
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

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, a
     *  plan handle, or the plan of a test-data generation ({@code planTestDataGeneration}, typed as the generator's node
     *  of the "plan" kind: its plan's text and fetches went with legend-engine's plan text for tests). (A {@code handles}
     *  flag said, until build 3 of the one-edition program, 2026-12-04, whether a handle was refused: the harness's
     *  doors let one through for its rows, which went with the deletion.) */
    public static boolean noValueOfTheCores(TypedSpec call) {
        return NativeDispatch.RoutineCall.routineOf(call).isPresent()
                || call instanceof TypedNativeCall nc && (NativeFn.DdlStatement.of(nc.callee().id()).isPresent()
                        || PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName()))
                || call instanceof com.legend.compiler.spec.typed.TypedTestDataGen g && "plan".equals(g.flavor());
    }

    private static void refuseAny(TypedSpec n, List<TypedSpec> letPrefix) {
        if (noValueOfTheCores(n)) {
            throw refusal();
        }
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            // the call owns its arguments' evaluation context (assertError's catch): they are handed out where it plans
            // them (the rule of the routines' staging, which went 2026-12-04, kept)
            return;
        }
        if (n instanceof TypedNativeCall ex && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())) {
            TypedNativeCall plan = FramePlanner.executedPlan(ex, letPrefix);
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
