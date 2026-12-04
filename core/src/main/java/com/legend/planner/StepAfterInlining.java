// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.NativeDispatch;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;

import java.util.List;

/**
 * The planner's side of the step after inlining ({@link AfterInlining}; census C07a and C07b of the one-edition
 * program, 2026-12-03): each statement handed out to the step a program installed and taken back checked -- its type
 * intact, no user call written into it -- and a call of a function whose value the core does not compute refused by
 * name where the step left one, or where none is installed. Its own class, so the step's interface is a bare signature
 * (the hook rules, HookRulingTest).
 */
public final class StepAfterInlining {

    private StepAfterInlining() {
    }

    /** The product's step, every program's but the tests' harness's: it answers nothing, and a call in the statement of
     *  a function whose value the core does not compute, a plan handle's included, is refused by name ({@link
     *  #refusal}). A step is always installed (the one-edition program's audit of 2026-12-03: an absent step, checked
     *  where it was read, was a decision by who is asking in every reader; it is an object of its own now, as {@code
     *  NoEdgeRun.NONE} is the product's run hook). */
    public static final AfterInlining REFUSING = StepAfterInlining::refusing;

    private static TypedSpec refusing(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        refuseAny(statement);
        return statement;
    }

    /** {@code statement} handed to {@code env}'s step and taken back checked: its type intact, no user call in it, and
     *  no call left of a function whose value the core does not compute (refused by name). */
    public static TypedSpec handed(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        TypedSpec back = env.afterInlining().statement(statement, letPrefix, specs, env);
        if (back != statement) {
            if (!back.info().equals(statement.info())) {
                throw new IllegalStateException("the step after inlining changed a statement's type, "
                        + statement.info() + " to " + back.info() + ": it answers a call in place, its type kept");
            }
            if (holdsAUserCall(back) && !holdsAUserCall(statement)) {
                throw new IllegalStateException("the step after inlining wrote a user call into a statement the inliner"
                        + " had none left in");
            }
        }
        // the same refusal on every door (build 3 of the one-edition program, 2026-12-04, the orchestrator's commit X on
        // the user's ruling "Okay we can delete the second PlanGen"): a plan or SQL text, a DDL text the step did not
        // answer, and a plan handle are refused by name, but the plan an execute runs, which the planner's plan-execute
        // normalization plans as its query (FramePlanner.chain); a plan it does not consume is refused by the same
        // sentence where the resolver meets it (StoreResolver, the executionPlan case)
        refuseAny(back);
        return back;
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

    private static void refuseAny(TypedSpec n) {
        if (noValueOfTheCores(n)) {
            throw refusal();
        }
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            // the call owns its arguments' evaluation context (assertError's catch): they are handed out where it plans
            // them (the rule of the routines' staging, which went 2026-12-04, kept)
            return;
        }
        if (n instanceof TypedNativeCall ex && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())
                && !ex.args().isEmpty() && ex.args().get(0) instanceof TypedNativeCall plan
                && PlatformTypes.EXECUTION_PLAN.equals(plan.callee().qualifiedName())) {
            // the plan an execute runs is its query executed: the planner's plan-execute normalization plans the build
            // (FramePlanner.chain), on every door; the build's own arguments and the execute's others are checked
            for (TypedSpec c : plan.children()) {
                refuseAny(c);
            }
            for (TypedSpec c : ex.args().subList(1, ex.args().size())) {
                refuseAny(c);
            }
            return;
        }
        for (TypedSpec c : n.children()) {
            refuseAny(c);
        }
    }

    private static boolean holdsAUserCall(TypedSpec n) {
        if (n instanceof TypedUserCall) {
            return true;
        }
        for (TypedSpec c : n.children()) {
            if (holdsAUserCall(c)) {
                return true;
            }
        }
        return false;
    }
}
