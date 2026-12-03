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
        refuseAny(statement, true);
        return statement;
    }

    /** The refusal of a call whose value the core does not compute: its own kind, so a caller that tolerates a plan's
     *  named refusals as "no rows" never takes it for one ({@code PlanAllocations.registerPlanRows}). */
    public static final class Refused extends com.legend.error.NotImplementedException {
        Refused(String message) {
            super(message);
        }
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
        // a plan handle stays: its rows are data the step registered (PlanAllocations.registerPlanRows reads them)
        refuseAny(back, false);
        return back;
    }

    /** The refusal by name of a call of a function whose value the core does not compute (register S427). */
    public static Refused refusal() {
        return new Refused("legend-engine's plan-text functions (toSQLString,"
                + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                + " executionPlan and the DDL text generators) are not a user's to call: no door answers them"
                + " (legend-engine refuses a query or a model that calls one when it compiles it, \"Function does not"
                + " exist\"); the tests' harness alone answers its own tests' calls");
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, or
     *  ({@code handles}) a plan handle. */
    public static boolean noValueOfTheCores(TypedSpec call, boolean handles) {
        return NativeDispatch.RoutineCall.routineOf(call).isPresent()
                || call instanceof TypedNativeCall nc && (NativeFn.DdlStatement.of(nc.callee().id()).isPresent()
                        || handles && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName()));
    }

    private static void refuseAny(TypedSpec n, boolean handles) {
        if (noValueOfTheCores(n, handles)) {
            throw refusal();
        }
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            // the call owns its arguments' evaluation context (assertError's catch): they are handed out where it plans
            // them (NativeDispatch.stage's rule, kept)
            return;
        }
        for (TypedSpec c : n.children()) {
            refuseAny(c, handles);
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
