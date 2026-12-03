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
 * ONE NEUTRAL STEP AFTER INLINING (census C07a and C07b of the one-edition program; the user's ruling of 2026-12-03,
 * plan of record item 35, "Yes to the first two": the plan texts "answered on the body after inlining, where the core
 * answered them before the spike, through one neutral core step that hands the body out and takes it back checked (no
 * user call left, its types intact). The harness alone uses it; nothing in it names legend-engine").
 *
 * <p>The planner hands each statement of a body, inlined and unrolled, with the lets before it and the planner's own
 * environment, to the step the program installed ({@link PlanEnv#afterInlining}; a program's kinds hand it in,
 * {@link ProgramKinds#afterInlining}), and plans what it takes back: the statement's type intact and no user call in it
 * ({@link #handed}). The product's programs install none. Some functions the platform declares have no value the core
 * computes -- a plan's text and a table's DDL (the catalog's routines, {@code NativeFn.JavaRoutine} and
 * {@code NativeFn.DdlStatement}) and a plan's handle ({@code executionPlan}): a call of one the step leaves in the
 * statement, or any where no step is installed, is refused by name ({@link #refusal}), at every door (register S427). A
 * plan handle's rows are data the step registers under the handle's scope ({@link PlanEnv#planRows}), where the
 * planner hands it the handle's call alone ({@code PlanAllocations.registerPlanRows}).
 *
 * <p>Which doors admit those functions is which doors install a step: the tests' harness alone (its door definition,
 * {@code compat.HarnessDoor}, and legend-engine's project door), pinned by a guard
 * ({@code SystemArchitectureTest.onlyTheHarnessAnswersAfterInlining}). Until 2026-12-03 a facet of the door's plan
 * style answered them inside the planner ({@code planner.UpstreamPlans}, {@code PlanStyle.facet}), which the product's
 * style refused.
 */
@FunctionalInterface
public interface AfterInlining {

    /** The statement the planner plans in place of {@code statement}, one of a body's statements after inlining and
     *  unrolling (or a plan handle's call, handed alone for its rows), {@code letPrefix} the lets before it, answered in
     *  the planner's own environment {@code env}. */
    TypedSpec statement(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env);

    /** {@code statement} handed to {@code env}'s step and taken back checked: its type intact, no user call in it, and
     *  no call left of a function whose value the core does not compute (refused by name). With no step installed, the
     *  statement as it is, any such call in it refused by name. */
    static TypedSpec handed(TypedSpec statement, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        AfterInlining step = env.afterInlining();
        if (step == null) {
            refuseAny(statement, true);
            return statement;
        }
        TypedSpec back = step.statement(statement, letPrefix, specs, env);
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
    static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException("legend-engine's plan-text functions (toSQLString,"
                + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                + " executionPlan and the DDL text generators) are not a user's to call: no door answers them (legend-engine"
                + " refuses a query or a model that calls one when it compiles it, \"Function does not exist\"); the tests'"
                + " harness alone answers its own tests' calls");
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, or
     *  ({@code handles}) a plan handle. */
    static boolean noValueOfTheCores(TypedSpec call, boolean handles) {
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
