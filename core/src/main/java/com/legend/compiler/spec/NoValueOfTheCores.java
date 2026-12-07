// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import java.util.List;

/**
 * A CALL OF A FUNCTION WHOSE VALUE THE CORE DOES NOT COMPUTE (register S427): legend-engine's plan and SQL texts, its DDL
 * text generators and its plan handle. The one predicate and the one refusal (the placement-pass build, 2026-12-07, the
 * orchestrator's ruling (a)): the store resolver passes such a call through as it is, never descending into its
 * arguments, and refuses it by name at the end of every top-level resolution, after the placement pass ({@link #refused},
 * {@code resolver.StoreResolver#resolve}), on every road that resolves (the audit of that build, SHOULD-FIX 4: the
 * planner's two callers of the refusal until then, {@code planner.StepAfterInlining.checked}, left two roads
 * unrefused). The one exception is the plan an execute runs, which the planner's plan-execute normalization plans as its
 * query ({@code planner.FramePlanner.chain}), decided by one predicate ({@link #executedPlan}).
 */
public final class NoValueOfTheCores {

    private NoValueOfTheCores() {
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, a
     *  plan handle, or the plan of a test-data generation ({@code planTestDataGeneration}, typed as the generator's node
     *  of the "plan" kind: its plan's text and fetches went with legend-engine's plan text for tests). */
    public static boolean of(TypedSpec call) {
        return NativeDispatch.RoutineCall.routineOf(call).isPresent()
                || call instanceof TypedNativeCall nc && NativeFn.DdlStatement.of(nc.callee().id()).isPresent()
                || planHandle(call);
    }

    /** Whether {@code call} builds a plan: {@code executionPlan}, or the generator's plan. */
    public static boolean planHandle(TypedSpec call) {
        return call instanceof TypedNativeCall nc && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName())
                || call instanceof com.legend.compiler.spec.typed.TypedTestDataGen g && "plan".equals(g.flavor());
    }

    /** The refusal by name of a call of a function whose value the core does not compute (register S427): one sentence
     *  for every door, the test runner's arms included ({@code planner.StepAfterInlining.refusal} until the audit of the
     *  placement-pass build, 2026-12-07, when the refusal moved here and that class held nothing else). */
    public static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException(NativeFn.NOT_A_USERS_TO_CALL);
    }

    /** The sentence of a plan executed with parameter values: lite's gap, no ruled refusal (the second audit of build 3's
     *  fixes, its item 2, 2026-12-04: S427's sentence, which says legend-engine refuses the call, was untrue for it). */
    public static final String PLAN_VALUES_NOT_BOUND = "meta::pure::executionPlan::execute with parameter values is not"
            + " run yet: lite plans the plan an execute runs as its query, and binds no parameter values into it";

    /** The refusal by name of a plan executed with parameter values ({@link #PLAN_VALUES_NOT_BOUND}). */
    public static com.legend.error.NotImplementedException planValuesNotBound() {
        return new com.legend.error.NotImplementedException(PLAN_VALUES_NOT_BOUND);
    }

    /** {@code body}, resolved and placed, with no call left in any statement of a function whose value the core does
     *  not compute (each refused by name), but the plan an execute runs, read with the statement's preceding lets as
     *  the normalization reads it. */
    public static List<TypedSpec> refused(List<TypedSpec> body) {
        for (int i = 0; i < body.size(); i++) {
            refuseAny(body.get(i), body.subList(0, i));
        }
        return body;
    }

    /** The refusal by name of {@code call}: a plan, or an execute of one, by the plan's sentence
     *  ({@link NativeFn#PLAN_NOT_A_VALUE}: what lite does not do, the audit of build 3's follow-ups, its F-3,
     *  2026-12-04); any other function whose value the core does not compute by S427's
     *  ({@link NativeFn#NOT_A_USERS_TO_CALL}). */
    public static com.legend.error.NotImplementedException refusalOf(TypedSpec call) {
        return planHandle(call) || call instanceof TypedNativeCall ex
                && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())
                ? new com.legend.error.NotImplementedException(NativeFn.PLAN_NOT_A_VALUE) : refusal();
    }

    /** THE PLAN AN EXECUTE RUNS: the {@code executionPlan(...)} build {@code execute} executes, where the planner's
     *  plan-execute normalization plans it as its query, else null. The one predicate for it: the normalization plans
     *  the build it names and refuses the rest, and {@link #refused} leaves exactly it unrefused. The plan argument is
     *  the build, written in place or bound by one of {@code letPrefix}'s lets; the values are none, written or bound by
     *  a let: binding values is not planned. Its first half is {@link #executedBuild}: a build executed WITH values is
     *  refused by a sentence of its own ({@link #PLAN_VALUES_NOT_BOUND}). */
    public static @com.legend.base.Nullable TypedNativeCall executedPlan(TypedNativeCall execute,
            List<TypedSpec> letPrefix) {
        TypedNativeCall build = executedBuild(execute, letPrefix);
        // and its values none, written or bound by a let
        boolean noValues = execute.args().size() < 2 || Lets.bound(execute.args().get(1), letPrefix)
                instanceof TypedCollection values && values.elements().isEmpty();
        return build != null && noValues ? build : null;
    }

    /** The {@code executionPlan(...)} build {@code execute} executes, written in place or bound by one of
     *  {@code letPrefix}'s lets, whatever its values; else null. */
    public static @com.legend.base.Nullable TypedNativeCall executedBuild(TypedNativeCall execute,
            List<TypedSpec> letPrefix) {
        return !execute.args().isEmpty() && Lets.bound(execute.args().get(0), letPrefix) instanceof TypedNativeCall build
                && PlatformTypes.EXECUTION_PLAN.equals(build.callee().qualifiedName()) ? build : null;
    }

    private static void refuseAny(TypedSpec n, List<TypedSpec> letPrefix) {
        if (of(n)) {
            throw refusalOf(n);
        }
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            // the call owns its arguments' evaluation context (assertError's catch): they are handed out where it plans
            // them (the rule of the routines' staging, which went 2026-12-04, kept)
            return;
        }
        if (n instanceof TypedNativeCall ex && PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ex.callee().qualifiedName())) {
            TypedNativeCall plan = executedPlan(ex, letPrefix);
            if (plan == null && executedBuild(ex, letPrefix) != null) {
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
        List<TypedSpec> kids = n.children();
        for (int i = 0; i < kids.size(); i++) {
            refuseAny(kids.get(i), letPrefix);
        }
    }
}
