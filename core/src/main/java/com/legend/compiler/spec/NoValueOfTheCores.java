// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * A CALL OF A FUNCTION WHOSE VALUE THE CORE DOES NOT COMPUTE (register S427): legend-engine's plan and SQL texts, its DDL
 * text generators and its plan handle. The one predicate, read in two places that decide nothing about its meaning
 * (the placement-pass build, 2026-12-07, the orchestrator's ruling (a)): the store resolver passes such a call through
 * as it is, never descending into its arguments, and the one refusal after the placement pass refuses it by name
 * ({@code planner.StepAfterInlining}; the resolver's own refusal of a plan handle is deleted). Until that build the
 * refusal ran before store resolution and this was its own predicate.
 */
public final class NoValueOfTheCores {

    private NoValueOfTheCores() {
    }

    /** Whether {@code call} is one of the functions whose value the core does not compute: a plan text, a DDL text, a
     *  plan handle, or the plan of a test-data generation ({@code planTestDataGeneration}, typed as the generator's node
     *  of the "plan" kind: its plan's text and fetches went with legend-engine's plan text for tests). */
    public static boolean of(TypedSpec call) {
        // a routine ({@code NativeDispatch.RoutineCall.routineOf}'s two lookups, asked here without its Optional chain:
        // this is asked of every node the store resolver meets)
        return call instanceof TypedNativeCall nc && (NativeFn.JavaRoutine.of(nc.callee().id()).isPresent()
                        || NativeFn.JavaRoutine.ofDerived(nc.callee().qualifiedName()).isPresent()
                        || NativeFn.DdlStatement.of(nc.callee().id()).isPresent())
                || planHandle(call);
    }

    /** Whether {@code call} builds a plan: {@code executionPlan}, or the generator's plan. */
    public static boolean planHandle(TypedSpec call) {
        return call instanceof TypedNativeCall nc && PlatformTypes.EXECUTION_PLAN.equals(nc.callee().qualifiedName())
                || call instanceof com.legend.compiler.spec.typed.TypedTestDataGen g && "plan".equals(g.flavor());
    }
}
