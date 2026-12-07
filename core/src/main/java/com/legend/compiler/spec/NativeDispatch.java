// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * The JAVA_ROUTINE natives' calls, recognised (charter section 4AG): a plan's or an SQL query's text, whose value the
 * core does not compute ({@code NativeFn.JavaRoutine}). Since build 3 of the one-edition program (2026-12-04, the
 * user's ruling "Okay we can delete the second PlanGen") no door answers one: a call left in a statement is refused by
 * name ({@code planner.StepAfterInlining#refusal}, register S427). The routines' staging, which replaced each call by
 * its computed literal for the tests' harness ({@code stage} and its {@code Routine} hook), went with the answers.
 */
public final class NativeDispatch {

    private NativeDispatch() {
    }

    /** The call a routine computes — a JAVA_ROUTINE native call, or a call
     *  to the QUALIFIED PROPERTY a routine implements ({@code
     *  toSQL(…).toSQLString(…)}, {@code NativeFn.JavaRoutine.implementedDerived}):
     *  one shape for both node kinds — the callee's FQN, the arguments, the
     *  checked type. */
    public record RoutineCall(String fqn, java.util.List<TypedSpec> args,
            com.legend.compiler.element.type.ExprType info) {
        public static RoutineCall of(TypedNativeCall nc) {
            return new RoutineCall(nc.callee().qualifiedName(), nc.args(), nc.info());
        }

        /** The routine member this call dispatches to: the native's own, or
         *  the one implementing the qualified property; empty otherwise. */
        public static java.util.Optional<com.legend.builtin.NativeFn.JavaRoutine> routineOf(TypedSpec n) {
            return switch (n) {
                // no Optional chain: asked of every node the store resolver meets (NoValueOfTheCores, the placement-pass
                // build, 2026-12-07)
                case TypedNativeCall nc -> {
                    var byId = com.legend.builtin.NativeFn.JavaRoutine.of(nc.callee().id());
                    yield byId.isPresent() ? byId
                            : com.legend.builtin.NativeFn.JavaRoutine.ofDerived(nc.callee().qualifiedName());
                }
                default -> java.util.Optional.empty();
            };
        }
    }
}
