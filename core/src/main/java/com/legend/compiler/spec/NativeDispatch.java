// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * Catalog-driven staging of Java-implemented natives (charter §4AG):
 * a call whose catalog entry says {@link PlatformTypes.NativeImpl
 * #JAVA_ROUTINE} is answered WHERE IT STANDS — exact-FQN lookup,
 * position-blind, no statement silhouettes — by the step after inlining
 * a program installed ({@code planner.AfterInlining}: the tests' harness's
 * answers it as a typed literal in its place, the product's refuses it by
 * name), through the one staging walk ({@link #stage}). {@code HANDLE}-kind
 * calls stay symbolic; their consumers force them. A routine that cannot
 * serve a shape throws its declared wall and NOTHING here catches it — the
 * failure is charged, loudly, to whichever channel demanded the value.
 */
public final class NativeDispatch {

    private NativeDispatch() {
    }

    /** The call a routine computes — a JAVA_ROUTINE native call: the callee's FQN, the arguments, the checked type (a
     *  call to the QUALIFIED PROPERTY a routine implements, {@code NativeFn.JavaRoutine.implementedDerived}, had this
     *  shape too through {@code of(TypedUserCall)}, deleted 2026-12-04, the one-seam program's build B: no caller left). */
    public record RoutineCall(String fqn, java.util.List<TypedSpec> args,
            com.legend.compiler.element.type.ExprType info) {
        public static RoutineCall of(TypedNativeCall nc) {
            return new RoutineCall(nc.callee().qualifiedName(), nc.args(), nc.info());
        }

        /** The routine member this call dispatches to: the native's own, or
         *  the one implementing the qualified property; empty otherwise. */
        public static java.util.Optional<com.legend.builtin.NativeFn.JavaRoutine> routineOf(TypedSpec n) {
            return switch (n) {
                case TypedNativeCall nc -> com.legend.builtin.NativeFn.JavaRoutine.of(nc.callee().id())
                        .or(() -> com.legend.builtin.NativeFn.JavaRoutine.ofDerived(nc.callee().qualifiedName()));
                default -> java.util.Optional.empty();
            };
        }
    }

    /** THE STAGING WALK, the one (the one-seam program's build B, 2026-12-04: the step after inlining's walks, the
     *  edge's answers of a plan text, a DDL text and a plan handle and the planner's refusal of what is left, all go
     *  through it; until then this walk took a table of routines, which the edge's step alone handed it): {@code answer}
     *  applied to every node of {@code stmt}, bottom-up -- each node after its children, its value re-entering the
     *  statement in its place.
     *
     *  <p>LAMBDA BODIES: staging descends into them, which is CONSTANT HOISTING and semantics-preserving here --
     *  measured 2026-08-31 (LL_STAGE_TRACE census): exactly 3 in-lambda firings estate-wide, all evaluable because
     *  inlining substitutes the loop parameter over a literal collection BEFORE staging; a call reading an UNsubstituted
     *  parameter fails LOUDLY in its routine (non-literal arguments rejected) -- never silently wrong. A call that OWNS
     *  its arguments' evaluation context (assertError's catch, {@code NativeFn.ContextOwner}) is left whole, its
     *  arguments never entered and {@code answer} not applied to it: a wall staged inside it would escape the catch;
     *  they are staged where it plans them, inside that context. A plan handle answered with its rows ({@link
     *  com.legend.compiler.spec.typed.TypedPlanHandleRows}) is an answer: {@code answer} is applied to it, its handle
     *  never entered (the one-seam program's build B, 2026-12-04). */
    public static TypedSpec stage(TypedSpec stmt, java.util.function.UnaryOperator<TypedSpec> answer) {
        if (stmt instanceof TypedNativeCall co
                && com.legend.builtin.NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return stmt;
        }
        if (stmt instanceof com.legend.compiler.spec.typed.TypedPlanHandleRows) {
            return answer.apply(stmt);
        }
        return answer.apply(stmt.mapChildren(c -> stage(c, answer)));
    }
}
