// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.StatementEffects;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.planner.QueryDoor;

import java.util.HashMap;

/**
 * AN {@code assertError} AT A STATEMENT'S ROOT, as the test planner plans it (step 9's S9, 2026-11-30: the query
 * door's, {@code planner.QueryDoor}, until then, which no product caller read): whether the statement is one, and the
 * one assert its function's body is. The assert predicate is the query door's, the one rule ({@link QueryDoor#isAssert}).
 */
final class AssertErrorRoots {

    private AssertErrorRoots() {
    }

    /** Whether {@code statement} is an {@code assertError(f, ...)} at its root -- not a let -- whose function's body
     *  holds no assert of its own, or IS one assert (the scan names such a statement both an assertError and an
     *  assert, the call being a verdict call): the program road plans it as one verdict step, f's body its side (the
     *  walker-deletion program, 2026-11-03), or f's assert planned as any assert and its failure the error assertError
     *  matches (the asserts-as-plan-nodes program, 2026-11-04: upstream's assertError catches an assert's failure as
     *  any error). */
    static boolean assertErrorRoot(TypedSpec statement, SpecCompiler specs) {
        if (!(statement instanceof TypedNativeCall call)
                || NativeFn.ContextOwner.of(call.callee().id()).isEmpty() || call.args().isEmpty()) {
            return false;
        }
        return !StatementEffects.reaches(call.args().get(0), QueryDoor::isAssert, specs, new HashMap<>())
                || innerAssert(call, specs) != null;
    }

    /** The one assert {@code assertError}'s function body is -- a single statement, a verdict call (no assertError
     *  itself) whose arguments hold no other assert -- or null. */
    static @Nullable TypedSpec innerAssert(TypedNativeCall assertError, SpecCompiler specs) {
        if (!(assertError.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda f)
                || !f.parameters().isEmpty() || f.body().size() != 1
                || !(f.body().get(0) instanceof TypedNativeCall inner) || !QueryDoor.isAssert(inner)
                || NativeFn.ContextOwner.of(inner.callee().id()).isPresent()) {
            return null;
        }
        for (TypedSpec arg : inner.args()) {
            if (StatementEffects.reaches(arg, QueryDoor::isAssert, specs, new HashMap<>())) {
                return null;
            }
        }
        return inner;
    }
}
