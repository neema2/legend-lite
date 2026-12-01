// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.Calls;
import com.legend.compiler.spec.typed.TypedSpec;
import java.util.List;

/**
 * A RELATION COUNTED AS ONE VALUE (register S137, the user's ruling of 2026-11-05): upstream's {@code assertSize},
 * {@code assertNotSize}, {@code assertEmpty} and {@code assertNotEmpty} take a collection ({@code Any[*]}), so over a
 * relation they count the relation itself -- {@code assertEmpty($rel)} always fails and {@code assertNotEmpty($rel)}
 * always passes, whatever rows it holds. Lite's planner refuses the four over a relation ({@code assertNotSize} since
 * 2026-11-26: it was added after the ruling and missed the rule, so the host judge refused it as a table while the
 * database judge counted its rows, and the two disagreed), naming the assert that says what the test means
 * ({@link #refuse}). Upstream's count is the compatibility edge's test-body door's ({@code
 * com.legend.compat.UpstreamTestBodies}, B3 step 2, 2026-11-24: a body rewritten before planning; until then the plan
 * style's two-form {@code RelationCounting}, census C1 of 2026-11-17, asked during planning).
 */
// the compiler's (com.legend.compiler.spec) until step 9's S9, 2026-11-30: the test planner's alone
public final class RelationCountAsserts {

    private RelationCountAsserts() {
    }

    /** Refuses an {@code assertSize}, {@code assertNotSize}, {@code assertEmpty} or {@code assertNotEmpty} over a
     *  relation anywhere in {@code body} (a lambda's too). */
    public static void refuse(List<? extends TypedSpec> body) {
        for (TypedSpec statement : body) {
            walk(statement);
        }
    }

    private static void walk(TypedSpec n) {
        NativeFn.Verdict fn = NativeFn.Verdict.of(Calls.calleeIdOf(n)).orElse(null);
        if (fn == NativeFn.Verdict.ASSERT_SIZE || fn == NativeFn.Verdict.ASSERT_NOT_SIZE
                || fn == NativeFn.Verdict.ASSERT_EMPTY || fn == NativeFn.Verdict.ASSERT_NOT_EMPTY) {
            List<TypedSpec> args = Calls.argsOf(n);
            if (!args.isEmpty() && Type.isRelation(args.get(0).info().type())) {
                String instead = fn == NativeFn.Verdict.ASSERT_SIZE ? "assertEquals(<size>, $relation->size())"
                        : fn == NativeFn.Verdict.ASSERT_NOT_SIZE ? "assertNotEquals(<size>, $relation->size())"
                        : fn == NativeFn.Verdict.ASSERT_EMPTY ? "assertEquals(0, $relation->size())"
                        : "assertNotEquals(0, $relation->size())";
                throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.TYPE,
                        fn.bareName() + " over a relation counts the relation as ONE value, whatever rows it holds"
                                + " (upstream's collection is Any[*]); lite refuses it outside backwards-compatibility"
                                + " mode: say " + instead);
            }
        }
        for (TypedSpec child : n.children()) {
            walk(child);
        }
    }
}
