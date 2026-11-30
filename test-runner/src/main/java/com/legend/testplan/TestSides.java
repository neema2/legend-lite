// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.planner.BodyPlanner;
import com.legend.planner.PlanEnv;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A TEST SIDE'S BODY (step 9's S9, 2026-11-30: the body planner's {@code sideBody} and {@code inlinedSide} until then,
 * which only the test planner read): an assert's side with the let prefix spliced and the user calls inlined, as a
 * test body inlines them ({@link UserCallInliner#ofTestBody}), then staged and resolved by the product's own staging
 * ({@link BodyPlanner#stagedSide}).
 */
final class TestSides {

    private TestSides() {
    }

    /** A VALUE as the executor's body: the let prefix spliced, user calls
     * inlined (with the caller's envelope hook), natives staged, stores
     * resolved — the ONE road both the driver's evalValue and
     * planValue take (leg 3.1b: the audit's one real duplication). */
    static List<TypedSpec> sideBody(TypedSpec value,
            List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env,
            java.util.function.@Nullable BiFunction<TypedSpec,
                    Set<String>, TypedSpec> hook) {
        return BodyPlanner.stagedSide(inlinedSide(value, letPrefix, specs, env, hook), specs, env);
    }

    /** The inlined side: the let prefix spliced and user calls inlined — the
     * form a literal-only side can be FOLDED from (a helper-built golden text is
     * literal only after its call is inlined). */
    static List<TypedSpec> inlinedSide(TypedSpec value,
            List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env,
            java.util.function.@Nullable BiFunction<TypedSpec,
                    Set<String>, TypedSpec> hook) {
        List<TypedSpec> single = new ArrayList<>(letPrefix);
        single.add(value);
        var inliner = UserCallInliner.ofTestBody(specs, hook, env.edition().stampsTestBodies());
        List<TypedSpec> body = new ArrayList<>(
                inliner.inlineBody(single));
        env.queryLets().putAll(inliner.queryLets());
        return body;
    }
}
