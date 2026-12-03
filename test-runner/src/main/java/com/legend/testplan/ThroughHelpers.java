// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.FreeVars;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * READING A STATEMENT THROUGH A TEST'S HELPERS: the one reading every rewrite of a test body before the core plans it
 * uses -- the print door's (step 8's part B, B8, 2026-11-30: {@code compat.UpstreamPrints}), the plan-text stage's and
 * the setup-text stage's (the one-edition map's spikes 1 and 2, 2026-12-03, the user that day: "does it make sense to
 * reuse that for spike 1 and 2?"). A statement that calls a function of the test's own is read in its inlined form, by
 * the product's own inliner ({@code compiler.spec.UserCallInliner}, phase G&frac12;, which every path runs), never by a
 * helper's name. Two forms:
 * <ul>
 *   <li>{@link #asPlanned}: inlined after the lets it reads, as the planner inlines each statement, so a helper that
 *       dispatches on its argument takes the one arm that argument selects. The form to ASK a question of (the lets are
 *       dissolved into it): cheap, about 30 ms a statement where reading it on its own took 1.3 s for the corpus's
 *       dispatching {@code assertConversion} (B8, 2026-12-01);</li>
 *   <li>{@link #alone}: inlined on its own, its arguments free: the form a rewrite hands the planner in the statement's
 *       place, which the planner inlines again (a form with no user call is its own inlined form).</li>
 * </ul>
 * Where the inliner refuses a form (a body the type-checker refuses in an arm the planner never reaches, a recursion),
 * the statement is left as written: the one rule for a helper the inliner refuses.
 */
public final class ThroughHelpers {

    private ThroughHelpers() {
    }

    /** {@code statement}, the body's statement at {@code at} after the statements {@code before}, inlined after the lets
     *  it reads, as the planner reads it; null where the inliner refuses it. A let's value is read as the let. */
    public static @Nullable TypedSpec asPlanned(TypedSpec statement, List<TypedSpec> before, int at,
            SpecCompiler specs) {
        List<TypedSpec> program = new ArrayList<>(letsRead(statement, before));
        program.add(statement instanceof TypedLet let ? let.value() : statement);
        TypedSpec inlined;
        try {
            inlined = new UserCallInliner(specs).inlineBody(program, at).get(0);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            return null;
        }
        return statement instanceof TypedLet let ? new TypedLet(let.name(), inlined, let.info()) : inlined;
    }

    /** {@code statement}, the body's statement at {@code at}, inlined on its own, its arguments free (its own
     *  evaluations under its place's mark, so two calls that build an object build two: UserCallInliner.inlineBody's
     *  statement); null where the inliner refuses it. A let's value is read as the let. */
    public static @Nullable TypedSpec alone(TypedSpec statement, int at, SpecCompiler specs) {
        TypedSpec value = statement instanceof TypedLet let ? let.value() : statement;
        TypedSpec inlined;
        try {
            inlined = new UserCallInliner(specs).inlineBody(List.of(value), at).get(0);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            return null;
        }
        return statement instanceof TypedLet let ? new TypedLet(let.name(), inlined, let.info()) : inlined;
    }

    /** The lets among {@code before} that {@code statement} reads, directly or through another of them, in their
     *  order: for each name, the last let before the statement that binds it. */
    public static List<TypedSpec> letsRead(TypedSpec statement, List<TypedSpec> before) {
        Set<String> wanted = new HashSet<>(FreeVars.of(statement instanceof TypedLet let ? let.value() : statement));
        List<TypedSpec> read = new ArrayList<>();
        for (int j = before.size() - 1; j >= 0 && !wanted.isEmpty(); j--) {
            if (before.get(j) instanceof TypedLet let && wanted.remove(let.name())) {
                read.add(let);
                wanted.addAll(FreeVars.of(let.value()));
            }
        }
        Collections.reverse(read);
        return read;
    }
}
