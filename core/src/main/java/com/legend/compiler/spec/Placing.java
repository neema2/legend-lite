// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * WHERE CODE RUNS, MARKED (the venue spike, 2026-12-07; the user's direction of that day: decisions that need facts
 * known only after inlining and store resolution are made in ONE place after both). The planner's places that learn
 * where code runs -- the inliner for a query's own code, the store resolver for model and mapping code -- mark each
 * call and slice they place outside any store query, and nothing else: no edition's row is read here and no call is
 * rewritten. A comparison's two types, where they differ, are recorded with the mark while its operands still have
 * them ({@link TypedNativeCall.Across}; a type fact, never an answer). The one pass after store resolution
 * ({@code compiler.spec.edition.EditionPass}) reads the mark, with the statement's database, and writes each
 * placement-dependent call as it is there.
 */
public final class Placing {

    private Placing() {
    }

    /** {@code n} itself placed outside any store query (its children as they are). */
    public static TypedSpec outside(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall c) {
            return c.placedOutside(across(c, ctx));
        }
        if (n instanceof TypedSlice s) {
            return s.placedOutside();
        }
        return n;
    }

    /** {@code c}'s two operands' types, read off them, where {@code c} compares two values of different types; null
     *  for any other call. A type fact, never an answer. */
    public static TypedNativeCall.@com.legend.base.Nullable Across across(TypedNativeCall c, ModelContext ctx) {
        return EqualityClasses.crossing(c.callee(), c.args(), ctx)
                .map(x -> new TypedNativeCall.Across(x.kind(), x.operator(), x.left(), x.right())).orElse(null);
    }

    /** {@code n} with every call and slice in it placed outside any store query. */
    public static TypedSpec allOutside(TypedSpec n, ModelContext ctx) {
        return outside(n.mapChildren(k -> allOutside(k, ctx)), ctx);
    }
}
