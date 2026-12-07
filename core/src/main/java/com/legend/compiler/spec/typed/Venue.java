// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

/**
 * WHERE CODE RUNS, MARKED (the venue spike, 2026-12-07; the user's direction of that day: decisions that need facts known
 * only after inlining and store resolution are made in ONE place after both). The planner's places that learn where code
 * runs -- the inliner for a query's own code, the store resolver for model and mapping code -- mark each call and slice
 * they place outside any store query, and nothing else: a fact of the typed tree's own (this package), no edition's row
 * read here and no call is rewritten. The one
 * pass after store resolution ({@code compiler.spec.edition.EditionPass}) reads the mark, with the statement's database and the real types,
 * and writes each placement-dependent call as it is there.
 */
public final class Venue {

    private Venue() {
    }

    /** {@code n} itself placed outside any store query (its children as they are). */
    public static TypedSpec node(TypedSpec n) {
        if (n instanceof TypedNativeCall c) {
            return c.placedOutside();
        }
        if (n instanceof TypedSlice s) {
            return s.placedOutside();
        }
        return n;
    }

    /** {@code n} with every call and slice in it placed outside any store query. */
    public static TypedSpec all(TypedSpec n) {
        return node(n.mapChildren(Venue::all));
    }
}
