// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import java.util.List;

/**
 * WHERE CODE RUNS, CHECKED DECIDED (the venue spike, 2026-12-07; the marking is {@code compiler.spec.Placing}'s; the user's direction of that day: decisions that need facts known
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

    /** THE ESCAPE CHECK, as {@code StoreResolver.assertNoStoreOnlyEscapees} is for store-only nodes: no call or slice
     *  reaches lowering still marked with where it runs (the placement pass after store resolution decides each one). Read
     *  at lowering's entry, every road's, so a road that skips the pass is refused, never lowered as the database's
     *  (at the end of store resolution too until the placement-pass build, 2026-12-07: the pass leaves no mark in what
     *  it walks, and the second walk cost the planner's allocation budget). */
    public static void assertPlaced(TypedSpec n) {
        if (n instanceof TypedNativeCall c && c.outside() || n instanceof TypedSlice s && s.outside()) {
            throw new IllegalStateException("planner bug: a call placed outside a store query reached lowering"
                    + " undecided (" + (n instanceof TypedNativeCall c ? c.callee().qualifiedName() : "a slice")
                    + "); the edition pass after store resolution decides every one");
        }
        List<TypedSpec> kids = n.children();
        for (int i = 0; i < kids.size(); i++) {
            assertPlaced(kids.get(i));
        }
    }

}
