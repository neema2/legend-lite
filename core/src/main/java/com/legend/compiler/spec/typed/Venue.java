// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import java.util.List;

/**
 * WHERE CODE RUNS: EVERY MARK DECIDED BEFORE LOWERING (the venue spike, 2026-12-07; the user's direction of that day:
 * decisions that need facts known only after inlining and store resolution are made in ONE place after both). The
 * planner's places that learn where code runs -- the inliner for a query's own code, the store resolver for model and
 * mapping code -- mark each call and slice they place outside any store query ({@code compiler.spec.Placing}), and
 * nothing else. The one pass after store resolution ({@code compiler.spec.edition.EditionPass}) reads the mark, with
 * the statement's database and the real types, writes each placement-dependent call as it is there and marks it
 * decided; this check refuses a mark it did not decide.
 */
public final class Venue {

    private Venue() {
    }

    /** THE ESCAPE CHECK, as {@code StoreResolver.assertNoStoreOnlyEscapees} is for store-only nodes: no call or slice
     *  reaches lowering placed outside a store query and not yet decided (the placement pass after store resolution
     *  decides each one, and keeps the mark: the audit of the placement-pass build, 2026-12-07). Read
     *  at lowering's entry, every road's, so a road that skips the pass is refused, never lowered as the database's
     *  (at the end of store resolution too until the placement-pass build, 2026-12-07: the pass leaves no mark in what
     *  it walks, and the second walk cost the planner's allocation budget). */
    public static void assertPlaced(TypedSpec n) {
        if (n instanceof TypedNativeCall c && c.undecided() || n instanceof TypedSlice s && s.undecided()) {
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
