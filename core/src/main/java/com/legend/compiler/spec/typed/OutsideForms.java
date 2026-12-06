// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

/**
 * CODE AS IT IS OUTSIDE ANY STORE QUERY, read off the typed tree (B1b of the one-edition program, 2026-12-06). The
 * planner's two places that learn where code runs -- the inliner for a query's own code, the store resolver for mapping
 * code -- hand each piece of code they find outside a store query here: each call an edition chose becomes the answer
 * its type-checker wrote for it outside one ({@link TypedNativeCall#outsideAStoreQuery}), and a slice its Pure slice
 * ({@link TypedSlice#outsideAStoreQuery}). Nothing here reads an edition or its rows: what each place means is the
 * type-checker's, where the code runs is the planner's. Until B1b this was {@code compiler.spec.edition.OutsideAStoreQuery},
 * which asked the edition's rows after the type-checker.
 */
public final class OutsideForms {

    private OutsideForms() {
    }

    /** {@code n}, whose children are already as they are outside any store query, as it is there itself. */
    public static TypedSpec node(TypedSpec n) {
        if (n instanceof TypedNativeCall c) {
            return c.outsideAStoreQuery();
        }
        if (n instanceof TypedSlice s) {
            return s.outsideAStoreQuery();
        }
        return n;
    }

    /** {@code n} with every call in it as it is outside any store query. */
    public static TypedSpec all(TypedSpec n) {
        return node(n.mapChildren(OutsideForms::all));
    }

    /** Whether {@code n} means the same inside a store query and outside one: no call in it is a function whose
     *  meaning depends on where it runs (a fact of the program's typed code, never of who is asking). */
    public static boolean placedAlike(TypedSpec n) {
        return all(n).equals(n);
    }
}
