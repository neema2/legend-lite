// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * CODE AS IT IS OUTSIDE ANY STORE QUERY, read off the typed tree (B1b of the one-edition program, 2026-12-06). The
 * planner's two places that learn where code runs -- the inliner for a query's own code, the store resolver for mapping
 * code -- hand each piece of code they find outside a store query here: each call an edition chose becomes the answer
 * its type-checker wrote for it outside one ({@link TypedNativeCall#outsideAStoreQuery}), and a slice its Pure slice
 * ({@link TypedSlice#outsideAStoreQuery}). A comparison whose arguments' types its body could not see is finished here,
 * where they are the call's: legend-pure's answer where they cross ({@link TypedNativeCall#acrossTypesAnswer}, read by
 * the types alone, {@link EqualityClasses#crossing}; B1b's audit, MUST-FIX 2, 2026-12-06). Nothing here reads an
 * edition or its rows: what each place means is the type-checker's, where the code runs is the planner's. Until B1b this
 * was {@code compiler.spec.edition.OutsideAStoreQuery}, which asked the edition's rows after the type-checker.
 */
public final class OutsideForms {

    private OutsideForms() {
    }

    /** {@code n}, whose children are already as they are outside any store query, as it is there itself. */
    public static TypedSpec node(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall c) {
            TypedSpec across = c.acrossTypesAnswer();
            if (across != null && EqualityClasses.crossing(c.callee(), c.args(), ctx).isPresent()) {
                return across;
            }
            return c.outsideAStoreQuery();
        }
        if (n instanceof TypedSlice s) {
            return s.outsideAStoreQuery();
        }
        return n;
    }

    /** {@code n} with every call in it as it is outside any store query. */
    public static TypedSpec all(TypedSpec n, ModelContext ctx) {
        return node(n.mapChildren(k -> all(k, ctx)), ctx);
    }

    /** Whether {@code n} means the same inside a store query and outside one: no call in it is a function whose
     *  meaning depends on where it runs (a fact of the program's typed code, never of who is asking). */
    public static boolean placedAlike(TypedSpec n, ModelContext ctx) {
        return all(n, ctx).equals(n);
    }
}
