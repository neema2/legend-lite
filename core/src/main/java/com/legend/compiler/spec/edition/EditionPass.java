// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

/**
 * THE ONE PLACE A PLACEMENT-DEPENDENT CALL IS DECIDED (the venue spike, 2026-12-07; the user's direction of that day:
 * "one place not 20 different ifs and checks"). It runs once per statement, between store resolution and lowering
 * ({@code resolver.StoreResolver#resolve}, every road), when three facts are known: where each call runs (the planner's
 * mark, {@code compiler.spec.typed.Venue}), the statement's database, and the real types after inlining. Each call the type-checker wrote
 * as an edition's placement-dependent function -- typed once, valid in every placement -- is written here as an
 * ordinary product function of the same type:
 * <ul>
 *   <li>placed outside any store query: Pure's own function ({@link OutsideAStoreQuery#call}), a comparison across
 *       types answered as legend-pure answers it by the real types ({@code same(1, 1.0)} false);</li>
 *   <li>inside one: the database's own, Pure's, or a refusal by name, for the statement's database and the execution
 *       flags its code wrote ({@link OfTheDatabase#settledCall}).</li>
 * </ul>
 * Type-preserving: a call is swapped for one of the same type, never re-typed. After it no call is marked
 * ({@link #assertPlaced}), and lowering, the dialects, exec and the plan see no edition.
 */
public final class EditionPass {

    private EditionPass() {
    }

    /** {@code statement}, resolved, with every placement-dependent call written as it is where it runs. {@code database}:
     *  the statement's database, or null on a road that names none (a call inside a store query is then left as the
     *  type-checker wrote it, as that road lowered it before). {@code flags}: the execution flags the code wrote. */
    public static TypedSpec settle(TypedSpec statement,
            java.util.function.@Nullable Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> flags, ModelContext ctx) {
        TypedSpec kids = statement.mapChildren(k -> settle(k, database, flags, ctx));
        if (kids instanceof TypedNativeCall c) {
            if (c.outside()) {
                return OutsideAStoreQuery.call(c.placed(), ctx);
            }
            return database == null ? c : OfTheDatabase.settledCall(c, database, flags, ctx);
        }
        if (kids instanceof TypedSlice s && s.outside()) {
            FunctionId pures = EditionRules.puresOwn(s.function());
            return s.meaning(pures == null ? s.function() : pures);
        }
        return kids;
    }

    /** THE ESCAPE CHECK, as {@code StoreResolver.assertNoStoreOnlyEscapees} is for store-only nodes: no call or slice
     *  reaches lowering still marked with where it runs. */
    public static void assertPlaced(TypedSpec n) {
        if (n instanceof TypedNativeCall c && c.outside() || n instanceof TypedSlice s && s.outside()) {
            throw new IllegalStateException("planner bug: a call placed outside a store query reached lowering"
                    + " undecided (" + n.getClass().getSimpleName() + "); the edition pass decides every one");
        }
        for (TypedSpec c : n.children()) {
            assertPlaced(c);
        }
    }
}
