// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;

/**
 * P1 (the one-edition program's proof, 2026-12-02; docs/records/edition-homework/one-edition-holistic-design-2026-12-02.md,
 * D2): A CALL WHERE LEGEND-ENGINE'S OWN JAVA RUNS IT, outside any store query. The planner's two places that learn
 * where code runs -- the inliner for a query's own code, the store resolver for mapping code -- hand each call they find
 * outside here. A function that means "as the database" ({@link EditionRules#puresOwn}) is replaced by Pure's own
 * function, so whatever reaches the lowering as the database's is inside a store query by construction and nothing
 * marks it; any other call is marked as before (the comparisons read the mark until P6).
 */
public final class OutsideAStoreQuery {

    private OutsideAStoreQuery() {
    }

    /** {@code call} as it is outside any store query. */
    public static TypedSpec call(TypedNativeCall call, ModelContext ctx, boolean marks) {
        // P6 (2026-12-02): legend-engine's in-place comparison, outside a store query, is legend-pure's as written
        FunctionId comparison = inPlaceAsWritten(call.callee().id());
        FunctionId pures = comparison != null ? comparison : EditionRules.puresOwn(call.callee().id());
        if (pures == null) {
            // the rest of legend-engine's table (round, indexOf, dateDiff, ...) still reads the mark until it moves
            return marks ? call.stampedOutsideStore(true) : call;
        }
        if (pures.equals(EditionRules.CAST)) {
            return new TypedCast(call.args().get(0), call.info().type(), call.info(), false);
        }
        var fn = ctx.findFunctionById(pures.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException("Pure's own " + pures + " is declared " + fn.size() + " times");
        }
        return new TypedNativeCall(fn.get(0), call.args(), call.info(), call.pos(), false);
    }

    /** P6: legend-pure's {@code ...AsWritten} function for one of legend-engine's in-place comparisons -- the one it is
     *  outside any store query, where legend-engine's own Java compares as Pure does; null for any other function.
     *  Read off the comparisons' families ({@code builtin.Comparisons}), so the comparison code does not grow. */
    private static @com.legend.base.Nullable FunctionId inPlaceAsWritten(FunctionId id) {
        FunctionId own = com.legend.builtin.Comparisons.lites(id);
        if (own.equals(id) || !com.legend.builtin.Comparisons.readByADoor(own)) {
            return null;
        }
        FunctionId asWritten = com.legend.builtin.Comparisons.asWritten(own);
        return id.equals(com.legend.builtin.Comparisons.asWrittenInPlace(own)) && !id.equals(asWritten) ? asWritten
                : null;
    }

    /** {@code n} with every call in it as it is outside any store query. */
    public static TypedSpec all(TypedSpec n, ModelContext ctx, boolean marks) {
        TypedSpec kids = n.mapChildren(k -> all(k, ctx, marks));
        return kids instanceof TypedNativeCall c ? call(c, ctx, marks) : kids;
    }
}
