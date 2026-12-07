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
 * function, so whatever reaches the lowering as the database's is inside a store query by construction; nothing marks
 * any call (the comparisons read a mark until P6, 2026-12-02, and the outside-store stamp went with L4 the same day).
 */
public final class OutsideAStoreQuery {

    private OutsideAStoreQuery() {
    }

    /** {@code call} as it is outside any store query. */
    public static TypedSpec call(TypedNativeCall call, ModelContext ctx) {
        // P6 (2026-12-02): legend-engine's in-place comparison, outside a store query, is legend-pure's as written
        FunctionId comparison = inPlaceAsWritten(call.callee().id());
        FunctionId pures = comparison != null ? comparison : EditionRules.puresOwn(call.callee().id());
        if (pures == null) {
            // a function whose meaning does not depend on where it runs (L4, 2026-12-02: the mark the rest of
            // legend-engine's table read went with its last row) -- but a comparison across types (below)
            return acrossTypesAsPure(call, ctx);
        }
        if (pures.equals(EditionRules.CAST)) {
            return new TypedCast(call.args().get(0), call.info().type(), call.info(), TypedCast.PURE_CAST);
        }
        var fn = ctx.findFunctionById(pures.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException("Pure's own " + pures + " is declared " + fn.size() + " times");
        }
        // what the code wrote kept: Pure's own may itself be a function an edition writes in place of the code's call
        // (a written DateTime's text, dateTimeTextAsPure: census C11, 2026-12-03)
        return acrossTypesAsPure(call.calling(fn.get(0)), ctx);
    }

    /** {@code call}, a comparison a door writes as written ({@code builtin.Comparisons}), whose two sides' types differ:
     *  answered as legend-pure answers it, by the types (legend-pure's cross-type rule's answer in a body: an equality
     *  and a membership false, an index -1, an ordering by its numbers). Outside any store query legend-engine's own Java
     *  runs a comparison, and that Java means legend-pure's but in the registered places (item 14 of the one-edition plan
     *  of record, the user's ruling of 2026-12-02; S460 the one of them a comparison is: {@code eq(1, 1D)} false; L4,
     *  2026-12-03). One case found since (the L4-L7 audit, 2026-12-03) waits on the user's ruling, item 28 of that plan:
     *  an Integer and a Float of one value each, which legend-engine's Java holds as {@code long} and {@code double} and
     *  compares with Java's {@code ==} ({@code equalTo}, legend-engine's {@code boolean.pure}:111-116; {@code
     *  math.pure}:30-31), so {@code 1 == 1.0} is true there and false here, as legend-pure answers it. Any other call as
     *  it is: lite's own comparisons refuse two types where they are typed, and legend-pure's were answered so there. */
    private static TypedSpec acrossTypesAsPure(TypedNativeCall call, ModelContext ctx) {
        FunctionId id = call.callee().id();
        if (com.legend.builtin.Comparisons.lites(id).equals(id)) {
            return call;
        }
        // the two types recorded where the call was placed, while its operands had them (the venue spike, 2026-12-07);
        // read off the operands for a call placed with none recorded
        TypedNativeCall.Across across = call.across();
        if (across != null) {
            return EditionRules.crossTypes(Edition.PURE).inBody(new com.legend.compiler.spec.typed
                    .TypedCrossTypeComparison(call.placed(), across.kind(), across.operator(), across.left(),
                            across.right(), call.pos()));
        }
        return com.legend.compiler.spec.EqualityClasses.crossing(call.callee(), call.args(), ctx)
                .map(c -> EditionRules.crossTypes(Edition.PURE).inBody(
                        new com.legend.compiler.spec.typed.TypedCrossTypeComparison(call, c.kind(), c.operator(),
                                c.left(), c.right(), call.pos())))
                .orElse(call);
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

    /** {@code n}, whose children are already as they are outside any store query, as it is there itself: a call
     *  ({@link #call}), and a list's slice as Pure's (legend-engine's {@code sliceAsTheDatabase} is a slice node's
     *  function, not a call; L4, 2026-12-02); any other node as it is. */
    public static TypedSpec node(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall c) {
            return call(c, ctx);
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedSlice s) {
            FunctionId pures = EditionRules.puresOwn(s.function());
            return pures == null ? s : s.meaning(pures);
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
