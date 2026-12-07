// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;

/**
 * P1 (the one-edition program's proof, 2026-12-02; docs/records/edition-homework/one-edition-holistic-design-2026-12-02.md,
 * D2): A CALL WHERE LEGEND-ENGINE'S OWN JAVA RUNS IT, outside any store query. The planner's two places that learn
 * where code runs -- the inliner for a query's own code, the store resolver for mapping code -- mark each call they place
 * outside ({@code compiler.spec.Placing}); the one placement pass after store resolution ({@link EditionPass}) decides
 * each marked call and slice here ({@link #node}): a function that means "as the database"
 * ({@link EditionRules#puresOwn}) is replaced by Pure's own function, a door's comparison by lite's own, answered by
 * lite's rule ({@link #asLitesComparison}), and the mark kept, decided. The inliner's one early question, {@link #placedAlike}, asks the same of code not placed
 * yet (the venue spike and the placement-pass build, 2026-12-07: until then the two places called here as they found
 * each call).
 */
public final class OutsideAStoreQuery {

    private OutsideAStoreQuery() {
    }

    /** {@code call} as it is outside any store query, decided. */
    private static TypedSpec call(TypedNativeCall call, ModelContext ctx) {
        FunctionId pures = EditionRules.puresOwn(call.callee().id());
        if (pures == null) {
            // a function whose meaning does not depend on where it runs (L4, 2026-12-02: the mark the rest of
            // legend-engine's table read went with its last row) -- but a door's comparison (below)
            return asLitesComparison(call, ctx);
        }
        if (pures.equals(EditionRules.CAST)) {
            return new TypedCast(call.args().get(0), call.info().type(), call.info(), TypedCast.PURE_CAST);
        }
        // what the code wrote kept: Pure's own may itself be a function an edition writes in place of the code's call
        // (a written DateTime's text, dateTimeTextAsPure: census C11, 2026-12-03)
        return asLitesComparison(call.calling(only(pures, ctx)), ctx);
    }

    /** The one declaration of {@code id}. */
    private static com.legend.compiler.element.TypedFunction only(FunctionId id, ModelContext ctx) {
        var fn = ctx.findFunctionById(id.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException("the function " + id + " is declared " + fn.size() + " times");
        }
        return fn.get(0);
    }

    /** {@code call}, decided, and where it is a comparison a door writes ({@code builtin.Comparisons}: legend-engine's
     *  in-place comparisons, and the {@code ...AsWritten} ones), answered by LITE'S OWN NEVER-EQUAL RULE and no edition
     *  (the placement-pass build's option 2, corrected; the user's "Okay" of 2026-12-07, relayed by the orchestrator:
     *  until then legend-pure's cross-type rule, read off the rows of {@code Edition.PURE}). Outside any store query
     *  legend-engine's own Java runs the comparison. Two types that can never be equal under lite's rule
     *  ({@code compiler.spec.EqualityClasses.neverEqual}: an Integer and a Float, a String and a number; and for {@code eq},
     *  a membership and an index, an Integer and a Decimal by the types the values hold, a literal the Integer it is,
     *  written or computed alike, {@code ExactTypes.ofTwoExactTypesHeld}) answer
     *  "never equal", both sides still evaluated ({@code TypedRunTimeComparison.answeredNeverEqual}); that answer comes
     *  first, so {@code 1 == 1.0} never reaches the database's own {@code =}. Two pairs, lists or maps whose types differ only
     *  inside them, and an equality neither of whose sides always holds a value, are the database's own comparison, as
     *  legend-pure's rule left them before this build (landing train 1's audit, B2, 2026-12-07). Any other: an in-place function is its
     *  {@code ...AsWritten} twin, what it means outside a store query (P6, {@link #inPlaceAsWritten}); every other keeps
     *  its function. So an Integer and a Decimal of one value compare by value under {@code ==} alone, equal, as
     *  legend-engine's own Java answers it (where legend-pure answers not equal: the register row this build
     *  proposes); {@code in}, {@code contains} and {@code indexOf} find nothing, as both upstreams answer; and an
     *  ordering across types is the database's, as legend-pure's rule left it. The two types are the ones recorded where
     *  the call was placed, while its operands had them (the venue spike, 2026-12-07), else read off the operands. Any
     *  other call as it is. */
    private static TypedSpec asLitesComparison(TypedNativeCall call, ModelContext ctx) {
        TypedNativeCall decided = call.decided();
        FunctionId id = call.callee().id();
        FunctionId lites = com.legend.builtin.Comparisons.lites(id);
        if (lites.equals(id)) {
            return decided;
        }
        TypedNativeCall.Across across = call.across() != null ? call.across()
                : com.legend.compiler.spec.Placing.across(call, ctx);
        FunctionId twin = inPlaceAsWritten(id);
        TypedNativeCall asWritten = twin == null ? decided : decided.calling(only(twin, ctx));
        // eq, a membership and an index read an Integer and a Decimal as two types (eq: S436, S460; in, contains,
        // indexOf: legend-engine's own Java and legend-pure agree, false and -1 -- asked of the engine runner and read
        // from the pinned sources, 2026-12-07), by the types the values hold, without lite's literal rule (a literal 1 is
        // the Integer it is against a computed Decimal too: landing train 1's audit, B1, 2026-12-07); == alone compares
        // them by value
        boolean byType = com.legend.builtin.Comparisons.EQ.contains(id) || across != null
                && (across.kind() == TypedCrossTypeComparison.Kind.MEMBERSHIP
                || across.kind() == TypedCrossTypeComparison.Kind.INDEX);
        boolean eqOfTwoExactTypes = byType && call.args().size() == 2
                && com.legend.compiler.spec.typed.ExactTypes.ofTwoExactTypesHeld(call.args().get(0), call.args().get(1));
        if (!eqOfTwoExactTypes && (across == null || across.kind() == TypedCrossTypeComparison.Kind.ORDERING
                || across.kind() == TypedCrossTypeComparison.Kind.ASSERT
                || com.legend.compiler.spec.EqualityClasses.neverEqual(across.left(), across.right(), ctx).isEmpty())) {
            return asWritten;
        }
        TypedCrossTypeComparison.Kind kind = across == null ? TypedCrossTypeComparison.Kind.EQUALITY : across.kind();
        // what this place answered before the placement pass, kept (landing train 1's audit, B2, 2026-12-07): two
        // pairs, lists or maps whose types differ inside them, and an equality neither of whose sides always holds a
        // value, are the database's comparison
        if (insideAContainer(call) || kind == TypedCrossTypeComparison.Kind.EQUALITY && !aSideAlwaysHoldsAValue(call)) {
            return asWritten;
        }
        return new com.legend.compiler.spec.typed.TypedRunTimeComparison(asWritten, kind,
                across == null ? "eq" : across.operator(), false, false, false, null).answeredNeverEqual();
    }

    /** Whether a side of {@code call} is a pair, a list or a map. */
    private static boolean insideAContainer(TypedNativeCall call) {
        return call.args().stream().limit(2).map(a -> a.info().type()).anyMatch(t ->
                com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t));
    }

    /** Whether a side of {@code call} always holds a value. */
    private static boolean aSideAlwaysHoldsAValue(TypedNativeCall call) {
        return call.args().stream().limit(2).anyMatch(a -> a.info().multiplicity()
                instanceof com.legend.compiler.element.type.Multiplicity.Bounded b && b.lower() >= 1);
    }

    /** P6: legend-pure's {@code ...AsWritten} function for one of legend-engine's in-place comparisons -- what the
     *  in-place function means outside any store query, where legend-engine's own Java compares as Pure does; null for
     *  any other function. Read off the comparisons' families ({@code builtin.Comparisons}). */
    private static @com.legend.base.Nullable FunctionId inPlaceAsWritten(FunctionId id) {
        FunctionId own = com.legend.builtin.Comparisons.lites(id);
        if (own.equals(id) || !com.legend.builtin.Comparisons.readByADoor(own)) {
            return null;
        }
        FunctionId asWritten = com.legend.builtin.Comparisons.asWritten(own);
        return id.equals(com.legend.builtin.Comparisons.asWrittenInPlace(own)) && !id.equals(asWritten) ? asWritten
                : null;
    }

    /** {@code n}, whose children are already as they are outside any store query, as it is there itself, decided: a
     *  call ({@link #call}), and a list's slice as Pure's (legend-engine's {@code sliceAsTheDatabase} is a slice node's
     *  function, not a call; L4, 2026-12-02); any other node, and a call or slice already decided, as it is. The one
     *  place a call or slice is decided outside a store query: the pass after store resolution asks it of each one
     *  placed there ({@link EditionPass}), and {@link #placedAlike} of code not placed yet. */
    public static TypedSpec node(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall c) {
            return c.outside() && !c.undecided() ? c : call(c, ctx);
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedSlice s) {
            if (s.outside() && !s.undecided()) {
                return s;
            }
            FunctionId pures = EditionRules.puresOwn(s.function());
            return (pures == null ? s : s.meaning(pures)).decided();
        }
        return n;
    }

    /** {@code n} with every call in it as it is outside any store query; a call or slice already placed outside one is
     *  as it is, its code included: it means the same wherever the code around it runs (an earlier let's value, read by
     *  reference; the audit of the placement-pass build, 2026-12-07, SHOULD-FIX 3). */
    private static TypedSpec all(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall c && c.outside() || n instanceof com.legend.compiler.spec.typed.TypedSlice s
                && s.outside()) {
            return n;
        }
        return node(n.mapChildren(k -> all(k, ctx)), ctx);
    }

    /** Whether {@code n} means the same inside a store query and outside one: no call in it is a function whose
     *  meaning depends on where it runs (a fact of the program's typed code, never of who is asking). */
    public static boolean placedAlike(TypedSpec n, ModelContext ctx) {
        return all(n, ctx).equals(n);
    }
}
