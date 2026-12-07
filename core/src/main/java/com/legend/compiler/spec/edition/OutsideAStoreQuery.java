// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;
import java.util.List;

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
    static TypedSpec call(TypedNativeCall call, ModelContext ctx) {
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
        return com.legend.compiler.spec.EqualityClasses.crossing(call.callee(), call.args(), ctx)
                .map(c -> puresAcross(call, c))
                .orElse(call);
    }

    /** legend-pure's answer to {@code call}, a comparison, where its sides' types are {@code c}'s: its cross-type rule
     *  in a body (one way to it, for the types the code is typed with and the probe of {@link #acrossTypes}). */
    private static TypedSpec puresAcross(TypedNativeCall call, com.legend.compiler.spec.EqualityClasses.Crossing c) {
        return EditionRules.crossTypes(Edition.PURE).inBody(new com.legend.compiler.spec.typed.TypedCrossTypeComparison(
                call, c.kind(), c.operator(), c.left(), c.right(), call.pos()));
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

    /** {@code n}, typed, with the answer outside any store query written on each call and slice in it that means
     *  otherwise there (B1b of the one-edition program, 2026-12-06): the type-checker's last pass over what it typed, so
     *  that the planner -- which learns where code runs -- reads the typed tree and never the edition's rows. A node is
     *  rebuilt only where something under it changed. */
    /** {@code statements}, one body's typed statements, each {@link #written} under {@code flags}: the code an execute
     *  runs under that execute's own flags too, read off its context argument where the type-checker types it (bound
     *  through the body's lets), the query a let binds included where an execute runs it (B1b's audit, MUST-FIX 1,
     *  2026-12-06: until then the flags of an execute's context were read by the planner off the frame it built, which
     *  no route reached for these shapes). A flag nothing consumes is refused by name there. */
    public static List<TypedSpec> written(List<TypedSpec> statements, ModelContext ctx,
            java.util.Set<com.legend.platform.Feature> flags) {
        java.util.function.UnaryOperator<TypedSpec> bind =
                v -> com.legend.compiler.spec.typed.Lets.bound(v, statements);
        java.util.Map<String, java.util.Set<com.legend.platform.Feature>> executedLets = new java.util.HashMap<>();
        for (TypedSpec s : statements) {
            executedLets(s, bind, executedLets);
        }
        List<TypedSpec> out = new java.util.ArrayList<>(statements.size());
        for (TypedSpec s : statements) {
            java.util.Set<com.legend.platform.Feature> its = s instanceof com.legend.compiler.spec.typed.TypedLet let
                    && executedLets.containsKey(let.name()) ? OfTheDatabase.withFrame(flags, executedLets.get(let.name()))
                    : flags;
            out.add(written(s, ctx, its, bind));
        }
        return out;
    }

    /** Each let whose query an execute in {@code n} runs under flags its context writes, with those flags. */
    private static void executedLets(TypedSpec n, java.util.function.UnaryOperator<TypedSpec> bind,
            java.util.Map<String, java.util.Set<com.legend.platform.Feature>> out) {
        if (n instanceof TypedNativeCall c && !c.args().isEmpty()
                && c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            java.util.Set<com.legend.platform.Feature> own = contextFlags(c, bind);
            if (!own.isEmpty()) {
                out.merge(v.name(), own, (a, b) -> {
                    java.util.Set<com.legend.platform.Feature> both =
                            java.util.EnumSet.noneOf(com.legend.platform.Feature.class);
                    both.addAll(a);
                    both.addAll(b);
                    return java.util.Collections.unmodifiableSet(both);
                });
            }
        }
        for (TypedSpec k : n.children()) {
            executedLets(k, bind, out);
        }
    }

    /** The flags {@code c}'s context argument writes, where {@code c} is an execute on legend-engine's overload that
     *  takes one; none for any other call. */
    private static java.util.Set<com.legend.platform.Feature> contextFlags(TypedNativeCall c,
            java.util.function.UnaryOperator<TypedSpec> bind) {
        TypedSpec context = com.legend.compiler.spec.ExecuteChainAssembly.executionContextArg(c);
        return context == null ? java.util.Set.of()
                : com.legend.compiler.spec.typed.ExecutionContext.contextFeatures(context, bind);
    }

    private static TypedSpec written(TypedSpec n, ModelContext ctx, java.util.Set<com.legend.platform.Feature> flags,
            java.util.function.UnaryOperator<TypedSpec> bind) {
        // the code inside an execute is written under that execute's own flags too: its context's, where the
        // type-checker types it, and a frame's where one is typed
        java.util.Set<com.legend.platform.Feature> under = n instanceof com.legend.compiler.spec.typed.TypedFrom from
                ? OfTheDatabase.withFrame(flags, from.context().features())
                : n instanceof TypedNativeCall c ? OfTheDatabase.withFrame(flags, contextFlags(c, bind)) : flags;
        List<TypedSpec> kids = n.children();
        List<TypedSpec> answered = null;
        for (int i = 0; i < kids.size(); i++) {
            TypedSpec k = kids.get(i);
            TypedSpec a = written(k, ctx, under, bind);
            if (a != k) {
                if (answered == null) {
                    answered = new java.util.ArrayList<>(kids);
                }
                answered.set(i, a);
            }
        }
        TypedSpec self = answered == null ? n : n.withChildren(answered);
        if (self instanceof TypedNativeCall c) {
            // its answer outside a store query, of the call as its edition chose it; then, inside one, as its flags make
            // it and by database (OfTheDatabase.answered)
            TypedNativeCall.Outside outside = c.outsideAnswer() == null ? answerOf(c, ctx) : null;
            TypedNativeCall o = outside == null ? c.answeredAlikeOutside() : c.withOutside(outside);
            TypedNativeCall d = c.byDatabase() == null ? OfTheDatabase.answered(o, flags, ctx) : o;
            return d.equals(c) && d.outsideAnswer() == c.outsideAnswer() && d.byDatabase() == c.byDatabase() ? c : d;
        }
        if (self instanceof com.legend.compiler.spec.typed.TypedSlice s && s.outside() == null) {
            FunctionId pures = EditionRules.puresOwn(s.function());
            return pures == null || pures.equals(s.function()) ? s
                    : new com.legend.compiler.spec.typed.TypedSlice(s.source(), s.start(), s.stop(), s.info(),
                            s.function(), pures);
        }
        return self;
    }

    /** For {@code asPures}, legend-pure's comparison as written whose two sides' types do not cross where the code is
     *  typed: legend-pure's answer where they cross at the call (false, or -1), which the types alone give
     *  (legend-pure's cross-type rule, {@link #acrossTypesAsPure}), written on the call so that the place where the code
     *  is placed outside a store query finishes it by the call's types, never asking the edition (B1b's audit,
     *  MUST-FIX 2, 2026-12-06: a body typed against {@code Any} sees no crossing, which its call can make). Null for any
     *  other call, and for a comparison legend-pure answers by the database there (an ordering). */
    private static TypedNativeCall.Outside.@com.legend.base.Nullable AcrossTypes acrossTypes(TypedNativeCall asPures) {
        FunctionId id = asPures.callee().id();
        if (com.legend.builtin.Comparisons.lites(id).equals(id)) {
            return null;
        }
        return com.legend.compiler.spec.EqualityClasses.comparisonOf(asPures.callee(), asPures.args())
                .map(c -> puresAcross(asPures, c))
                .map(OutsideAStoreQuery::acrossTypesOf)
                .orElse(null);
    }

    private static TypedNativeCall.Outside.@com.legend.base.Nullable AcrossTypes acrossTypesOf(TypedSpec answer) {
        if (answer instanceof com.legend.compiler.spec.typed.TypedCBoolean b && !b.value()) {
            return TypedNativeCall.Outside.AcrossTypes.FALSE;
        }
        if (answer instanceof com.legend.compiler.spec.typed.TypedCInteger i && i.value().longValue() == -1L) {
            return TypedNativeCall.Outside.AcrossTypes.MINUS_ONE;
        }
        return null;
    }

    /** {@code swapped}, a call of the edition's function the type-checker has just chosen, as it is outside any store
     *  query, written as data on the call ({@code TypedNativeCall.Outside}; B1b of the one-edition program, 2026-12-06):
     *  read here once, where the code is typed, so that the planner, which learns where the code runs, reads the call
     *  and never the rows. Null where the call is the same outside. */
    static TypedNativeCall.@com.legend.base.Nullable Outside answerOf(TypedNativeCall swapped, ModelContext ctx) {
        TypedSpec r = call(swapped, ctx);
        if (r == swapped) {
            // the same outside, but for a comparison of the edition's whose types may cross at the call
            TypedNativeCall.Outside.AcrossTypes across = acrossTypes(swapped);
            return across == null ? null
                    : new TypedNativeCall.Outside(TypedNativeCall.Outside.Kind.SAME, null, across);
        }
        if (r instanceof TypedNativeCall rc && rc.args().equals(swapped.args())) {
            return rc.callee().equals(swapped.callee()) ? null
                    : new TypedNativeCall.Outside(TypedNativeCall.Outside.Kind.FUNCTION, rc.callee(),
                            acrossTypes(rc));
        }
        if (r instanceof TypedCast) {
            return new TypedNativeCall.Outside(TypedNativeCall.Outside.Kind.CAST, null);
        }
        if (r instanceof com.legend.compiler.spec.typed.TypedCBoolean b && !b.value()) {
            return new TypedNativeCall.Outside(TypedNativeCall.Outside.Kind.FALSE, null);
        }
        if (r instanceof com.legend.compiler.spec.typed.TypedCInteger i && i.value().longValue() == -1L) {
            return new TypedNativeCall.Outside(TypedNativeCall.Outside.Kind.MINUS_ONE, null);
        }
        throw new IllegalStateException("an outside answer of a kind the typed call cannot carry: "
                + r.getClass().getSimpleName() + " for " + swapped.callee().qualifiedName());
    }
}
