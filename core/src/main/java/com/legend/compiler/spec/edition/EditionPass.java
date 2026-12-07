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
 * ({@code compiler.spec.typed.Venue#assertPlaced}), and lowering, the dialects, exec and the plan see no edition.
 */
public final class EditionPass {

    private EditionPass() {
    }

    /** The pass's facts about a statement: its database (null on a road that names none) and the execution flags its
     *  code wrote. Facts of the program and its connection, never who is asking. */
    public record Facts(java.util.function.@Nullable Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> flags) {
        /** No database and no flags: a road the planner does not configure. */
        public static final Facts NONE = new Facts(null, java.util.Set.of());
    }

    /** {@code statements}, one resolved body (its lets and the statement), each with every placement-dependent call
     *  written as it is where it runs. {@code database}: the statement's database, or null on a road that names none (a
     *  call inside a store query is then left as the type-checker wrote it, as that road lowered it before).
     *  {@code flags}: the execution flags the code wrote; the code an execute runs is decided under that execute's own
     *  flags too, read off its context argument (bound through the body's lets) and off a frame's context, the query a
     *  let binds included where an execute runs it (B1b's audit, MUST-FIX 1, 2026-12-06). A flag nothing consumes is
     *  refused by name. */
    public static java.util.List<TypedSpec> settle(java.util.List<TypedSpec> statements, Facts facts,
            ModelContext ctx) {
        java.util.function.@Nullable Supplier<@Nullable DatabaseType> database = facts.database();
        java.util.Set<com.legend.platform.Feature> flags = facts.flags();
        java.util.function.UnaryOperator<TypedSpec> bind =
                v -> com.legend.compiler.spec.typed.Lets.bound(v, statements);
        java.util.Map<String, java.util.Set<com.legend.platform.Feature>> executedLets = new java.util.HashMap<>();
        for (TypedSpec s : statements) {
            executedLets(s, bind, executedLets);
        }
        java.util.List<TypedSpec> out = new java.util.ArrayList<>(statements.size());
        for (TypedSpec s : statements) {
            java.util.Set<com.legend.platform.Feature> its = s instanceof com.legend.compiler.spec.typed.TypedLet let
                    && executedLets.containsKey(let.name()) ? withFrame(flags, executedLets.get(let.name())) : flags;
            out.add(settle(s, database, its, ctx, bind));
        }
        return out;
    }

    private static TypedSpec settle(TypedSpec n,
            java.util.function.@Nullable Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> flags, ModelContext ctx,
            java.util.function.UnaryOperator<TypedSpec> bind) {
        java.util.Set<com.legend.platform.Feature> under = n instanceof com.legend.compiler.spec.typed.TypedFrom from
                ? withFrame(flags, from.context().features())
                : n instanceof TypedNativeCall c ? withFrame(flags, contextFlags(c, bind)) : flags;
        TypedSpec kids = n.mapChildren(k -> settle(k, database, under, ctx, bind));
        if (kids instanceof TypedNativeCall c) {
            if (c.outside()) {
                TypedSpec decided = OutsideAStoreQuery.call(c, ctx);
                return decided instanceof TypedNativeCall d ? d.placed() : decided;
            }
            return database == null ? c : OfTheDatabase.settledCall(c, database, flags, ctx);
        }
        if (kids instanceof TypedSlice s && s.outside()) {
            FunctionId pures = EditionRules.puresOwn(s.function());
            return s.meaning(pures == null ? s.function() : pures);
        }
        return kids;
    }

    /** Each let whose query an execute in {@code n} runs under flags its context writes, with those flags. */
    private static void executedLets(TypedSpec n, java.util.function.UnaryOperator<TypedSpec> bind,
            java.util.Map<String, java.util.Set<com.legend.platform.Feature>> out) {
        if (n instanceof TypedNativeCall c && !c.args().isEmpty()
                && c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            java.util.Set<com.legend.platform.Feature> own = contextFlags(c, bind);
            if (!own.isEmpty()) {
                out.merge(v.name(), own, EditionPass::union);
            }
        }
        java.util.List<TypedSpec> kids = n.children();
        for (int i = 0; i < kids.size(); i++) {
            executedLets(kids.get(i), bind, out);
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

    /** {@code flags} and an execute's own, each refused by name where nothing consumes it. */
    private static java.util.Set<com.legend.platform.Feature> withFrame(java.util.Set<com.legend.platform.Feature> flags,
            java.util.Set<com.legend.platform.Feature> frame) {
        if (frame.isEmpty() || flags.containsAll(frame)) {
            return flags;
        }
        return com.legend.platform.Feature.answered(union(flags, frame));
    }

    private static java.util.Set<com.legend.platform.Feature> union(java.util.Set<com.legend.platform.Feature> a,
            java.util.Set<com.legend.platform.Feature> b) {
        java.util.Set<com.legend.platform.Feature> both = java.util.EnumSet.noneOf(com.legend.platform.Feature.class);
        both.addAll(a);
        both.addAll(b);
        return java.util.Collections.unmodifiableSet(both);
    }
}
