// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSlice;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * THE ONE PLACE A PLACEMENT-DEPENDENT CALL IS DECIDED (the venue spike, 2026-12-07; the user's direction of that day:
 * "one place not 20 different ifs and checks"). It runs once per statement, between store resolution and lowering
 * ({@code resolver.StoreResolver#resolve}, every road), when three facts are known: where each call runs (the planner's
 * mark, {@code compiler.spec.typed.Venue}), the statement's database, and the real types after inlining. Each call the type-checker wrote
 * as an edition's placement-dependent function -- typed once, valid in every placement -- is written here as an
 * ordinary product function of the same type:
 * <ul>
 *   <li>placed outside any store query: Pure's own function ({@link OutsideAStoreQuery#node}), a comparison across
 *       types answered as legend-pure answers it by the real types ({@code same(1, 1.0)} false);</li>
 *   <li>inside one: the database's own, Pure's, or a refusal by name, for the statement's database and the execution
 *       flags its code wrote ({@link OfTheDatabase#settledCall}).</li>
 * </ul>
 * Type-preserving: a call is swapped for one of the same type, never re-typed. After it no call is left undecided
 * ({@code compiler.spec.typed.Venue#assertPlaced}; a decided call keeps its mark, so no later pass decides it again),
 * and lowering, the dialects, exec and the plan see no edition.
 */
public final class EditionPass {

    private EditionPass() {
    }

    /** The pass's facts about a statement: its database (null on a road that names none), the execution flags its
     *  code wrote, and the lets the planner keeps for a later read (a graph tree's qualifier argument, which the lowering
     *  seeds), which the store resolver decides in the pass with the statements and writes back into this map (the
     *  audit of the placement-pass build, 2026-12-07, SHOULD-FIX 2: they skipped the pass). Facts of the program and its
     *  connection, never who is asking. */
    public record Facts(java.util.function.@Nullable Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> flags, java.util.Map<String, TypedSpec> keptLets) {
        /** No database, no flags, no kept lets: a road the planner does not configure. */
        public static final Facts NONE = new Facts(null, java.util.Set.of(), java.util.Map.of());
    }

    /** {@code statements}, one resolved body (its lets and the statement), each with every placement-dependent call
     *  written as it is where it runs. {@code database}: the statement's database, or null on a road that names none (a
     *  call inside a store query is then left as the type-checker wrote it, as that road lowered it before).
     *  {@code flags}: the execution flags the code wrote; the code an execute runs is decided under that execute's own
     *  flags too, read off its frame's context, where the execute's context argument was folded when its chain was
     *  assembled (B1b's audit, MUST-FIX 1, 2026-12-06; read once since the audit of the placement-pass build,
     *  2026-12-07: the pass read the argument again). A flag nothing consumes is refused by name. */
    public static java.util.List<TypedSpec> settle(java.util.List<TypedSpec> statements, Facts facts,
            ModelContext ctx) {
        java.util.List<TypedSpec> out = new java.util.ArrayList<>(statements.size());
        for (TypedSpec s : statements) {
            out.add(settle(s, facts.database(), facts.flags(), ctx));
        }
        return out;
    }

    private static TypedSpec settle(TypedSpec n,
            java.util.function.@Nullable Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> flags, ModelContext ctx) {
        if (com.legend.compiler.spec.NoValueOfTheCores.of(n)) {
            // passed through store resolution as it is, and refused by name after this pass
            return n;
        }
        // the flags an execute's own context writes are folded into its frame where its chain is assembled
        // (ExecuteChainAssembly, ExecutionContext.withExecutionContext): read there, once
        java.util.Set<com.legend.platform.Feature> under = n instanceof com.legend.compiler.spec.typed.TypedFrom from
                ? withFrame(flags, from.context().features()) : flags;
        TypedSpec kids = n.mapChildren(k -> settle(k, database, under, ctx));
        if (kids instanceof TypedNativeCall c && !c.outside()) {
            return database == null ? c : OfTheDatabase.settledCall(c, database, flags, ctx);
        }
        // placed outside any store query: Pure's meaning, decided where every such call and slice is
        return kids instanceof TypedNativeCall || kids instanceof TypedSlice s && s.outside()
                ? OutsideAStoreQuery.node(kids, ctx) : kids;
    }

    /** {@code flags} and a frame's own, each refused by name where nothing consumes it. */
    private static java.util.Set<com.legend.platform.Feature> withFrame(java.util.Set<com.legend.platform.Feature> flags,
            java.util.Set<com.legend.platform.Feature> frame) {
        if (frame.isEmpty() || flags.containsAll(frame)) {
            return flags;
        }
        java.util.Set<com.legend.platform.Feature> both = java.util.EnumSet.noneOf(com.legend.platform.Feature.class);
        both.addAll(flags);
        both.addAll(frame);
        return com.legend.platform.Feature.answered(java.util.Collections.unmodifiableSet(both));
    }
}
