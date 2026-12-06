// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

import java.util.Map;

/**
 * P2 (the one-edition program's proof, 2026-12-02; docs/records/edition-homework/one-edition-holistic-design-2026-12-02.md):
 * WHICH DATABASE, SETTLED. A function that means "as the database" and still stands once the code it is in has been
 * placed is inside a store query; where its answer also depends on the database, the planner settles it here, for the
 * statement's database, into a plain function: the database's own ({@code substringOfTheDatabase},
 * {@code trimOfTheDatabase}) on the databases recorded, Pure's own elsewhere, or a refusal by name where the answer was
 * never checked. The data is per function, never per door: the databases where a lane has read legend-engine's SQL and
 * run it beside lite's (until now the edge's table's sets, {@code edge.PureText}).
 */
public final class OfTheDatabase {

    private OfTheDatabase() {
    }

    /** Every installed edition's database rows, by the "as the database" function. */
    private static final Map<FunctionId, EditionRows.DatabaseRow> WHERE = where();

    private static Map<FunctionId, EditionRows.DatabaseRow> where() {
        Map<FunctionId, EditionRows.DatabaseRow> m = new java.util.LinkedHashMap<>();
        for (EditionRows rows : EditionRules.installedRows()) {
            m.putAll(rows.databaseRows());
        }
        return java.util.Collections.unmodifiableMap(m);
    }

    /** The flags a program's code wrote ({@code withFeatureFlags}, legend-engine's second carrier), each refused by
     *  name where nothing consumes it ({@link com.legend.platform.Feature#answered}): read by the type-checker where it
     *  finishes typing the program (B1b of the one-edition program, 2026-12-06; until then the planner read them, the
     *  frame's, the door's and the program's merged in {@code BodyPlanner.featuresOf}). */
    public static java.util.Set<com.legend.platform.Feature> flagsOf(java.util.List<TypedSpec> body) {
        return com.legend.platform.Feature.answered(com.legend.compiler.spec.typed.ExecutionContext.treeFeatures(body));
    }

    /** {@code flags} and the flags an execute's context wrote ({@code frame}), each refused by name where nothing
     *  consumes it: the flags of the code inside that execute. */
    static java.util.Set<com.legend.platform.Feature> withFrame(java.util.Set<com.legend.platform.Feature> flags,
            java.util.Set<com.legend.platform.Feature> frame) {
        if (frame.isEmpty() || flags.containsAll(frame)) {
            return flags;
        }
        java.util.Set<com.legend.platform.Feature> all = java.util.EnumSet.noneOf(com.legend.platform.Feature.class);
        all.addAll(flags);
        all.addAll(frame);
        return com.legend.platform.Feature.answered(java.util.Collections.unmodifiableSet(all));
    }

    /** {@code c} as its code's flags make it inside a store query, with its answers there by database written on it
     *  (B1b of the one-edition program, 2026-12-06): the type-checker's, so that the planner, which knows the
     *  statement's database, picks one and reads no row. Any other call as it is. */
    static TypedNativeCall answered(TypedNativeCall c, java.util.Set<com.legend.platform.Feature> flags,
            ModelContext ctx) {
        if (WHERE.isEmpty()) {
            return c;
        }
        TypedNativeCall f = flagged(c, flags, ctx);
        EditionRows.DatabaseRow w = WHERE.get(f.callee().id());
        if (w == null) {
            return f;
        }
        java.util.List<TypedNativeCall.ByDatabase.On> ons = new java.util.ArrayList<>();
        for (EditionRows.Of of : w.ofs()) {
            ons.add(new TypedNativeCall.ByDatabase.On(of.on(), function(of.databases(), ctx)));
        }
        return f.withByDatabase(new TypedNativeCall.ByDatabase(ons,
                w.pures() == null ? null : function(w.pures(), ctx), w.named()));
    }

    private static com.legend.compiler.element.TypedFunction function(FunctionId f, ModelContext ctx) {
        var fn = ctx.findFunctionById(f.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException(f + " is declared " + fn.size() + " times");
        }
        return fn.get(0);
    }

    /** {@code c} as the flags its statement's code wrote make it, inside a store query (where an "as the database"
     *  function still stands): under CORRECT_SQL_SUBSTRING_INDEXING legend-engine's substring is its substr, always
     *  corrected (processSubstring corrects as processSubstr does); under LEGACY_SQL_NULL_UNSAFE_EQUALS its equality
     *  is the database's plain '=' ({@code equalOfTheDatabase}). Any other call as it is. */
    private static TypedNativeCall flagged(TypedNativeCall c, java.util.Set<com.legend.platform.Feature> written,
            ModelContext ctx) {
        FunctionId id = c.callee().id();
        int substring = com.legend.builtin.Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.indexOf(id);
        if (substring >= 0 && written.contains(com.legend.platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING)) {
            return as(c, com.legend.builtin.Pure.AT_LEGEND_LITE_SUBSTR_AS_THE_DATABASE.get(substring), ctx);
        }
        if (com.legend.builtin.Pure.AT_LEGEND_LITE_EQUAL_AS_WRITTEN_IN_PLACE.contains(id)
                && written.contains(com.legend.platform.Feature.LEGACY_SQL_NULL_UNSAFE_EQUALS)) {
            return as(c, com.legend.builtin.Pure.AT_LEGEND_LITE_EQUAL_OF_THE_DATABASE.get(0), ctx);
        }
        return c;
    }

    private static TypedNativeCall as(TypedNativeCall c, FunctionId f, ModelContext ctx) {
        var fn = ctx.findFunctionById(f.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException(f + " is declared " + fn.size() + " times");
        }
        // what the code wrote kept: the database's own answer, or Pure's, may itself be a function an edition writes in
        // place of the code's call (a written DateTime's text, dateTimeTextAsPure: census C11, 2026-12-03)
        return c.calling(fn.get(0));
    }
}
