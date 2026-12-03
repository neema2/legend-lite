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

    /** {@code n} with each function whose answer depends on the database settled for {@code database} (null: no single
     *  database), asked only where such a function stands -- lite's code has none, and is never asked (the audit of the
     *  proof, B7: a runtime the planner cannot place on one database must not fail lite's planning here).
     *  {@code written}: the execution flags the statement's code wrote (L4's flags, 2026-12-03, census C16c and C25:
     *  a fact of the program, read by the planner; until then the lowering selected a rule by the flag). */
    public static TypedSpec settle(TypedSpec n, java.util.function.Supplier<@Nullable DatabaseType> database,
            java.util.Set<com.legend.platform.Feature> written, ModelContext ctx) {
        if (WHERE.isEmpty()) {
            return n;
        }
        TypedSpec kids = n.mapChildren(k -> settle(k, database, written, ctx));
        if (!(kids instanceof TypedNativeCall c)) {
            return kids;
        }
        TypedNativeCall flagged = flagged(c, written, ctx);
        EditionRows.DatabaseRow w = WHERE.get(flagged.callee().id());
        if (w == null) {
            return flagged;
        }
        return settled(flagged, w, database.get(), ctx);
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

    private static TypedSpec settled(TypedNativeCall c, EditionRows.DatabaseRow w, @Nullable DatabaseType database,
            ModelContext ctx) {
        // the first of the row's databases that names the statement's (L4: legend-engine writes isNumeric one way on
        // some databases and another way on others)
        for (EditionRows.Of of : w.ofs()) {
            if (database != null && of.on().contains(database)) {
                return as(c, of.databases(), ctx);
            }
        }
        if (w.pures() != null) {
            return as(c, w.pures(), ctx);
        }
        throw new NotImplementedException("legend-engine's answer for " + w.named()
                + (c.pos() == null ? "" : " at " + c.pos().startLine() + ":" + c.pos().startColumn())
                + " is not yet checked on " + (database == null ? "a runtime with no single database"
                        : database.name()) + ", so this query is refused");
    }

    private static TypedNativeCall as(TypedNativeCall c, FunctionId f, ModelContext ctx) {
        var fn = ctx.findFunctionById(f.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException(f + " is declared " + fn.size() + " times");
        }
        // what the code wrote kept: the database's own answer, or Pure's, may itself be a function an edition writes in
        // place of the code's call (a written DateTime's text, dateTimeTextAsPure: census C11, 2026-12-03)
        return new TypedNativeCall(fn.get(0), c.args(), c.info(), c.pos(), c.written());
    }
}
