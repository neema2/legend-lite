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
     *  {@code corrected}: legend-engine's corrected-substring flag is on, as a refusal names the call. */
    public static TypedSpec settle(TypedSpec n, java.util.function.Supplier<@Nullable DatabaseType> database,
            boolean corrected, ModelContext ctx) {
        if (WHERE.isEmpty()) {
            return n;
        }
        TypedSpec kids = n.mapChildren(k -> settle(k, database, corrected, ctx));
        if (!(kids instanceof TypedNativeCall c)) {
            return kids;
        }
        EditionRows.DatabaseRow w = WHERE.get(c.callee().id());
        if (w == null) {
            return kids;
        }
        return settled(c, w, database.get(), corrected, ctx);
    }

    private static TypedSpec settled(TypedNativeCall c, EditionRows.DatabaseRow w, @Nullable DatabaseType database,
            boolean corrected, ModelContext ctx) {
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
        String named = corrected ? w.named().replace("/", "(corrected)/") : w.named();
        throw new NotImplementedException("legend-engine's answer for " + named
                + (c.pos() == null ? "" : " at " + c.pos().startLine() + ":" + c.pos().startColumn())
                + " is not yet checked on " + (database == null ? "a runtime with no single database"
                        : database.name()) + ", so this query is refused");
    }

    private static TypedNativeCall as(TypedNativeCall c, FunctionId f, ModelContext ctx) {
        var fn = ctx.findFunctionById(f.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException(f + " is declared " + fn.size() + " times");
        }
        return new TypedNativeCall(fn.get(0), c.args(), c.info(), c.pos());
    }
}
