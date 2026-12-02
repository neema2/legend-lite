// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

import java.util.Map;
import java.util.Set;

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

    private enum Elsewhere { PURES, REFUSED }

    private record Where(Set<DatabaseType> on, Elsewhere elsewhere, FunctionId databases, FunctionId pures,
            String named) {
    }

    private static final Set<DatabaseType> CHECKED = Set.of(DatabaseType.H2, DatabaseType.DuckDB);
    private static final Set<DatabaseType> ENGINE_DATABASES = Set.of(DatabaseType.H2, DatabaseType.DuckDB,
            DatabaseType.Postgres, DatabaseType.Trino, DatabaseType.Snowflake, DatabaseType.ClickHouse,
            DatabaseType.Databricks, DatabaseType.BigQuery);

    private static final Map<FunctionId, Where> WHERE = Map.of(
            Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(0), new Where(CHECKED, Elsewhere.REFUSED,
                    Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(0), Pure.AT_STRING_SUBSTRING.get(0), "substring/2"),
            Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(1), new Where(CHECKED, Elsewhere.REFUSED,
                    Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(1), Pure.AT_STRING_SUBSTRING.get(1), "substring/3"),
            Pure.AT_LEGEND_LITE_TRIM_AS_THE_DATABASE.get(0), new Where(ENGINE_DATABASES, Elsewhere.PURES,
                    Pure.AT_LEGEND_LITE_TRIM_OF_THE_DATABASE.get(0), Pure.AT_STRING_TRIM.get(0), "trim/1"));

    /** {@code n} with each function whose answer depends on the database settled for {@code database} (null: no single
     *  database). {@code corrected}: legend-engine's corrected-substring flag is on, as a refusal names the call. */
    public static TypedSpec settle(TypedSpec n, @Nullable DatabaseType database, boolean corrected, ModelContext ctx) {
        TypedSpec kids = n.mapChildren(k -> settle(k, database, corrected, ctx));
        if (!(kids instanceof TypedNativeCall c)) {
            return kids;
        }
        Where w = WHERE.get(c.callee().id());
        if (w == null) {
            return kids;
        }
        if (database != null && w.on().contains(database)) {
            return as(c, w.databases(), ctx);
        }
        if (w.elsewhere() == Elsewhere.PURES) {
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
        return new TypedNativeCall(fn.get(0), c.args(), c.info(), c.pos(), c.outsideStore());
    }
}
