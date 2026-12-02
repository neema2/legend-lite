// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.error.NotImplementedException;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

import java.util.Map;
import java.util.Set;

/**
 * SPIKE 4 (the one-edition program, 2026-12-01): WHERE EACH OF LEGEND-ENGINE'S OWN FUNCTIONS ANSWERS AS THE DATABASE,
 * by the function (never by the door): the databases where a lane has read legend-engine's SQL for it and run it beside
 * lite's rule, and what it is elsewhere -- Pure's (legend-engine writes the function as Pure means it there) or refused
 * by name (legend-engine's answer there was never checked). The data the edge's table held per door until now
 * ({@code edge.PureText}'s sets).
 */
final class EngineDatabases {

    private EngineDatabases() {
    }

    private enum Elsewhere { PURES, REFUSED }

    private record Where(Set<DatabaseType> on, Elsewhere elsewhere, String named) {
    }

    private static final Set<DatabaseType> CHECKED = Set.of(DatabaseType.H2, DatabaseType.DuckDB);
    private static final Set<DatabaseType> ENGINE_DATABASES = Set.of(DatabaseType.H2, DatabaseType.DuckDB,
            DatabaseType.Postgres, DatabaseType.Trino, DatabaseType.Snowflake, DatabaseType.ClickHouse,
            DatabaseType.Databricks, DatabaseType.BigQuery);

    private static final Map<FunctionId, Where> WHERE = where();

    private static Map<FunctionId, Where> where() {
        Map<FunctionId, Where> m = new java.util.HashMap<>();
        m.put(Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(0), new Where(CHECKED, Elsewhere.REFUSED, "substring/2"));
        m.put(Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(1), new Where(CHECKED, Elsewhere.REFUSED, "substring/3"));
        m.put(Pure.AT_LEGEND_LITE_TRIM_AS_THE_DATABASE.get(0), new Where(ENGINE_DATABASES, Elsewhere.PURES, "trim/1"));
        return Map.copyOf(m);
    }

    /** The answers for statements that run on {@code database} (null: no single database). */
    static com.legend.lowering.EngineAnswers on(@Nullable DatabaseType database) {
        return (call, corrected) -> {
            Where w = WHERE.get(call.callee().id());
            if (w == null) {
                throw new IllegalStateException("no databases are recorded for legend-engine's " + call.callee().id());
            }
            if (database != null && w.on().contains(database)) {
                return true;
            }
            if (w.elsewhere() == Elsewhere.PURES) {
                return false;
            }
            String named = corrected ? w.named().replace("/", "(corrected)/") : w.named();
            throw new NotImplementedException("legend-engine's answer for " + named
                    + (call.pos() == null ? "" : " at " + call.pos().startLine() + ":" + call.pos().startColumn())
                    + " is not yet checked on " + (database == null ? "a runtime with no single database"
                            : database.name()) + ", so this query is refused");
        };
    }
}
