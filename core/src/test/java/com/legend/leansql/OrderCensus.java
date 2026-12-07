// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.leansql;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.json.Json;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlUnion;
import com.legend.sql.SqlWith;
import com.legend.testbackend.StorelessRuntime;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * THE ORDER CENSUS (a spike's measure, G10 and invariant 1.6 of goal 1, "the same answer on every run", 2026-12-07):
 * channel A's cases lowered on every relational database the platform implements, each dialect's passes run (as
 * {@link CastCaseCensus}), and every node that leaves an order UNDEFINED counted, by kind and by what feeds it:
 * <ul>
 *   <li>{@code window}: a position read off rows by a window with no ORDER BY ({@code ROW_NUMBER() OVER ()}, and the
 *       value windows LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE, NTILE);</li>
 *   <li>{@code aggregate}: a list or a string gathered from rows with no ORDER BY ({@code LIST}, {@code STRING_AGG},
 *       a JSON array aggregate) -- an order-free reduction (a sum, a count) is not counted;</li>
 *   <li>{@code limit}: a LIMIT or an OFFSET with no ORDER BY in its select (a take, a drop, a first);</li>
 *   <li>{@code root}: a statement's outermost select that returns the rows of a join, or of a union not ALL, with no
 *       ORDER BY: the answer's order is the join's, which no database keeps.</li>
 * </ul>
 * Each count is split by its select's FEED: {@code literal} where every source under it is the program's own data (a
 * VALUES, a FROM-less select, an UNNEST of a written list) -- an order Pure defines, so a defect -- and {@code store}
 * where a table, a catalog or a data source is under it (a relation read unsorted, whose order Pure leaves to the
 * store: register S124). Only the dialect's MIR is read: a dialect's render-time spelling of a list function (MariaDB's
 * JSON_TABLE and JSON_ARRAYAGG) is not a node and is not seen here.
 */
public final class OrderCensus {

    private OrderCensus() {
    }

    /** {database -> {kind/feed -> count}}, with one example query per key. */
    public static Map<String, Map<String, long[]>> measure(Path set, Map<String, String> examples) throws IOException {
        Map<String, Map<String, long[]>> out = new TreeMap<>();
        List<String> lines = Files.readAllLines(set, StandardCharsets.UTF_8);
        for (DatabaseType type : com.legend.database.Databases.implemented()) {
            if (!LeanSqlBaseline.relational(type)) {
                continue;
            }
            com.legend.sql.dialect.SqlDialect dialect = com.legend.database.Databases.dialect(type);
            Map<String, long[]> counts = out.computeIfAbsent(type.name(), k -> new TreeMap<>());
            Map<String, com.legend.compiler.element.ModelContext> compiled = new java.util.HashMap<>();
            for (String line : lines) {
                if (line.isBlank()) {
                    continue;
                }
                Json.Obj c = Json.parseObject(line);
                String model = ((Json.Str) c.get("model")).value();
                String expression = ((Json.Str) c.get("expression")).value();
                SqlQuery passed;
                try {
                    TypedQuery q = Compiler.query(compiled.computeIfAbsent(model,
                            m -> Compiler.compileModel(LeanSqlBaseline.withRuntime(m, type))), expression);
                    SqlQuery lowered = com.legend.planner.Lowered.lower(q, StorelessRuntime.RUNTIME, false, List.of(),
                            java.util.Set.of(com.legend.platform.Feature.CORRECT_SQL_SUBSTRING_INDEXING)).plan();
                    passed = com.legend.sql.dialect.PassedTrees.passed(dialect, lowered);
                } catch (RuntimeException | StackOverflowError e) {
                    continue;   // refused at planning
                }
                Map<String, long[]> one = new TreeMap<>();
                count(passed, true, one);
                for (var e : one.entrySet()) {
                    counts.computeIfAbsent(e.getKey(), k -> new long[1])[0] += e.getValue()[0];
                    examples.putIfAbsent(type.name() + " " + e.getKey(), expression);
                }
            }
        }
        return out;
    }

    /** Counts {@code q}'s undefined orders into {@code into}; {@code root} for a statement's outermost query. */
    static void count(SqlQuery q, boolean root, Map<String, long[]> into) {
        switch (q) {
            case SqlSelect s -> select(s, root, into);
            case SqlUnion u -> {
                for (SqlQuery b : u.branches()) {
                    count(b, false, into);
                }
            }
            case SqlWith w -> {
                for (var cte : w.ctes()) {
                    count(cte.query(), false, into);
                }
                count(w.body(), root, into);
            }
        }
    }

    private static void select(SqlSelect s, boolean root, Map<String, long[]> into) {
        String feed = store(s.from()) ? "store" : "literal";
        boolean ordered = !s.orderBy().isEmpty();
        for (SqlSelect.Projection p : s.projections()) {
            expr(p.expr(), feed, into);
        }
        if (s.where() != null) {
            expr(s.where(), feed, into);
        }
        if (s.having() != null) {
            expr(s.having(), feed, into);
        }
        if (s.qualify() != null) {
            expr(s.qualify(), feed, into);
        }
        for (SqlSelect.SortKey k : s.orderBy()) {
            expr(k.expr(), feed, into);
        }
        if (!ordered && (s.limit() != null || s.offset() != null)) {
            add(into, "limit/" + feed);
        }
        if (root && !ordered && s.groupBy().isEmpty() && s.from() instanceof SqlSource.Join j
                && j.kind() != SqlSource.Join.Kind.CROSS && !oneRow(s)) {
            add(into, "root/" + feed);
        }
        source(s.from(), into);
    }

    /** Whether {@code s} answers one row whatever its source (an aggregate with no GROUP BY). */
    private static boolean oneRow(SqlSelect s) {
        return s.projections().stream().anyMatch(p -> p.expr() instanceof SqlAgg.Reducer);
    }

    private static void source(SqlSource src, Map<String, long[]> into) {
        switch (src) {
            case SqlSource.Subselect sub -> count(sub.inner(), false, into);
            case SqlSource.Join j -> {
                source(j.left(), into);
                source(j.right(), into);
            }
            default -> {
            }
        }
    }

    private static void expr(SqlExpr e, String feed, Map<String, long[]> into) {
        switch (e) {
            case SqlExpr.WindowCall w when w.orderBy().isEmpty() && orderedWindow(w.fn()) -> add(into, "window/" + feed);
            case SqlAgg.Reducer r when r.orderBy().isEmpty() && !r.distinct()
                    && (r.fn() == SqlAgg.Fn.LIST || r.fn() == SqlAgg.Fn.STRING_AGG) -> add(into, "aggregate/" + feed);
            case SqlExpr.JsonArrayAgg a when a.orderKeys().isEmpty() -> add(into, "aggregate/" + feed);
            case SqlExpr.ScalarSubquery sq -> count(sq.subquery(), false, into);
            case SqlExpr.Exists ex -> count(ex.subquery(), false, into);
            default -> {
            }
        }
        for (SqlExpr k : e.children()) {
            expr(k, feed, into);
        }
    }

    private static boolean orderedWindow(SqlAgg fn) {
        return switch (fn.fn()) {
            case ROW_NUMBER, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE -> true;
            default -> false;
        };
    }

    /** Whether a store's rows are under {@code src} (a table, a catalog, a data source, raw SQL, a CTE's name). */
    private static boolean store(SqlSource src) {
        return switch (src) {
            case SqlSource.Values v -> false;
            case SqlSource.Dual d -> false;
            case SqlSource.Subselect sub -> storeQuery(sub.inner());
            case SqlSource.Join j -> store(j.left()) || store(j.right());
            default -> true;
        };
    }

    private static boolean storeQuery(SqlQuery q) {
        return switch (q) {
            case SqlSelect s -> store(s.from());
            case SqlUnion u -> u.branches().stream().anyMatch(OrderCensus::storeQuery);
            case SqlWith w -> w.ctes().stream().anyMatch(c -> storeQuery(c.query())) || storeQuery(w.body());
        };
    }

    private static void add(Map<String, long[]> into, String key) {
        into.computeIfAbsent(key, k -> new long[1])[0]++;
    }

    /** Prints the census of channel A's set. */
    public static void main(String[] args) throws IOException {
        Path set = com.legend.testing.Runfile.property("legend.lean_sql.channel_a");
        Map<String, String> examples = new TreeMap<>();
        Map<String, Map<String, long[]>> out = measure(set, examples);
        for (var db : out.entrySet()) {
            for (var k : db.getValue().entrySet()) {
                System.out.println("[order] " + db.getKey() + "\t" + k.getKey() + "\t" + k.getValue()[0]);
            }
        }
        for (var e : examples.entrySet()) {
            String x = e.getValue().replace('\n', ' ');
            System.out.println("[order-example] " + e.getKey() + "\t" + (x.length() > 220 ? x.substring(0, 220) : x));
        }
    }
}
