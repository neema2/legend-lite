// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;

import java.util.List;

/**
 * Deterministic BASE-SCAN ordering for a query that asked for none —
 * the ONE owner of the "driving table's physical row order" key (user
 * design, 2026-08-29). One consumer: the ASSERT/VERDICT boundary
 * ({@code CanonWrapSql}, {@code JudgePlans}): results under assertion are
 * deterministically ordered even when the test forgot to sort — a FEATURE
 * of the assert surface, always on (positional reads over an unordered
 * relation are otherwise semantically undefined). The platform default
 * stays order-honest. (A second, flag-gated consumer that imitated H2's
 * implicit scan order for legend-engine's corpus replayed on DuckDB was
 * deleted 2026-11-30, step 8's part B's B9, carried by step 9: the corpus
 * compares the database's order.)
 * Scope of the key (measured, not asserted): join trees — with or
 * without a subselect frame (batch 63: DuckDB's hash join reorders the
 * joined table's rows within a driving row; H2's nested loop does not)
 * — rooted at a bare table scan; never over DISTINCT/GROUP BY/aggregate
 * roots (one-row or set semantics), never over a user ORDER BY. A
 * root select carrying LIMIT/OFFSET orders at the same level (order
 * applies before the cap); a bare cap WRAPPER over an orderable inner
 * collapses into it (the only way an OFFSET reads a defined row).
 * Both consumers are tests' (the test planner's, and the harness's over it), so the key is the test planner's:
 * {@code sql/ScanOrder} until step 9's S10 (2026-11-30, the user: step 9 owns its files and lands first).
 */
public final class ScanOrder {

    private ScanOrder() {
    }

    /** The query with the deterministic scan-order key applied where
     * the shape needs and permits it; identity otherwise. */
    public static SqlQuery stabilize(SqlQuery q) {
        // MEASURE ONLY (piece 2A's spike, round 2, item 8; never for landing): the feature retired for both judges
        // where LEGEND_SPIKE_NO_SCANORDER is set, to list what moves
        if (RETIRED) {
            return q;
        }
        return stabilize(q, java.util.Set.of());
    }

    /** Whether the measure retires the feature (item 8). */
    private static final boolean RETIRED = System.getenv("LEGEND_SPIKE_NO_SCANORDER") != null;

    /** {@link #stabilize(SqlQuery)} inside a statement whose CTEs are named by {@code frames}: a table source that
     *  names one of them is that frame, not a base-table scan -- it has no rowid (the plan path program's step 6,
     *  2026-10-18: a verdict statement's one-row sides, and the SQL-text replay's parsed CTE text, reference their CTEs as
     *  table sources, and the key over them failed on DuckDB once the statements' CTEs stood at the head). Private since
     *  2026-11-30, step 8's part B's B9, carried by step 9: its one caller outside, the harness's scan-order imitation, was deleted. */
    private static SqlQuery stabilize(SqlQuery q, java.util.Set<String> frames) {
        if (!(q instanceof SqlSelect s)) {
            return q;
        }
        SqlSource.Table base = orderableBase(s, frames);
        if (base != null) {
            return ordered(s, base, frames);
        }
        // a rows->at(N)-style cap whose inner carries the relation
        if (s.from() instanceof SqlSource.Subselect sub
                && sub.inner() instanceof SqlSelect inner
                && (inner.limit() != null || inner.offset() != null)) {
            SqlSource.Table innerBase = orderableBase(inner, frames);
            if (innerBase != null) {
                return s.withFrom(new SqlSource.Subselect(
                        ordered(inner, innerBase, frames), sub.alias(),
                        sub.frameName()));
            }
        }
        return q;
    }

    /** The key is LEXICOGRAPHIC over the join tree's base-table scans in
     * join order — the driving table first, then each joined table: H2's
     * nested-loop join emits the driving scan's order and, within one
     * driving row, the joined table's scan order (Product ⋈
     * Product_Synonym with synonyms 11→P1, 12→P2, 13→P1 reads (P1,11),
     * (P1,13), (P2,12) — the enum projection tests' rows->at(i)). Frames
     * (subselects) contribute no key. */
    private static SqlSelect ordered(SqlSelect s, SqlSource.Table base, java.util.Set<String> frames) {
        List<SqlSelect.SortKey> keys = new java.util.ArrayList<>();
        for (SqlSource.Table t : scanTables(s.from(), frames)) {
            keys.add(new SqlSelect.SortKey(
                    new SqlExpr.RowOrder(t.alias()), true, null, null));
        }
        if (keys.isEmpty()) {
            keys.add(new SqlSelect.SortKey(
                    new SqlExpr.RowOrder(base.alias()), true, null, null));
        }
        return s.withOrderBy(keys);
    }

    /** Base-table scans of a join tree in join order (leftmost first). */
    private static List<SqlSource.Table> scanTables(SqlSource from, java.util.Set<String> frames) {
        List<SqlSource.Table> out = new java.util.ArrayList<>();
        if (from instanceof SqlSource.Join j) {
            out.addAll(scanTables(j.left(), frames));
            if (j.right() instanceof SqlSource.Table t && isScan(t, frames)) {
                out.add(t);
            }
        } else if (from instanceof SqlSource.Table t && isScan(t, frames)) {
            out.add(t);   // a tabular function's rows have no rowid
        }
        return out;
    }

    /** A base-table scan: not a tabular function's rows, not a frame of the statement named as a table. */
    private static boolean isScan(SqlSource.Table t, java.util.Set<String> frames) {
        return !t.call() && !frames.contains(t.name());
    }


    /** The driving base-table scan IF the select is order-stabilizable
     * (see class doc); null otherwise. */
    private static SqlSource.@com.legend.base.Nullable Table orderableBase(SqlSelect s,
            java.util.Set<String> frames) {
        if (!s.orderBy().isEmpty()
                || s.distinct()
                || !s.groupBy().isEmpty()
                || s.qualify() != null
                || !(s.from() instanceof SqlSource.Join)
                || s.projections().stream().anyMatch(
                        p -> containsReducer(p.expr()))) {
            return null;
        }
        // plain-table joins are in scope too (batch 63): DuckDB's hash
        // join does not preserve the joined table's scan order within a
        // driving row, which H2's nested loop does
        SqlSource leftmost = s.from();
        while (leftmost instanceof SqlSource.Join j) {
            leftmost = j.left();
        }
        return leftmost instanceof SqlSource.Table t && isScan(t, frames) ? t : null;
    }

    /** A top-level aggregate anywhere in the expression — Reducer,
     * JsonArrayAgg (graph serialization), OrderedListAgg — collapses the
     * select to one row (subqueries are their own scope, do not count). */
    private static boolean containsReducer(SqlExpr e) {
        if (e instanceof SqlAgg.Reducer
                || e instanceof SqlExpr.JsonArrayAgg
                || e instanceof SqlExpr.OrderedListAgg) {
            return true;
        }
        if (e instanceof SqlExpr.ScalarSubquery
                || e instanceof SqlExpr.Exists) {
            return false;
        }
        for (SqlExpr c : e.children()) {
            if (containsReducer(c)) {
                return true;
            }
        }
        return false;
    }
}
