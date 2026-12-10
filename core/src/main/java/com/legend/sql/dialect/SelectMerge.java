// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.base.Nullable;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlRewriter;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A SELECT OVER ONE SUBSELECT MERGED INTO IT (2026-11-04, the user's item 4 of the timeseries SQL): a select whose
 * one source is a subselect reads that subselect's columns; where the merge keeps every row, every value and every
 * raise, the outer select is written over the subselect's own source with the subselect's expressions in place of
 * its columns. Each Pure step lowers to its own level (a rename, an extend, a filter), and a database plans every
 * level: a timeseries answer of 300 levels spent 460 ms of DuckDB's 560 in planning (measured 2026-11-04). This is
 * {@link ProjectionWrapsFold} (H2's, a wrap of plain columns) widened to computed values, filters and windows.
 *
 * <p>The merge keeps the answer, by construction:
 * <ul>
 *   <li>the subselect's rows are its source's rows, filtered: no DISTINCT, ORDER BY, LIMIT or OFFSET in it;</li>
 *   <li>a subselect that groups, or has a QUALIFY, merges only under an outer select that projects, orders or
 *       limits (none of WHERE, GROUP BY, HAVING, QUALIFY, an aggregate or a window over its values); one with windows
 *       alone also under an outer select's windows that read none of its window values (a window over a window is no
 *       SQL, a filter over one a later level's; two windows over the same rows are one select's);</li>
 *   <li>a value the subselect computes is computed once: the outer reads it at most once, or it is a plain column;</li>
 *   <li>a value whose evaluation may raise ({@link SqlExpr#raisesNothing}) is evaluated on the same rows as
 *       before: the outer reads it once, as a projection of its own, and filters and limits nothing; a subselect's column the
 *       outer does not read is dropped only when it raises nothing;</li>
 *   <li>a filter of the outer joins the subselect's with AND only when it raises nothing (it may be evaluated on
 *       rows the subselect's own filter excludes);</li>
 *   <li>the outer reads the subselect through qualified columns alone: no star, no unqualified name, no subquery
 *       (whose reads this pass does not follow);</li>
 *   <li>a value of the subselect's level (a window's, an aggregate's, an UNNEST's) is never written where the dialect
 *       writes a query of its own around it ({@link #queried}): SQLite's list operations over {@code json_each}, its
 *       recursive split, a Float's text, Postgres's list operations over {@code unnest}. A window or an aggregate is
 *       computed over the rows of the query it is written in, so there it saw one row: a group's names joined by a
 *       window, then split and sorted per row, answered each row's own name on SQLite and Postgres (the compatibility
 *       program's H11 record, §8 P1, 2026-11-19), and Postgres refused the chunked form ("window functions are not
 *       allowed in functions in FROM"). Such a value stays a column of the subselect, read by name: the level the
 *       lowering made;</li>
 *   <li>no GROUP BY or ORDER BY key becomes a constant (a column's position on some databases).</li>
 * </ul>
 * Not on the engine-text printers: legend-engine's text keeps its levels.
 */
final class SelectMerge extends SqlRewriter {

    /** How the database labels a table's column the dialect writes from its declared name: the name as written
     *  (DuckDB, SQLite, ClickHouse), folded to lower case (Postgres) or to upper case (H2; Snowflake, which writes a
     *  store's bare name bare: the setup-SQL build's part 9, 2026-12-05). A projection of a table's own column keeps its alias only where that label differs from the name
     *  (namedAs; PR #81, 2026-11-13). */
    private final java.util.function.UnaryOperator<String> bareLabel;

    /** Whether the dialect writes an expression's operands inside a query of its own (a correlated subquery, a
     *  recursive one, a table function in a FROM): a value read there is computed in that query. {@link #IN_PLACE}
     *  where the dialect writes every operation in its own select (DuckDB, H2, ClickHouse, Snowflake: their list
     *  operations are functions, measured by {@code SelectMergeQueriedOperandsTest}); {@link #queriedBy} for SQLite
     *  and Postgres, from the operations each declares. */
    private final java.util.function.Predicate<SqlExpr> queried;

    /** A dialect that writes every operation's operands in its own select. */
    static final java.util.function.Predicate<SqlExpr> IN_PLACE = e -> false;

    SelectMerge(java.util.function.UnaryOperator<String> bareLabel, java.util.function.Predicate<SqlExpr> queried) {
        this.bareLabel = bareLabel;
        this.queried = queried;
    }

    /** The {@link #queried} rule of a dialect that writes {@code fns} as queries of their own: a call of one of them,
     *  and every expression that is not a leaf, a parenthesis or a CASE (a cast, a list or a struct built, a reduction,
     *  a fold, a membership, a raise's text, a JSON value), its spelling the dialect's to choose per operand type
     *  (SQLite's cast of a Float to text is a query of its own, of a whole number a CAST): only a window's, an
     *  aggregate's or an UNNEST's value is refused under one, so the cost of the wide rule is a level kept, never an
     *  answer. Exhaustive over the MIR's expressions, so a new one is decided here. */
    static java.util.function.Predicate<SqlExpr> queriedBy(java.util.Set<SqlFn> fns) {
        java.util.Set<SqlFn> own = java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(fns));
        return e -> switch (e) {
            case SqlExpr.Call c -> own.contains(c.fn());
            case SqlExpr.Column x -> false;
            case SqlExpr.Star x -> false;
            case SqlExpr.StarExcept x -> false;
            case SqlExpr.StringLit x -> false;
            case SqlExpr.IntLit x -> false;
            case SqlExpr.FloatLit x -> false;
            case SqlExpr.DecimalLit x -> false;
            case SqlExpr.BoolLit x -> false;
            case SqlExpr.NullLit x -> false;
            case SqlExpr.DateLit x -> false;
            case SqlExpr.TimestampLit x -> false;
            case SqlExpr.TimeLit x -> false;
            case SqlExpr.FormatLit x -> false;
            case SqlExpr.DatePartLit x -> false;
            case SqlExpr.JsonKindLit x -> false;
            case SqlExpr.TypeNameLit x -> false;
            case SqlExpr.PlanParam x -> false;
            case SqlExpr.KeyCell x -> false;
            case SqlExpr.RowOrder x -> false;
            case SqlExpr.Group x -> false;
            case SqlExpr.Case x -> false;
            case SqlExpr.ArrayLit x -> true;
            case SqlExpr.OrderedListAgg x -> true;
            case SqlExpr.JsonArray x -> true;
            case SqlExpr.StructLit x -> true;
            case SqlExpr.StructGet x -> true;
            case SqlExpr.Exists x -> true;
            case SqlExpr.ScalarSubquery x -> true;
            case SqlExpr.CheckedOne x -> true;
            case SqlExpr.CheckedDefects x -> true;
            case SqlExpr.CheckedChildValue x -> true;
            case SqlExpr.InSubquery x -> true;
            case SqlExpr.Quantified x -> true;
            case SqlExpr.CompactList x -> true;
            case SqlExpr.Tagged x -> true;
            case SqlExpr.TaggedList x -> true;
            case SqlExpr.RaiseText x -> true;
            case SqlExpr.WindowCall x -> true;
            case SqlExpr.Lambda x -> true;
            case SqlExpr.Cast x -> true;
            case SqlExpr.FoldCall x -> true;
            case SqlExpr.JsonObject x -> true;
            case SqlExpr.JsonArrayAgg x -> true;
            case SqlExpr.ReduceCollection x -> true;
            case SqlExpr.Membership x -> true;
            case SqlExpr.StoredRead x -> true;
            case SqlAgg.Reducer x -> true;
        };
    }

    @Override
    protected SqlQuery select(SqlSelect s) {
        SqlSelect out = s;
        for (SqlSelect next = merged(out, bareLabel, queried); next != null; next = merged(out, bareLabel, queried)) {
            out = next;
        }
        return out;
    }

    /** {@code s} merged with its one subselect, or null where the merge could change the answer. */
    private static @Nullable SqlSelect merged(SqlSelect s, java.util.function.UnaryOperator<String> bareLabel,
            java.util.function.Predicate<SqlExpr> queried) {
        if (!(s.from() instanceof SqlSource.Subselect sub) || !(sub.inner() instanceof SqlSelect in)
                || in.projections().isEmpty() || in.distinct() || !in.orderBy().isEmpty() || in.limit() != null
                || in.offset() != null) {
            return null;
        }
        Map<String, SqlExpr> byName = new HashMap<>();
        for (SqlSelect.Projection p : in.projections()) {
            String name = p.outputName();
            if (name == null || byName.put(name, p.expr()) != null) {
                return null;
            }
        }
        // SELECT * (no projections) reads each of the subselect's columns once, under its own name
        List<SqlSelect.Projection> outer = !s.projections().isEmpty() ? s.projections()
                : in.projections().stream().map(p -> new SqlSelect.Projection(
                        SqlExpr.Column.derived(sub.alias(), java.util.Objects.requireNonNull(p.outputName())), null, p.out()))
                        .toList();
        Reads reads = new Reads(sub.alias(), queried);
        reads.of(s, outer);
        if (reads.refused || !byName.keySet().containsAll(reads.count.keySet())) {
            return null;
        }
        // a value of the subselect's level read where the dialect writes a query of its own would be computed there,
        // over that query's rows (H11 P1, 2026-11-19): it stays the subselect's column
        if (reads.queried.stream().anyMatch(n -> levelled(java.util.Objects.requireNonNull(byName.get(n), n)))) {
            return null;
        }
        boolean filters = s.where() != null || !s.groupBy().isEmpty() || s.having() != null || s.qualify() != null;
        // a subselect that groups (or qualifies, or unnests) is one level of its own; one with windows alone takes the
        // outer's windows beside its own where they read none of its levelled values (a window over a window is no
        // SQL; two windows over the same rows are one select's, as a hand writes them: 2026-11-04)
        boolean grouped = !in.groupBy().isEmpty() || in.having() != null || in.qualify() != null
                || in.projections().stream().anyMatch(p -> grouping(p.expr()));
        boolean windowed = in.projections().stream().anyMatch(p -> levelled(p.expr()));
        boolean inLevels = grouped || windowed;
        if (grouped && (filters || reads.levelled || reads.ordersBy(s, byName))) {
            return null;
        }
        if (!grouped && windowed && (filters || reads.grouping || reads.ordersBy(s, byName)
                || reads.windowed.stream().anyMatch(n -> !byName.containsKey(n) || levelled(byName.get(n))))) {
            return null;
        }
        for (SqlSelect.Projection p : in.projections()) {
            String name = p.outputName();
            int n = reads.count.getOrDefault(name, 0);
            if (n > 1 && !(p.expr() instanceof SqlExpr.Column)) {
                return null;
            }
            if (!SqlExpr.raisesNothing(p.expr())
                    && (n != 1 || !reads.bare.contains(name) || filters || s.limit() != null
                    || s.offset() != null)) {
                return null;
            }
        }
        if (s.where() != null && in.where() != null && !SqlExpr.raisesNothing(s.where())) {
            return null;
        }
        Substitute sub2 = new Substitute(sub.alias(), byName);
        List<SqlSelect.Projection> ps = new ArrayList<>(outer.size());
        for (SqlSelect.Projection p : outer) {
            String name = p.outputName();
            if (name == null) {
                return null;
            }
            SqlExpr e = sub2.apply(p.expr());
            boolean named = namedAs(e, name, bareLabel);
            ps.add(new SqlSelect.Projection(e, named ? null : name, p.out()));
        }
        SqlExpr outerWhere = s.where() == null ? null : sub2.apply(s.where());
        SqlExpr where = in.where() == null ? outerWhere
                : outerWhere == null ? in.where() : SqlExpr.Call.of(SqlFn.AND, in.where(), outerWhere);
        List<SqlSelect.SortKey> orderBy = new ArrayList<>(s.orderBy().size());
        for (SqlSelect.SortKey k : s.orderBy()) {
            orderBy.add(new SqlSelect.SortKey(sub2.apply(k.expr()), k.ascending(), k.nullOrder(), k.outputName()));
        }
        // a levelled subselect brings its own clauses (the outer has none); a plain one has none of its own but WHERE
        List<SqlExpr> groupBy = inLevels ? in.groupBy() : s.groupBy().stream().map(sub2::apply).toList();
        // a constant GROUP BY or ORDER BY key is a column's position on some databases (GROUP BY 1): never made by a merge
        if (!inLevels && groupBy.stream().anyMatch(SelectMerge::constant)
                || orderBy.stream().anyMatch(k -> constant(k.expr()))) {
            return null;
        }
        SqlExpr having = inLevels ? in.having() : s.having() == null ? null : sub2.apply(s.having());
        SqlExpr qualify = inLevels ? in.qualify() : s.qualify() == null ? null : sub2.apply(s.qualify());
        return new SqlSelect(ps, s.distinct(), in.from(), where, groupBy, having, qualify, orderBy, s.limit(),
                s.offset(), s.outputs());
    }

    /** Whether {@code e} is a column a select answers under {@code name} with no alias, so the alias may go: a DERIVED
     *  column or one declared quoted, which every dialect writes so the database labels it as named (quoted, or bare
     *  where the database keeps a bare name's case: DuckDB, SQLite); or a table's own column the dialect writes from its
     *  declaration, where the database labels it as the name itself ({@code bareLabel}: DuckDB's {@code t_id} is
     *  {@code t_id}, Postgres's {@code CODE} is {@code code}, Snowflake's {@code code} is {@code CODE}). Else the alias stays (main's #95
     *  merged in, 2026-11-13: PostgresArmTest's seed read {@code "_d"."CODE"} of a select that answered {@code code};
     *  SelectMergeAliasTest holds each dialect's rule). */
    static boolean namedAs(SqlExpr e, String name, java.util.function.UnaryOperator<String> bareLabel) {
        if (!(e instanceof SqlExpr.Column c) || !c.name().equals(name)) {
            return false;
        }
        com.legend.sql.OutputCol.Origin o = c.origin();
        return o == com.legend.sql.OutputCol.Origin.DERIVED || o == com.legend.sql.OutputCol.Origin.PHYSICAL_QUOTED
                || o == com.legend.sql.OutputCol.Origin.PHYSICAL && bareLabel.apply(name).equals(name);
    }

    /** Whether {@code e} reads no column: a constant, whatever its spelling. */
    private static boolean constant(SqlExpr e) {
        if (e instanceof SqlExpr.Column || e instanceof SqlExpr.WindowCall || SqlAgg.aggregatesSelect(e)) {
            return false;
        }
        for (SqlExpr c : e.children()) {
            if (!constant(c)) {
                return false;
            }
        }
        return true;
    }

    /** Whether {@code e} holds an aggregate or an UNNEST: a value of its select's groups or its rows' count. */
    private static boolean grouping(SqlExpr e) {
        if (e instanceof SqlExpr.WindowCall) {
            return false;
        }
        if (SqlAgg.aggregatesSelect(e) || e instanceof SqlExpr.Call c && c.fn() == SqlFn.UNNEST) {
            return true;
        }
        for (SqlExpr c : e.children()) {
            if (grouping(c)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code e} holds an aggregate, a window or an UNNEST: a value of its select's level, not of a row of its
     *  source. */
    private static boolean levelled(SqlExpr e) {
        if (e instanceof SqlExpr.WindowCall || SqlAgg.aggregatesSelect(e)
                || e instanceof SqlExpr.Call c && c.fn() == SqlFn.UNNEST) {
            return true;
        }
        for (SqlExpr c : e.children()) {
            if (levelled(c)) {
                return true;
            }
        }
        return false;
    }

    /** The outer select's reads of the subselect {@code alias}: each column's count, the ones read as a projection of
     *  their own, whether it aggregates or has a window, and whether it reads in a way this pass does not follow. */
    private static final class Reads extends SqlRewriter {
        private final String alias;
        private final java.util.function.Predicate<SqlExpr> queriedBy;
        final Map<String, Integer> count = new HashMap<>();
        /** The subselect's columns read inside an expression the dialect writes as a query of its own. */
        final java.util.Set<String> queried = new java.util.HashSet<>();
        final java.util.Set<String> bare = new java.util.HashSet<>();
        boolean refused;
        boolean levelled;
        /** Whether the outer aggregates or unnests. */
        boolean grouping;
        /** The subselect's columns the outer's windows read (their arguments, partitions, orders, offsets). */
        final java.util.Set<String> windowed = new java.util.HashSet<>();

        Reads(String alias, java.util.function.Predicate<SqlExpr> queriedBy) {
            this.alias = alias;
            this.queriedBy = queriedBy;
        }

        void of(SqlSelect s, List<SqlSelect.Projection> projections) {
            for (SqlSelect.Projection p : projections) {
                if (p.expr() instanceof SqlExpr.Column c && alias.equals(c.table())) {
                    bare.add(c.name());
                }
                read(p.expr());
            }
            if (s.where() != null) {
                read(s.where());
            }
            s.groupBy().forEach(this::read);
            if (s.having() != null) {
                read(s.having());
            }
            if (s.qualify() != null) {
                read(s.qualify());
            }
            s.orderBy().forEach(k -> read(k.expr()));
        }

        /** Whether {@code s} orders by a value of the subselect's level (an aggregate, a window). */
        boolean ordersBy(SqlSelect s, Map<String, SqlExpr> byName) {
            for (SqlSelect.SortKey k : s.orderBy()) {
                Reads keyReads = new Reads(alias, queriedBy);
                keyReads.rewriteExpr(k.expr());
                for (String name : keyReads.count.keySet()) {
                    SqlExpr v = byName.get(name);
                    if (v == null || levelled(v)) {
                        return true;
                    }
                }
            }
            return false;
        }

        private void read(SqlExpr e) {
            levelled |= levelled(e);
            grouping |= grouping(e);
            inWindows(e);
            inQueries(e);
            rewriteExpr(e);
        }

        /** Each of the subselect's columns read inside an expression of {@code e} the dialect writes as a query of its
         *  own, into {@link #queried}: all of that expression's reads, its operands' and theirs. */
        private void inQueries(SqlExpr e) {
            if (queriedBy.test(e)) {
                Reads inside = new Reads(alias, queriedBy);
                inside.rewriteExpr(e);
                queried.addAll(inside.count.keySet());
                return;
            }
            e.children().forEach(this::inQueries);
        }

        /** Each of the subselect's columns a window in {@code e} reads, into {@link #windowed}. */
        private void inWindows(SqlExpr e) {
            if (e instanceof SqlExpr.WindowCall w) {
                Reads inside = new Reads(alias, queriedBy);
                inside.rewriteExpr(w);
                windowed.addAll(inside.count.keySet());
                return;
            }
            e.children().forEach(this::inWindows);
        }

        @Override
        protected SqlExpr expr(SqlExpr e) {
            switch (e) {
                case SqlExpr.Column c -> {
                    if (c.table() == null) {
                        refused = true;
                    } else if (alias.equals(c.table())) {
                        count.merge(c.name(), 1, Integer::sum);
                    }
                }
                case SqlExpr.Star st -> refused = true;
                case SqlExpr.StarExcept st -> refused = true;
                case SqlExpr.ScalarSubquery q -> refused = true;
                case SqlExpr.Exists q -> refused = true;
                case SqlExpr.InSubquery q -> refused = true;
                case SqlExpr.Quantified q -> refused = true;
                case SqlExpr.Lambda l -> refused = true;
                default -> { }
            }
            return e;
        }
    }

    /** Each column of the subselect {@code alias} replaced by the subselect's expression for it. */
    private static final class Substitute extends SqlRewriter {
        private final String alias;
        private final Map<String, SqlExpr> byName;

        Substitute(String alias, Map<String, SqlExpr> byName) {
            this.alias = alias;
            this.byName = byName;
        }

        SqlExpr apply(SqlExpr e) {
            return rewriteExpr(e);
        }

        @Override
        protected SqlExpr expr(SqlExpr e) {
            if (e instanceof SqlExpr.Column c && alias.equals(c.table())) {
                // every read was checked to name one of the subselect's columns (merged)
                return java.util.Objects.requireNonNull(byName.get(c.name()), c.name());
            }
            return e;
        }
    }
}
