// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;

import java.util.ArrayList;
import java.util.List;

/**
 * A grid side's row ordinal: its rows' order as one more output column, {@link #ORD}, computed where the plan defines
 * that order, so a judge that reads the side through other selects (the database judge's verdict statement, its sides
 * as CTEs) numbers the rows by it, never by their arrival there. A database need not keep a derived table's or a CTE's
 * order through the selects that read it (measured 2026-10-20: MariaDB and Trino return a sorted CTE, and a literal's
 * UNION ALL, in another order, so the verdict's positional zip of assertTdsEquivalent paired the wrong rows: channel
 * B's reduce and pivot tests).
 *
 * <ul>
 *   <li>A literal's rows (a VALUES source): its row index, a literal column of each row.</li>
 *   <li>A list literal's elements (a select of one {@code UNNEST(<list literal>)}): the list's elements with their
 *       places ({@link SqlSource.ListElements}, {@link #unnestedList}).</li>
 *   <li>A sorted select: {@code ROW_NUMBER() OVER (ORDER BY <its own sort expressions>)} among its own projections;
 *       a sorted DISTINCT select (the ordinal would count among its distinct columns) over its outputs, outside it,
 *       where its keys are outputs.</li>
 *   <li>A select that keeps its source's rows in order (no sort, no grouping, no DISTINCT, one source) over a source
 *       whose order is defined: the source's ordinal, passed through.</li>
 *   <li>Any other: its rows as the database returns them ({@code ROW_NUMBER() OVER ()}), the order the host judge
 *       reads it in: among a select's own projections, outside only a DISTINCT select or a union.</li>
 * </ul>
 *
 * <p>Numbered inside the side, never by a select wrapped around it where its own select can carry the ordinal: H2
 * re-parses a derived table's text for each plan it weighs, and a wrapper per grid side took the corpus's
 * columnValueDifferenceTest from 2,164 MB to 3,593 MB of heap in H2's database pass, the pass from under its 4 GB to
 * out of it (an OutOfMemoryError in H2's tokenizer, measured 2026-10-21).
 *
 * <p>Public since step 9's S10 (2026-11-30): its ordinal column and {@link #defined} are read by the test runner's host
 * side batch ({@code testplan.HostSideBatch}, the lowering's until then); the rest stays the lowering's.
 */
public final class SideOrdinal {

    /** The ordinal's column. */
    public static final String ORD = "__ord";

    private static final OutputCol ORD_OUT = new OutputCol(ORD, SqlType.Scalar.BIGINT, false);

    private SideOrdinal() {
    }

    /** {@code q} with its rows' ordinal as its last output. */
    public static SqlQuery withOrdinal(SqlQuery q) {
        SqlQuery defined = defined(q);
        if (defined != null) {
            return defined;
        }
        // an unsorted select numbers its rows as it returns them in itself (a sorted one's window would number them
        // before its sort)
        SqlQuery inside = q instanceof SqlSelect s && !s.distinct() && s.orderBy().isEmpty() ? numberedInside(s) : null;
        return inside != null ? inside : numbered(q, List.of());
    }

    /** {@code q} with the ordinal its plan defines, or null where it defines none. */
    public static @com.legend.base.Nullable SqlQuery defined(SqlQuery q) {
        if (q.outputs().stream().anyMatch(o -> o.name().equals(ORD))) {
            // numbered already (a side's plan its reader numbered): its ordinal kept, never a second one beside it (the
            // audit of 3f2fe452's fixes: H2 refuses the duplicate column)
            return q;
        }
        if (q instanceof com.legend.sql.SqlUnion u && u.all()) {
            return branchOrder(u);
        }
        if (!(q instanceof SqlSelect s)) {
            return null;
        }
        if (!s.orderBy().isEmpty()) {
            // a key that is a window's answer takes no place in another window's order: numbered outside, as a DISTINCT
            // select is (it would count the ordinal among its distinct columns), by its keys where they are outputs
            // (a grouped or AGGREGATING select's window would read a column its aggregate consumed: numbered outside
            // too -- the audit of 3f2fe452, a metamodel's documents gathered into one JSON array, "must be in the GROUP
            // BY list" on H2 and DuckDB)
            boolean grouped = !s.groupBy().isEmpty() || s.having() != null
                    || s.projections().stream().anyMatch(p -> aggregates(p.expr()));
            if (!s.distinct() && !grouped && s.orderBy().stream().noneMatch(k -> windowed(windowKey(s, k)))) {
                return numberedInside(s);
            }
            List<SqlSelect.SortKey> keys = outputKeys(s);
            return keys == null ? null : numbered(s, keys);
        }
        if (s.distinct() || !s.groupBy().isEmpty() || s.having() != null || s.limit() != null
                || s.offset() != null || s.projections().stream().anyMatch(p -> aggregates(p.expr()))) {
            // a grouped, limited or AGGREGATING select (SELECT SUM(x) FROM ..., no GROUP BY: one row of all of its
            // source's) does not keep its source's rows: no ordinal of its source's passes through it (2026-11-06,
            // H2's corpus: the union's ordinal written beside a SUM, "must be in the GROUP BY list")
            return null;
        }
        SqlQuery listed = unnestedList(s);
        if (listed != null) {
            return listed;
        }
        String alias;
        SqlSource from;
        if (s.from() instanceof SqlSource.Values v) {
            alias = v.alias();
            from = indexed(v);
        } else if (s.from() instanceof SqlSource.Subselect sub && defined(sub.inner()) instanceof SqlQuery inner) {
            alias = sub.alias();
            from = new SqlSource.Subselect(inner, sub.alias(), sub.frameName());
        } else {
            return null;
        }
        SqlExpr ord = SqlExpr.Column.of(alias, ORD_OUT);
        if (s.projections().isEmpty()) {
            // a star frame reads its source's outputs, the ordinal among them (no clause here orders, groups or limits)
            return new SqlSelect(List.of(), false, from, s.where(), List.of(), null, s.qualify(), List.of(), null, null,
                    from.outputs());
        }
        SqlSelect over = s.withFrom(from);
        // a star over the source is spelled as the source's own columns (SELECT t.*, 1 AS c: t's columns, then c):
        // over the numbered source a star would read the ordinal too, in the middle of the outputs -- a second column
        // of the name beside the one written last (2026-11-06, H2's corpus: "Duplicate column name __ord"), or, read
        // in place, an ordinal that is not the last output, which every reader of a numbered side reads by position
        // (CanonicalRenderSql; a union's branches lined up by position: the final audit, 2026-11-06)
        List<SqlSelect.Projection> ps = new ArrayList<>(s.projections().size() + 1);
        for (SqlSelect.Projection p : s.projections()) {
            List<String> except = p.expr() instanceof SqlExpr.Star st && (st.table() == null || st.table().equals(alias))
                    ? List.of()
                    : p.expr() instanceof SqlExpr.StarExcept se && (se.table() == null || se.table().equals(alias))
                            ? se.except() : null;
            if (except == null) {
                ps.add(p);
                continue;
            }
            for (OutputCol o : s.from().outputs()) {
                if (!except.contains(o.name()) && !ORD.equals(o.name())) {
                    ps.add(new SqlSelect.Projection(SqlExpr.Column.of(alias, o), o.name(), o));
                }
            }
        }
        ps.add(new SqlSelect.Projection(ord, ORD, ORD_OUT));
        return over.withProjections(ps);
    }

    /**
     * {@code q}'s rows in their branches' order where it is a UNION ALL -- directly, or under selects that keep their
     * source's rows in order -- for a side the HOST judge reads (2026-11-06, the final audit: f5693a95 numbered such a
     * union by branch for the database judge alone, and the host read the same side in arrival order, so under BOTH
     * the two could disagree): {@code SELECT o.<outputs> FROM (<q with its ordinal>) o ORDER BY o.__ord}, the ordinal
     * the database judge numbers by ({@link #defined}). {@code q} itself where it holds no such union, or where the
     * union's order is not defined (a branch that carries no ordinal: the database judge's order is the database's
     * there too).
     */
    public static SqlQuery inBranchOrder(SqlQuery q) {
        if (!unionUnderPassThrough(q)
                || q.outputs().stream().anyMatch(o -> ORD.equals(o.name()) || BRANCH.equals(o.name()))) {
            // no union, or a side that already carries an ordinal (numbered where its plan defined one)
            return q;
        }
        SqlQuery numbered = defined(q);
        if (numbered == null) {
            return q;
        }
        List<SqlSelect.Projection> ps = new ArrayList<>(q.outputs().size());
        for (OutputCol o : q.outputs()) {
            ps.add(new SqlSelect.Projection(SqlExpr.Column.of("__bo", o), o.name(), o));
        }
        return new SqlSelect(ps, false, new SqlSource.Subselect(numbered, "__bo", null), null, List.of(), null, null,
                List.of(new SqlSelect.SortKey(SqlExpr.Column.of("__bo", ORD_OUT), true, null, null)), null, null,
                q.outputs());
    }

    /** Whether {@code e} aggregates its select's rows (a reducer or an ordered list aggregate outside a window). */
    private static boolean aggregates(SqlExpr e) {
        if (e instanceof SqlExpr.WindowCall) {
            return false;
        }
        return e instanceof com.legend.sql.SqlAgg.Reducer || e instanceof SqlExpr.OrderedListAgg
                || e instanceof SqlExpr.JsonArrayAgg || e.children().stream().anyMatch(SideOrdinal::aggregates);
    }

    /** Whether {@code q} is a UNION ALL, or a select that keeps its one derived source's rows in order over one. */
    private static boolean unionUnderPassThrough(SqlQuery q) {
        if (q instanceof com.legend.sql.SqlUnion u) {
            return u.all();
        }
        return q instanceof SqlSelect s && !s.distinct() && s.orderBy().isEmpty() && s.groupBy().isEmpty()
                && s.having() == null && s.limit() == null && s.offset() == null
                && s.projections().stream().noneMatch(p -> aggregates(p.expr()))
                && s.from() instanceof SqlSource.Subselect sub && unionUnderPassThrough(sub.inner());
    }

    /** The branch's index in a {@link #branchOrder} union. */
    private static final String BRANCH = "__ob";

    /**
     * A UNION ALL's rows in their BRANCHES' order (2026-11-06, PCT's filter::testFilterInstance on BigQuery): a union
     * is a concatenate -- of a list's elements (a literal list of instances, an element a branch), of two collections
     * -- whose order Pure defines, the left branch's rows before the right's, each branch's in its own order. Numbered
     * by its arrival ({@code ROW_NUMBER() OVER ()}) the order was the database's: BigQuery numbered a two-instance
     * list's branches in written order on every run measured but promises none, so the test passed or failed with the
     * run. Each branch carries its index and its own ordinal (the one its plan defines, else its rows' order within
     * it); the union is numbered by the two. Null where a branch can carry neither (a DISTINCT, grouped or limited
     * branch with no ordinal its plan defines): the union keeps the database's order, as before.
     */
    private static @com.legend.base.Nullable SqlQuery branchOrder(com.legend.sql.SqlUnion u) {
        OutputCol branchOut = new OutputCol(BRANCH, SqlType.Scalar.BIGINT, false);
        List<SqlQuery> branches = new ArrayList<>(u.branches().size());
        for (int i = 0; i < u.branches().size(); i++) {
            SqlQuery b = u.branches().get(i);
            SqlQuery own = defined(b);
            if (own == null && b instanceof SqlSelect bs && !bs.distinct() && bs.orderBy().isEmpty()
                    && bs.groupBy().isEmpty() && bs.having() == null && bs.limit() == null && bs.offset() == null) {
                own = numberedInside(bs);
            }
            if (own instanceof SqlSelect star && star.projections().isEmpty() && star.from().alias() != null
                    && !(star.from() instanceof SqlSource.Join)) {
                // a star frame (a list's elements with their places, unnestedList): its own columns, spelled, so the
                // branch's index can stand beside them (the landing audit of C3: a union of unnests kept its order)
                List<SqlSelect.Projection> spelled = new ArrayList<>();
                for (OutputCol o : star.outputs()) {
                    spelled.add(new SqlSelect.Projection(SqlExpr.Column.of(star.from().alias(), o), o.name(), o));
                }
                own = star.withProjections(spelled);
            }
            if (!(own instanceof SqlSelect os) || os.projections().isEmpty()) {
                return null;
            }
            List<SqlSelect.Projection> ps = new ArrayList<>(os.projections());
            ps.add(new SqlSelect.Projection(new SqlExpr.IntLit(i), BRANCH, branchOut));
            branches.add(os.withProjections(ps));
        }
        List<OutputCol> inner = new ArrayList<>(u.outputs());
        inner.add(ORD_OUT);
        inner.add(branchOut);
        com.legend.sql.SqlUnion numbered = new com.legend.sql.SqlUnion(branches, true, inner);
        List<SqlSelect.Projection> ps = new ArrayList<>(u.outputs().size() + 1);
        for (OutputCol o : u.outputs()) {
            ps.add(new SqlSelect.Projection(SqlExpr.Column.of("__o", o), o.name(), o));
        }
        List<SqlSelect.SortKey> keys = List.of(
                new SqlSelect.SortKey(SqlExpr.Column.of("__o", branchOut), true, null, null),
                new SqlSelect.SortKey(SqlExpr.Column.of("__o", ORD_OUT), true, null, null));
        ps.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(), keys, null), ORD, ORD_OUT));
        List<OutputCol> outs = new ArrayList<>(u.outputs());
        outs.add(ORD_OUT);
        return new SqlSelect(ps, false, new SqlSource.Subselect(numbered, "__o", null), null, List.of(), null, null,
                List.of(), null, null, outs);
    }

    /** The alias of an unnested list's elements, as {@link #unnestedList} writes them. */
    private static final String LISTED = "__lv";

    /**
     * A list literal's elements in their places (2026-12-10, the heavy-failures program's C3): a select of one row
     * whose one value is {@code UNNEST(<list literal>)} -- PCT's zip tests' {@code [^Pair(...), ...]} -- read from the list's elements
     * with their places ({@link SqlSource.ListElements}), its ordinal the element's place. Numbered by its arrival
     * ({@code ROW_NUMBER() OVER ()}) the order was the database's: MariaDB writes the unnest as a UNION ALL of one-row
     * selects and its window's filesort rotated them, so the zip tests failed on about half the runs (measured: 2 of 4).
     * A compacted list's places are counted in the list as written and its NULL elements filtered after, so its places
     * may have gaps: a reader orders by them (a reader that took a place for an index would see the gap). Null for any
     * other select: a list that is no typed, non-empty literal (a computed list keeps its unnest), or a select that
     * filters, groups, reads a source or holds more than the unnest.
     */
    private static @com.legend.base.Nullable SqlQuery unnestedList(SqlSelect s) {
        if (!(s.from() instanceof SqlSource.Dual) || s.where() != null || s.qualify() != null
                || s.projections().size() != 1 || s.outputs().size() != 1
                || !SqlExpr.expandsRows(s.projections().get(0).expr())
                || !(s.projections().get(0).expr() instanceof SqlExpr.Call c) || c.args().size() != 1) {
            return null;
        }
        SqlExpr list = c.args().get(0) instanceof SqlExpr.CompactList cl ? cl.list() : c.args().get(0);
        if (!(list instanceof SqlExpr.ArrayLit al) || al.elements().isEmpty()
                || !(list.type() instanceof com.legend.sql.TypeFact.Typed t) || !(t.type() instanceof SqlType.Array)) {
            // a list literal only (#179's round on b9afc1e1): a computed list -- sorted, mapped, filtered -- is a list
            // function some dialects write only through the passes that place a lone unnest (H2's carrier strategies:
            // "LIST_SORT reached a dialect without a list encoding"), so it keeps its unnest, numbered by arrival (a
            // shape the record lists); a NULL, untyped or empty list has no rows to order, and DuckDB's table UNNEST
            // refuses NULL ("UNNEST requires a single list as input", measured)
            return null;
        }
        OutputCol out = s.outputs().get(0);
        SqlSource.ListElements elements = new SqlSource.ListElements(list, LISTED, out, ORD_OUT);
        // a compacted list is its elements less its NULL ones, each keeping its place among the list's (the order is
        // the list's; a reader numbers by the place): a filter of rows, which every dialect writes, where a list
        // compacted in an expression is not every dialect's (H2 writes no list filter, measured). A list literal of
        // written values holds no NULL, so its compaction drops none (a fact fixed by the literal, the fold rule): no
        // filter.
        boolean compacted = c.args().get(0) instanceof SqlExpr.CompactList
                && !(list instanceof SqlExpr.ArrayLit a && a.elements().stream().allMatch(SideOrdinal::literal));
        SqlExpr present = compacted ? new SqlExpr.Call(com.legend.sql.SqlFn.IS_NOT_NULL,
                List.of(SqlExpr.Column.of(LISTED, out))) : null;
        // a star frame: the source's own columns, the element and then its place, in that order
        return new SqlSelect(List.of(), false, elements, present, List.of(), null, null, List.of(), null, null,
                List.of(out, ORD_OUT));
    }

    /** Whether {@code e} is a literal that is never NULL: a written value, or a struct whose every field is one or a
     *  NULL of its declared type (a struct is never NULL itself). */
    private static boolean literal(SqlExpr e) {
        return switch (e) {
            case SqlExpr.StructLit st -> st.fields().stream().allMatch(f -> literal(f.value())
                    || f.value() instanceof SqlExpr.NullLit && f.declared() != null);
            case SqlExpr.StringLit x -> true;
            case SqlExpr.IntLit x -> true;
            case SqlExpr.FloatLit x -> true;
            case SqlExpr.DecimalLit x -> true;
            case SqlExpr.BoolLit x -> true;
            case SqlExpr.DateLit x -> true;
            case SqlExpr.TimestampLit x -> true;
            case SqlExpr.TimeLit x -> true;
            default -> false;
        };
    }

    /** A literal's rows, each with its index. */
    private static SqlSource.Values indexed(SqlSource.Values v) {
        List<List<SqlExpr>> rows = new ArrayList<>(v.rows().size());
        for (int r = 0; r < v.rows().size(); r++) {
            List<SqlExpr> row = new ArrayList<>(v.rows().get(r));
            row.add(new SqlExpr.IntLit(r + 1));
            rows.add(row);
        }
        List<String> columns = new ArrayList<>(v.columns());
        columns.add(ORD);
        List<OutputCol> outs = new ArrayList<>(v.outputs());
        outs.add(ORD_OUT);
        return new SqlSource.Values(rows, columns, v.alias(), outs);
    }

    /** The sort keys of {@code s} as its output columns (read from outside it), or null where one is not an output. */
    private static @com.legend.base.Nullable List<SqlSelect.SortKey> outputKeys(SqlSelect s) {
        List<SqlSelect.SortKey> keys = new ArrayList<>(s.orderBy().size());
        for (SqlSelect.SortKey k : s.orderBy()) {
            String name = outputOf(s, k);
            if (name == null) {
                return null;
            }
            OutputCol out = s.outputs().stream().filter(o -> o.name().equals(name)).findFirst().orElseThrow();
            keys.add(new SqlSelect.SortKey(SqlExpr.Column.of("__o", out), k.ascending(), k.nullOrder(), null));
        }
        return keys;
    }

    /** The output of {@code s} a sort key orders by: the output it names, or the output whose expression it is (a
     *  star frame's outputs are its source's columns, by name). */
    private static @com.legend.base.Nullable String outputOf(SqlSelect s, SqlSelect.SortKey k) {
        if (k.outputName() != null && s.outputs().stream().anyMatch(o -> o.name().equals(k.outputName()))) {
            return k.outputName();
        }
        if (s.projections().isEmpty()) {
            return k.expr() instanceof SqlExpr.Column c
                    && s.outputs().stream().anyMatch(o -> o.name().equals(c.name())) ? c.name() : null;
        }
        for (SqlSelect.Projection p : s.projections()) {
            if (p.alias() != null && p.expr().equals(k.expr())) {
                return p.alias();
            }
        }
        return null;
    }

    /** {@code s} with {@code ROW_NUMBER() OVER (ORDER BY <its own sort keys>) AS __ord} among its projections (an
     *  unsorted select's {@code OVER ()}): a star frame's star qualified by each source it reads (MySQL and MariaDB take
     *  no bare star beside a column); null where a source has no alias to qualify it by. */
    private static @com.legend.base.Nullable SqlQuery numberedInside(SqlSelect s) {
        List<SqlSelect.SortKey> keys = new ArrayList<>(s.orderBy().size());
        for (SqlSelect.SortKey k : s.orderBy()) {
            keys.add(new SqlSelect.SortKey(windowKey(s, k), k.ascending(), k.nullOrder(), null));
        }
        List<SqlSelect.Projection> ps = new ArrayList<>();
        if (s.projections().isEmpty()) {
            List<String> aliases = new ArrayList<>();
            if (!sourceAliases(s.from(), aliases)) {
                return null;
            }
            for (String a : aliases) {
                ps.add(new SqlSelect.Projection(new SqlExpr.Star(a), null, null));
            }
        } else {
            ps.addAll(s.projections());
        }
        ps.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(), keys, null), ORD, ORD_OUT));
        return s.withProjections(ps);
    }

    /** A sort key of {@code s} as a window's order: a key that names one of the select's own outputs (its output name,
     *  or a bare column of that name) is that output's expression, since a window's ORDER BY takes no select-list alias
     *  (H2 refuses one: "Column not found"; the select's own ORDER BY resolves it, measured 2026-11-03 on the corpus's
     *  testFilterProjectBooleanInFilter). Any other key as written. */
    private static SqlExpr windowKey(SqlSelect s, SqlSelect.SortKey k) {
        String named = k.outputName() != null ? k.outputName()
                : k.expr() instanceof SqlExpr.Column c && c.table() == null ? c.name() : null;
        if (named != null) {
            for (SqlSelect.Projection p : s.projections()) {
                if (named.equals(p.alias())) {
                    return p.expr();
                }
            }
        }
        return k.expr();
    }

    /** Whether {@code e} holds a window function. */
    private static boolean windowed(SqlExpr e) {
        return e instanceof SqlExpr.WindowCall || e.children().stream().anyMatch(SideOrdinal::windowed);
    }

    /** The aliases a star over {@code from} reads, left to right; false where one has none. */
    private static boolean sourceAliases(SqlSource from, List<String> out) {
        return switch (from) {
            case SqlSource.Join j -> sourceAliases(j.left(), out) && sourceAliases(j.right(), out);
            case SqlSource.Table t -> t.alias() != null && out.add(t.alias());
            case SqlSource.Subselect sub -> sub.alias() != null && out.add(sub.alias());
            case SqlSource.Values v -> v.alias() != null && out.add(v.alias());
            default -> false;
        };
    }

    /** {@code SELECT __o.*, ROW_NUMBER() OVER (ORDER BY keys) AS __ord FROM (q) __o}. */
    private static SqlQuery numbered(SqlQuery q, List<SqlSelect.SortKey> keys) {
        List<SqlSelect.Projection> ps = new ArrayList<>();
        for (OutputCol o : q.outputs()) {
            ps.add(new SqlSelect.Projection(SqlExpr.Column.of("__o", o), o.name(), o));
        }
        ps.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(), keys, null), ORD, ORD_OUT));
        List<OutputCol> outs = new ArrayList<>(q.outputs());
        outs.add(ORD_OUT);
        return new SqlSelect(ps, false, new SqlSource.Subselect(q, "__o", null), null, List.of(), null, null,
                List.of(), null, null, outs);
    }
}
