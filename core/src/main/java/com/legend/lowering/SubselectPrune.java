// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlUnion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * DEMAND-DRIVEN SUBSELECT COLUMN PRUNING (engine parity): the engine's
 * isolated subselects enumerate only the columns the outer query consumes
 * (e.g. golden {@code testMappingAssociationToAdvancedJoin.pure:31} —
 * {@code (select FIRMID, LASTNAME from ...)}); ours enumerated the whole
 * schema, which bloats every composite and BREAKS on corpus stores whose
 * model declares columns the physical table never carries
 * ({@code personExtensionTable.NUMBER}, advancedRelationalSetUp.pure:19).
 *
 * <p>CONSERVATIVE by construction: only plain-column projections of a
 * {@link SqlSource.Subselect}'s inner select, or of a common table
 * expression's (by the reads of every alias that reads it, 2026-12-12),
 * are dropped (and, off the engine-text printer, a computed one whose
 * value raises nothing: {@link #prune(SqlQuery, boolean)}), only when the
 * output name is unreferenced under the subselect's alias anywhere in the
 * tree (aliases are globally unique — t0..tN, one counter), and never when
 * the inner select is {@code distinct} / grouped / having / qualified
 * (column sets are semantics there), never when a star reads the alias,
 * never in set-operation branches (positional columns), never a CTE an
 * expression's subquery reads or two WITHs name, and never the ROOT query
 * (executors read root columns by index). A star inside a select survives
 * but where it narrows to the columns read: a qualified star, and (where
 * that drops a column computed below it) a star frame or an unqualified
 * star over one source. At least one projection is kept — an empty
 * SELECT list is not SQL.
 */
public final class SubselectPrune {

    private SubselectPrune() {
    }

    /** Per-alias column reads + star'd aliases + unqualified name reads; and, written by the round's rewrite, the
     *  columns a star narrowing made a subselect's own labels, each label's output by name, by the subselect's alias
     *  ({@link #relabeledReads}). */
    private record Refs(Map<String, Set<String>> cols, Set<String> starred,
                        Set<String> unqualified, boolean computed,
                        @com.legend.base.Nullable String keptUnionFrame,
                        Map<String, Map<String, OutputCol>> relabeled,
                        Map<String, String> cteOf, Map<String, List<OutputCol>> cteKept,
                        Map<String, Integer> cteDefs, Map<String, SqlQuery> cteBody,
                        Set<String> cteInSubquery, int[] subqueryDepth) {
        Refs(boolean computed, @com.legend.base.Nullable String keptUnionFrame) {
            this(new HashMap<>(), new HashSet<>(), new HashSet<>(), computed, keptUnionFrame, new HashMap<>(),
                    new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashSet<>(), new int[1]);
        }

        /** {@code q}'s references collected as an expression's subquery's (EXISTS, IN, a scalar one, a quantified
         *  one): the rewrite does not reach into it, so a CTE it reads keeps every column. */
        void subquery(SqlQuery q) {
            subqueryDepth[0]++;
            try {
                collectQuery(q, this);
            } finally {
                subqueryDepth[0]--;
            }
        }

        void col(@com.legend.base.Nullable String table, String name) {
            if (table == null) {
                unqualified.add(name);
            } else {
                cols.computeIfAbsent(table, k -> new HashSet<>()).add(name);
            }
        }
    }

    static SqlQuery prune(SqlQuery q) {
        return prune(q, false);
    }

    /** {@link #prune(SqlQuery)}, and with {@code computed} an unread COMPUTED projection dropped too where its value is
     *  its operands' alone and evaluating it raises nothing but a refusal of a value the database cannot hold
     *  ({@link SqlExpr#droppableUnread}): a window aggregate a library function
     *  computes beside the one its caller reads (a correlation beside a covariance), a working column no one reads
     *  (2026-11-04, the timeseries SQL's size). Not in legend-engine's text: its column lists are its own. A product
     *  building block the edge's forms call too (the lens audit's item 1, 2026-11-18). */
    public static SqlQuery prune(SqlQuery q, boolean computed) {
        return prune(q, computed, null);
    }

    /** {@link #prune(SqlQuery, boolean)}, a union frame named {@code keptUnionFrame} keeping every column (L10, the lens
     *  audit's L-A.unionAlias, 2026-11-18: legend-engine's SQL lists a user union's projected columns whether read or
     *  not -- its testUnionWithGroupBy golden pins firstName in both arms; the edge's engine shape passes its frame,
     *  the product none). */
    public static SqlQuery prune(SqlQuery q, boolean computed, @com.legend.base.Nullable String keptUnionFrame) {
        // FIXPOINT: dropping a projection can strand references one
        // level deeper (an isolation frame's pruned column was the only
        // reader of a union output — ledger cluster 57), and the
        // reference census is taken once per pass. Terminates: each
        // round strictly removes projections or changes nothing (a
        // round's restamping of a narrowed star's reads, relabeledReads,
        // rides the round that narrowed it; once stamped as its label a
        // read is never restamped).
        for (int round = 0; round < 16; round++) {
            Refs refs = new Refs(computed, keptUnionFrame);
            collectQuery(q, refs);
            mergeCteReads(refs);
            SqlQuery next = relabeledReads(rewriteQuery(q, refs), refs.relabeled());
            if (next.equals(q)) {
                return q;
            }
            q = next;
        }
        return q;
    }

    // ===== reference collection (exhaustive — a new variant must be
    // classified here, same stance as the Lowerer's windowize) =====

    private static void collectQuery(SqlQuery q, Refs r) {
        switch (q) {
            case SqlSelect s -> collectSelect(s, r);
            case SqlUnion u -> u.branches().forEach(b -> collectQuery(b, r));
            case com.legend.sql.SqlWith w -> {
                w.ctes().forEach(c -> {
                    r.cteDefs().merge(c.name(), 1, Integer::sum);
                    r.cteBody().put(c.name(), c.query());
                    collectQuery(c.query(), r);
                });
                collectQuery(w.body(), r);
            }
        }
    }

    private static void collectSelect(SqlSelect s, Refs r) {
        for (SqlSelect.Projection p : s.projections()) {
            // a projection that IS an unqualified star expands its own select's FROM, and only it (2026-12-12, the
            // lean SQL work: counted as a star of every alias in the statement, one `SELECT *` -- a shared
            // relation's filter, a let's frame -- kept every column of every subselect and CTE in it); a star
            // deeper in an expression still stars them all
            if ((p.expr() instanceof SqlExpr.Star st && st.table() == null)
                    || (p.expr() instanceof SqlExpr.StarExcept se && se.table() == null)) {
                starFromAliases(s.from(), r);
            } else {
                collectExpr(p.expr(), r);
            }
        }
        if (s.where() != null) {
            collectExpr(s.where(), r);
        }
        s.groupBy().forEach(g -> collectExpr(g, r));
        if (s.having() != null) {
            collectExpr(s.having(), r);
        }
        if (s.qualify() != null) {
            collectExpr(s.qualify(), r);
        }
        s.orderBy().forEach(k -> collectExpr(k.expr(), r));
        if (!(s.from() instanceof SqlSource.Dual)) {   // scalar SELECT without FROM
            if (s.projections().isEmpty()) {
                // EMPTY projections render as SELECT * — the whole FROM is
                // implicitly consumed (gate catch: a starOf root over a
                // pruned subselect narrowed the typed schema)
                starFromAliases(s.from(), r);
            }
            collectSource(s.from(), r);
        }
    }

    /** Every alias in the FROM tree marked star-consumed. */
    private static void starFromAliases(SqlSource src, Refs r) {
        switch (src) {
            case SqlSource.Dual d -> {
            }
            case SqlSource.Table t -> r.starred().add(t.alias());
            case SqlSource.Cte c -> r.starred().add(c.alias());
            case SqlSource.SourceUrl u -> r.starred().add(u.alias());
            case SqlSource.Subselect sub -> r.starred().add(sub.alias());
            case SqlSource.Values v -> r.starred().add(v.alias());
            case SqlSource.ListElements le -> r.starred().add(le.alias());
            case SqlSource.RawSql raw -> r.starred().add(raw.alias());
            case SqlSource.GridReport g -> r.starred().add(g.alias());
            case SqlSource.Catalog c -> r.starred().add(c.alias());
            case SqlSource.Pivot p -> r.starred().add(p.alias());
            case SqlSource.Join j -> {
                starFromAliases(j.left(), r);
                starFromAliases(j.right(), r);
            }
        }
    }

    private static void collectSource(SqlSource src, Refs r) {
        switch (src) {
            case SqlSource.Dual d -> {
            }
            case SqlSource.Table t -> {
            }
            case SqlSource.Cte c -> {
                r.cteOf().put(c.alias(), c.name());
                if (r.subqueryDepth()[0] > 0) {
                    r.cteInSubquery().add(c.name());
                }
            }
            case SqlSource.SourceUrl u -> {
            }
            case SqlSource.RawSql raw -> {
            }
            case SqlSource.GridReport g -> {
            }
            case SqlSource.Catalog c -> {
            }
            case SqlSource.Subselect sub -> collectQuery(sub.inner(), r);
            case SqlSource.Join j -> {
                if (j.on() != null) {   // CROSS / LATERAL-ON-TRUE joins
                    collectExpr(j.on(), r);
                }
                collectSource(j.left(), r);
                collectSource(j.right(), r);
            }
            case SqlSource.Pivot p -> {
                p.on().forEach(e -> collectExpr(e, r));
                p.in().forEach(e -> collectExpr(e, r));
                p.usings().forEach(u -> collectExpr(u.agg(), r));
                // PIVOT implicitly groups by every remaining source column
                // — the whole source is consumed (gate catch: pruning its
                // subselect dropped a pivot key)
                starFromAliases(p.source(), r);
                collectSource(p.source(), r);
            }
            case SqlSource.Values v ->
                    v.rows().forEach(row -> row.forEach(e -> collectExpr(e, r)));
            case SqlSource.ListElements le -> collectExpr(le.list(), r);
        }
    }

    private static void collectExpr(SqlExpr e, Refs r) {
        switch (e) {
            case SqlExpr.Column c -> r.col(c.table(), c.name());
            case SqlExpr.StoredRead sr -> collectExpr(sr.column(), r);
            case SqlExpr.RowOrder ro -> { }
            case SqlExpr.Membership m -> {
                collectExpr(m.needle(), r);
                collectExpr(m.collection(), r);
                if (m.rows() != null) {
                    collectExpr(m.rows(), r);
                }
            }
            case SqlExpr.ReduceCollection rc -> {
                collectExpr(rc.collection(), r);
                rc.extras().forEach(x -> collectExpr(x, r));
            }
            case SqlExpr.Star st -> {
                if (st.table() != null) {
                    r.starred().add(st.table());
                } else {
                    // a scope-less star expands its OWN select's whole FROM
                    // — without scope tracking, disable pruning globally
                    // for safety by starring a wildcard marker
                    r.starred().add("*");
                }
            }
            case SqlExpr.StarExcept se -> {
                if (se.table() != null) {
                    r.starred().add(se.table());
                } else {
                    r.starred().add("*");
                }
            }
            case SqlExpr.PlanParam v -> {
            }
            case SqlExpr.KeyCell v -> {
            }
            case SqlExpr.Group g -> collectExpr(g.inner(), r);
            case SqlExpr.StringLit v -> {
            }
            case SqlExpr.IntLit v -> {
            }
            case SqlExpr.FloatLit v -> {
            }
            case SqlExpr.DecimalLit v -> {
            }
            case SqlExpr.BoolLit v -> {
            }
            case SqlExpr.NullLit v -> {
            }
            case SqlExpr.DateLit v -> {
            }
            case SqlExpr.TimestampLit v -> {
            }
            case SqlExpr.TimeLit v -> {
            }
            case SqlExpr.FormatLit v -> {
            }
            case SqlExpr.DatePartLit v -> {
            }
            case SqlExpr.JsonKindLit v -> {
            }
            case SqlExpr.TypeNameLit v -> {
            }
            case SqlExpr.OrderedListAgg o -> {
                collectExpr(o.value(), r);
                collectExpr(o.orderBy(), r);
            }
            case SqlExpr.ArrayLit a -> a.elements().forEach(x -> collectExpr(x, r));
            case SqlExpr.StructLit sl ->
                    sl.fields().forEach(f -> collectExpr(f.value(), r));
            case SqlExpr.StructGet g -> collectExpr(g.source(), r);
            case SqlExpr.Call c -> c.args().forEach(x -> collectExpr(x, r));
            case SqlExpr.Case cs -> {
                cs.whens().forEach(w -> {
                    collectExpr(w.condition(), r);
                    collectExpr(w.then(), r);
                });
                if (cs.otherwise() != null) {
                    collectExpr(cs.otherwise(), r);
                }
            }
            case SqlExpr.Exists ex -> r.subquery(ex.subquery());
            case SqlExpr.ScalarSubquery sq -> r.subquery(sq.subquery());
            case SqlExpr.InSubquery i -> {
                collectExpr(i.value(), r);
                r.subquery(i.subquery());
            }
            case SqlExpr.Quantified q -> {
                collectExpr(q.value(), r);
                r.subquery(q.subquery());
            }
            case SqlExpr.CheckedDefects cd -> cd.children().forEach(c -> collectExpr(c, r));
            case SqlExpr.CheckedChildValue cv -> collectExpr(cv.envelope(), r);
            case SqlExpr.CheckedOne co -> collectExpr(co.list(), r);
            case SqlExpr.CompactList cl -> collectExpr(cl.list(), r);
            case SqlExpr.Tagged tg -> tg.children().forEach(x -> collectExpr(x, r));
            case SqlExpr.RaiseText rt -> rt.operands().forEach(x -> collectExpr(x, r));
            case SqlExpr.TaggedList tl -> tl.children().forEach(x -> collectExpr(x, r));
            case SqlExpr.JsonObject jo -> jo.kv().forEach(x -> collectExpr(x, r));
            case SqlExpr.JsonArray ja0 -> ja0.elements().forEach(x -> collectExpr(x, r));
            case SqlExpr.JsonArrayAgg ja -> {
                collectExpr(ja.value(), r);
                // order keys are LIVE column refs — invisible keys let the
                // prune drop/re-alias their sources (dangling ORDER BY)
                ja.orderKeys().forEach(k -> collectExpr(k.expr(), r));
            }
            case SqlExpr.WindowCall w -> {
                w.fn().args().forEach(x -> collectExpr(x, r));
                if (w.fn() instanceof SqlAgg.Reducer red) {
                    red.orderBy().forEach(k -> collectExpr(k.expr(), r));
                }
                w.partitionBy().forEach(x -> collectExpr(x, r));
                w.orderBy().forEach(k -> collectExpr(k.expr(), r));
            }
            case SqlExpr.Lambda l -> collectExpr(l.body(), r);
            case SqlExpr.Cast c -> collectExpr(c.value(), r);
            case SqlExpr.FoldCall f -> {
                collectExpr(f.source(), r);
                collectExpr(f.lambda(), r);
                collectExpr(f.init(), r);
            }
            case SqlAgg.Reducer red -> {
                red.args().forEach(x -> collectExpr(x, r));
                red.orderBy().forEach(k -> collectExpr(k.expr(), r));
            }
        }
    }

    // ===== rewrite =====

    private static SqlQuery rewriteQuery(SqlQuery q, Refs r) {
        return switch (q) {
            case SqlSelect s -> rewriteSelect(s, r);
            case SqlUnion u -> new SqlUnion(
                    u.branches().stream().map(b -> rewriteQuery(b, r)).toList(),
                    u.all(), u.outputs());
            case com.legend.sql.SqlWith w -> {
                // each CTE in its order (one reads only those before it, except in a recursive WITH), its unread
                // projections dropped as a subselect's are, then the WITH's body over the CTEs as kept
                List<com.legend.sql.SqlWith.Cte> ctes = new ArrayList<>(w.ctes().size());
                for (com.legend.sql.SqlWith.Cte c : w.ctes()) {
                    SqlQuery inner = rewriteQuery(c.query(), r);
                    // (a name two WITHs define is not pruned: its readers are told apart by scope, which the census
                    // does not track; nor one an expression's subquery reads, which the rewrite does not reach: the
                    // corpus's testExistsAsNullWithSubType, an EXISTS over a CTE, read a column the CTE relabeled)
                    if (!w.recursive() && inner instanceof SqlSelect sel
                            && r.cteDefs().getOrDefault(c.name(), 0) == 1 && !r.cteInSubquery().contains(c.name())) {
                        SqlSelect pruned = pruneProjections(sel, cteKey(c.name()), r);
                        if (pruned != sel) {
                            r.cteKept().put(c.name(), pruned.outputs());
                            // a column a star narrowing relabeled is read under each reader's alias
                            Map<String, OutputCol> labels = r.relabeled().remove(cteKey(c.name()));
                            if (labels != null) {
                                r.cteOf().forEach((alias, name) -> {
                                    if (name.equals(c.name())) {
                                        r.relabeled().computeIfAbsent(alias, k -> new HashMap<>()).putAll(labels);
                                    }
                                });
                            }
                        }
                        inner = pruned;
                    }
                    ctes.add(inner == c.query() ? c : new com.legend.sql.SqlWith.Cte(c.name(), inner, c.materialized()));
                }
                yield w.with(ctes, rewriteQuery(w.body(), r));
            }
        };
    }

    /**
     * A COMMON TABLE EXPRESSION'S UNREAD COLUMNS (2026-12-12, the lean SQL work): a CTE -- a relation the lowering
     * writes once for its several reads (SharedRelations) -- prunes as a subselect does, by the reads of every alias
     * that reads it, merged under its own key ({@link #cteKey}); a star over any of them keeps it whole. A working
     * column a library function computes beside the one its caller reads, never read again, is still compiled by
     * Snowflake, as every column is: the documents' pairs trade kept two such columns in one CTE, and compiled in 25 s
     * with them, 6 s without (measured 2026-12-12).
     */
    private static void mergeCteReads(Refs r) {
        r.cteOf().forEach((alias, name) -> {
            String key = cteKey(name);
            r.cols().computeIfAbsent(key, k -> new HashSet<>()).addAll(r.cols().getOrDefault(alias, Set.of()));
            if (r.starred().contains(alias)) {
                r.starred().add(key);
            }
        });
    }

    /** A CTE's key in the census: no alias's spelling (aliases are t0..tN). */
    private static String cteKey(String name) {
        return "cte " + name;
    }

    /**
     * A STAR FRAME NARROWED (2026-12-12, the lean SQL work): {@code SELECT * FROM src WHERE ...} -- a select with no
     * projections, over one aliased source whose every column it passes on under the column's own name -- read under
     * {@code alias} for some of those columns only, becomes {@code SELECT src.c AS c ...} of the columns read, as a
     * qualified star narrows ({@link #pruneProjections}); the next round prunes {@code src} to them. A let's filter
     * ({@code SELECT * FROM __let3 WHERE z IS NOT NULL}) otherwise keeps every working column of the let below it.
     * Every column read, the star stays.
     */
    private static SqlSelect narrowedStarFrame(SqlSelect sel, String alias, Refs r) {
        String tbl = soleAlias(sel.from());
        SqlSource src = sel.from();
        if (tbl == null || src instanceof SqlSource.Pivot || src.outputs().isEmpty()
                || src.outputs().size() != sel.outputs().size()
                || sel.distinct() || !sel.groupBy().isEmpty() || sel.having() != null || sel.qualify() != null
                || r.starred().contains("*") || r.starred().contains(alias)) {
            return sel;
        }
        Set<String> used = r.cols().getOrDefault(alias, Set.of());
        List<SqlSelect.Projection> kept = new ArrayList<>();
        Map<String, OutputCol> labels = new HashMap<>();
        for (int i = 0; i < src.outputs().size(); i++) {
            OutputCol oc = src.outputs().get(i);
            OutputCol slot = sel.outputs().get(i);
            if (!slot.name().equals(oc.name())) {
                return sel;   // not a passthrough: its columns are named otherwise than its source's
            }
            if (used.contains(oc.name()) || r.unqualified().contains(oc.name())) {
                SqlSelect.Projection label = new SqlSelect.Projection(SqlExpr.Column.of(tbl, oc), oc.name(), slot);
                kept.add(label);
                OutputCol labelled = java.util.Objects.requireNonNull(label.out(),
                        "a narrowed column's projection carries its slot");
                if (labelled.origin() != slot.origin()) {
                    labels.put(oc.name(), labelled);
                }
            }
        }
        if (kept.size() == src.outputs().size() || !dropsComputed(src, used, r)) {
            return sel;
        }
        if (kept.isEmpty()) {
            // an empty SELECT list is not SQL -- keep the first column
            OutputCol first = src.outputs().get(0);
            kept.add(new SqlSelect.Projection(SqlExpr.Column.of(tbl, first), first.name(), sel.outputs().get(0)));
        }
        if (!labels.isEmpty()) {
            r.relabeled().computeIfAbsent(alias, k -> new HashMap<>()).putAll(labels);
        }
        return sel.withProjections(kept);
    }

    /** Whether a column of {@code src} that is not read ({@code used}, nor unqualified) is computed in it or below it:
     *  narrowing a star over {@code src} lets the next round drop that computation. */
    private static boolean dropsComputed(SqlSource src, Set<String> used, Refs r) {
        for (OutputCol oc : src.outputs()) {
            if (!used.contains(oc.name()) && !r.unqualified().contains(oc.name()) && computedBelow(src, oc.name(), r, 0)) {
                return true;
            }
        }
        return false;
    }

    /** Whether the column {@code name} of {@code src} is computed -- a projection that is no column read -- in the
     *  subselect or CTE {@code src} is, or below it through its stars and column reads. */
    private static boolean computedBelow(SqlSource src, String name, Refs r, int depth) {
        SqlQuery q = switch (src) {
            case SqlSource.Subselect s -> s.inner();
            case SqlSource.Cte c -> r.cteBody().get(c.name());
            default -> null;
        };
        if (depth > 64 || !(q instanceof SqlSelect s)) {
            return false;
        }
        if (s.projections().isEmpty()) {
            return soleAlias(s.from()) != null && computedBelow(s.from(), name, r, depth + 1);
        }
        for (SqlSelect.Projection p : s.projections()) {
            if (p.expr() instanceof SqlExpr.Star st) {
                SqlSource from = st.table() != null ? findSource(s.from(), st.table())
                        : soleAlias(s.from()) != null ? s.from() : null;
                if (from != null && from.outputs().stream().anyMatch(o -> o.name().equals(name))
                        && computedBelow(from, name, r, depth + 1)) {
                    return true;
                }
                continue;
            }
            String out = p.alias() != null ? p.alias() : p.expr() instanceof SqlExpr.Column c ? c.name() : null;
            if (name.equals(out)) {
                if (p.expr() instanceof SqlExpr.Column c) {
                    SqlSource from = c.table() != null ? findSource(s.from(), c.table()) : null;
                    return from != null && computedBelow(from, c.name(), r, depth + 1);
                }
                return true;
            }
        }
        return false;
    }

    /** The alias of a FROM that is one aliased source (an unqualified star over it is that source's star), or null for
     *  a join (whose star is several sources') and a source with no alias of its own. */
    private static @com.legend.base.Nullable String soleAlias(SqlSource from) {
        return switch (from) {
            case SqlSource.Join j -> null;
            case SqlSource.Dual d -> null;
            default -> from.alias();
        };
    }

    private static SqlSelect rewriteSelect(SqlSelect s, Refs r) {
        if (s.from() instanceof SqlSource.Dual) {
            return s;
        }
        SqlSource from = rewriteSource(s.from(), r);
        return from == s.from() ? s : s.withFrom(from);
    }

    private static SqlSource rewriteSource(SqlSource src, Refs r) {
        return switch (src) {
            case SqlSource.Dual d -> d;
            case SqlSource.Table t -> t;
            case SqlSource.Cte c -> {
                // a reader of a pruned CTE delivers the CTE's columns as kept: a column a star narrowing relabeled is
                // the CTE's own label now, spelled as the label is (a reader's own list kept the stored spelling, which
                // a database that folds a bare name refused: the corpus's testExistsAsNullWithSubType on H2)
                List<OutputCol> kept = r.cteKept().get(c.name());
                yield kept == null ? c : new SqlSource.Cte(c.name(), c.alias(), kept);
            }
            case SqlSource.SourceUrl u -> u;
            case SqlSource.RawSql raw -> raw;   // carried text: a leaf
            case SqlSource.GridReport g -> g;   // a leaf
            case SqlSource.Catalog c -> c;   // a leaf
            case SqlSource.Subselect sub -> {
                SqlQuery inner = rewriteQuery(sub.inner(), r);
                if (inner instanceof SqlSelect sel) {
                    SqlSelect pruned = pruneProjections(sel, sub.alias(), r);
                    yield pruned == sel && inner == sub.inner() ? sub
                            : new SqlSource.Subselect(pruned, sub.alias(), sub.frameName());
                }
                // set-operation inner (ledger cluster 57): arms are
                // POSITIONAL, so pruning happens by position from the
                // union's own output names — never per-arm (that would
                // desynchronise the branches)
                if (inner instanceof SqlUnion u) {
                    SqlSource.Subselect pu = pruneUnion(u, sub, r);
                    if (pu != null) {
                        yield pu;
                    }
                }
                yield inner == sub.inner() ? sub
                        : new SqlSource.Subselect(inner, sub.alias(), sub.frameName());
            }
            case SqlSource.Join j -> {
                SqlSource left = rewriteSource(j.left(), r);
                SqlSource right = rewriteSource(j.right(), r);
                yield left == j.left() && right == j.right() ? j
                        : new SqlSource.Join(left, right, j.kind(), j.on());
            }
            case SqlSource.Pivot p -> {
                SqlSource inner = rewriteSource(p.source(), r);
                yield inner == p.source() ? p
                        : new SqlSource.Pivot(inner, p.on(), p.in(), p.named(), p.usings(),
                                p.alias(), p.outputs());
            }
            case SqlSource.Values v -> v;
            case SqlSource.ListElements le -> le;
        };
    }

    /** UNION inner: positions unreferenced under the subselect's alias
     * dropped from EVERY branch and from the union's outputs — a
     * position drops regardless of expression kind (an arm slot may be
     * {@code NULL AS ID_1}; the per-arm plain-Column rule would
     * desynchronise the arms). Null when not prunable: a starred alias,
     * a nested set-op / distinct / grouped / having / qualified branch,
     * an arity mismatch, or nothing to drop. At least one position is
     * kept. */
    private static SqlSource.@com.legend.base.Nullable Subselect pruneUnion(
            SqlUnion u, SqlSource.Subselect sub, Refs r) {
        // a DEDUPLICATING union (UNION, not UNION ALL) keeps every column: its rows are distinct over all of them, so a
        // column dropped could merge two of its rows (L10, 2026-11-18: until then only legend-engine's union frame name
        // kept a TDS distinct's union whole -- the product's rule now, whatever the frame)
        if (!u.all()) {
            return null;
        }
        // the style's kept union frame (legend-engine's: its user unions list their projected columns, read or not)
        if (r.keptUnionFrame() != null && r.keptUnionFrame().equals(sub.frameName())) {
            return null;
        }
        if (r.starred().contains("*") || r.starred().contains(sub.alias())
                || u.outputs().isEmpty()) {
            return null;
        }
        int n = u.outputs().size();
        if (!unionArmsPrunable(u, n)) {
            return null;
        }
        Set<String> used = r.cols().getOrDefault(sub.alias(), Set.of());
        List<Integer> keep = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            if (used.contains(u.outputs().get(i).name())
                    || r.unqualified().contains(u.outputs().get(i).name())) {
                keep.add(i);
            }
        }
        if (keep.isEmpty() || keep.size() == n) {
            return null;
        }
        return new SqlSource.Subselect(pruneUnionByPosition(u, keep, n),
                sub.alias(), sub.frameName());
    }

    /** Every (transitive) arm is a plain same-arity SqlSelect — nested
     * set-ops share the positional schema, so they prune recursively. */
    private static boolean unionArmsPrunable(SqlUnion u, int n) {
        for (SqlQuery b : u.branches()) {
            if (b instanceof SqlUnion nu) {
                if (nu.outputs().size() != n || !unionArmsPrunable(nu, n)) {
                    return false;
                }
            } else if (!(b instanceof SqlSelect bs) || bs.distinct()
                    || !bs.groupBy().isEmpty() || bs.having() != null
                    || bs.qualify() != null
                    // an arm that aggregates with no keys is one row only while
                    // it keeps an aggregate: pruned to its constants, it is a
                    // row per row read
                    || Fold.aggregatesWithoutKeys(bs)
                    || bs.projections().size() != n) {
                return false;
            }
        }
        return true;
    }

    private static SqlUnion pruneUnionByPosition(SqlUnion u,
            List<Integer> keep, int n) {
        List<SqlQuery> nb = new ArrayList<>();
        for (SqlQuery b : u.branches()) {
            if (b instanceof SqlUnion nu) {
                nb.add(pruneUnionByPosition(nu, keep, n));
                continue;
            }
            SqlSelect bs = (SqlSelect) b;
            // outputs-from-projections: kept projections carry their
            // slots — the pruned branch's outputs rebuild themselves
            List<SqlSelect.Projection> ps = new ArrayList<>();
            for (int i : keep) {
                ps.add(bs.projections().get(i));
            }
            nb.add(bs.withProjections(ps));
        }
        List<OutputCol> uo = new ArrayList<>();
        for (int i : keep) {
            uo.add(u.outputs().get(i));
        }
        return new SqlUnion(nb, u.all(), uo);
    }

    /** The inner select of an aliased subselect, plain-column projections
     * unreferenced under the alias dropped. */
    private static SqlSelect pruneProjections(SqlSelect sel, String alias,
            Refs r) {
        if (sel.projections().isEmpty()) {
            return narrowedStarFrame(sel, alias, r);
        }
        if (sel.distinct()
                || !sel.groupBy().isEmpty() || sel.having() != null
                || sel.qualify() != null
                || r.starred().contains("*") || r.starred().contains(alias)) {
            return sel;
        }
        Set<String> used = r.cols().getOrDefault(alias, Set.of());
        List<SqlSelect.Projection> kept = new ArrayList<>();
        boolean narrowed = false;
        // a select with a plain aggregate is one group: its rows are its aggregates', so none of its columns goes
        boolean grouping = sel.projections().stream().anyMatch(p -> SqlAgg.aggregatesSelect(p.expr()));
        for (SqlSelect.Projection p : sel.projections()) {
            // STAR NARROWING (batch 77): a QUALIFIED star `X.*` inside this
            // aliased subselect expands to the starred source's outputs
            // the outer reads under the alias. The join-emission frame
            // `SELECT t7.*, t13.c AS …` over a navigation hop otherwise
            // stars every mapped property of the hop's union; the engine
            // projects a hop's join keys only (unionalias_1 = ID_0, ID_1),
            // and a starred alias blocks the positional union prune. The
            // expanded columns carry the source's own slots; the next
            // fixpoint round prunes the union.
            // (a source alias is visible ONLY inside its own select, so
            // this projection is the alias's one star reader — the census
            // entry it made in `starred` is its own)
            // A column the star passed under the store's own spelling (a
            // PHYSICAL output) is now this select's own label, an explicit
            // projection's (DERIVED: SqlSelect.Projection), so each read of it
            // under this subselect's alias is stamped as the label is
            // (relabeledReads).
            // (an unqualified star over one source narrows as its qualified star does, where that drops a column
            // computed below it: a list of the columns kept is longer text than the star, and pays only so)
            String starOf = p.expr() instanceof SqlExpr.Star st
                    ? (st.table() != null ? st.table()
                            : soleAlias(sel.from()) != null && dropsComputed(sel.from(), used, r) ? soleAlias(sel.from())
                            : null)
                    : null;
            if (starOf != null) {
                String tbl = starOf;
                SqlSource src = findSource(sel.from(), tbl);
                if (src != null && !(src instanceof SqlSource.Pivot)
                        && !src.outputs().isEmpty()) {
                    for (OutputCol oc : src.outputs()) {
                        if (used.contains(oc.name())
                                || r.unqualified().contains(oc.name())) {
                            SqlSelect.Projection label = new SqlSelect.Projection(
                                    SqlExpr.Column.of(tbl, oc), oc.name(), oc);
                            kept.add(label);
                            OutputCol labelled = java.util.Objects.requireNonNull(label.out(),
                                    "a narrowed column's projection carries its slot");
                            if (labelled.origin() != oc.origin()) {
                                r.relabeled().computeIfAbsent(alias, k -> new HashMap<>())
                                        .put(oc.name(), labelled);
                            }
                        }
                    }
                    narrowed = true;
                    continue;
                }
            }
            String out = p.alias() != null ? p.alias()
                    : p.expr() instanceof SqlExpr.Column c ? c.name() : null;
            boolean droppable = p.expr() instanceof SqlExpr.Column
                    // (a date past the database's years is a refusal of a value nobody reads here: SqlExpr.droppableUnread)
                    || (r.computed() && !grouping && SqlExpr.droppableUnread(p.expr()));
            if (!droppable || out == null
                    || used.contains(out) || r.unqualified().contains(out)) {
                kept.add(p);
            }
        }
        if (!narrowed && kept.size() == sel.projections().size()) {
            return sel;
        }
        if (kept.isEmpty()) {
            // an empty SELECT list is not SQL — keep the first projection
            kept.add(sel.projections().get(0));
        }
        // outputs-from-projections: kept projections carry their slots
        return sel.withProjections(kept);
    }

    /**
     * {@code q} with each read of a column a star narrowing relabeled ({@link #pruneProjections}) stamped with the
     * label's origin through the stamped door, the read's own type kept (2026-12-12: a read on an outer join's padded
     * side is nullable where the label is not): the read was stamped from the star's outputs, a stored column's
     * PHYSICAL spelling, and the column it reads is now the subselect's own label. A dialect that folds a store's bare
     * names spells the two apart -- a read folded, the label as declared: a column declared bare in upper case read on
     * Postgres ({@code "t1".sym} under {@code AS "SYM"}, "column t1.sym does not exist"), one declared bare in lower case
     * on Snowflake ({@code "t1"."SYM"} under {@code AS "sym"}, "invalid identifier"). Aliases are unique in the statement
     * (the census's premise), so a read qualified by the subselect's alias reads that subselect.
     */
    private static SqlQuery relabeledReads(SqlQuery q, Map<String, Map<String, OutputCol>> relabeled) {
        if (relabeled.isEmpty()) {
            return q;
        }
        return new com.legend.sql.SqlRewriter() {
            @Override
            protected SqlExpr expr(SqlExpr e) {
                if (e instanceof SqlExpr.Column c && c.table() != null) {
                    Map<String, OutputCol> labels = relabeled.get(c.table());
                    OutputCol label = labels == null ? null : labels.get(c.name());
                    if (label != null && label.origin() != c.origin()) {
                        return switch (c.type()) {
                            case com.legend.sql.TypeFact.Typed t ->
                                    SqlExpr.Column.of(c.table(), c.name(), t.type(), t.nullable(), label.origin());
                            case com.legend.sql.TypeFact.Unknown u when label.origin() == OutputCol.Origin.DERIVED ->
                                    SqlExpr.Column.derived(c.table(), c.name());
                            case com.legend.sql.TypeFact.Unknown u -> throw new IllegalStateException(
                                    "a narrowed star's label " + c.name() + " is " + label.origin() + ", not DERIVED");
                            case com.legend.sql.TypeFact.Bottom b -> throw new IllegalStateException(
                                    "a column read typed bottom: " + c);
                            case com.legend.sql.TypeFact.Raises r -> throw new IllegalStateException(
                                    "a column read typed as raising: " + c);
                        };
                    }
                }
                return e;
            }
        }.rewrite(q);
    }

    /** The FROM-tree source bound to {@code alias}, or null. */
    private static @com.legend.base.Nullable SqlSource findSource(
            SqlSource src, String alias) {
        return switch (src) {
            case SqlSource.Join j -> {
                SqlSource l = findSource(j.left(), alias);
                yield l != null ? l : findSource(j.right(), alias);
            }
            case SqlSource.Dual d -> null;
            default -> alias.equals(src.alias()) ? src : null;
        };
    }
}
