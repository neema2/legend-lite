// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlAgg;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;

import java.util.ArrayList;
import java.util.List;

/**
 * VALUE-COLLECTION select builders — a relation consumed as a LIST value
 * (contains/in/makeString tails, the assert idiom
 * {@code $result.values.rows.values}). Pure SQL-IR construction; the
 * Lowerer supplies the lowered relation and the enclosing-scope channel.
 */
public final class ValueCollections {

    private ValueCollections() {
    }

    /** The single-column {@code value} projection a relation-map value
     * read lowers through (both Lowerer map arms — root and collect):
     * cell type = the map node's result type, cell mult = the mapper's
     * per-cell stamp, outer mult ONE (the relation VALUE). */
    static com.legend.compiler.spec.typed.TypedProject valueColumnProject(
            TypedSpec source, TypedLambda ml,
            com.legend.compiler.element.type.Type cellType,
            com.legend.compiler.element.type.Multiplicity colMult) {
        return new com.legend.compiler.spec.typed.TypedProject(source,
                List.of(new com.legend.compiler.spec.typed.TypedFuncCol(
                        "value", ml)),
                new com.legend.compiler.element.type.ExprType(
                        Type.relation(new Type.RelationType(List.of(
                                new Type.RelationType.Column("value",
                                        cellType, colMult)))),
                        com.legend.compiler.element.type
                                .Multiplicity.Bounded.ONE));
    }

    /** The relation-map VALUE-COLLECTION collect (Lowerer's non-root
     * map arm): LIST-aggregate the projected {@code value} column to
     * one list value; a collection mapper flattens one level, and
     * scalar-STAMPED cells re-box as {@code [cell]} so the flatten
     * contract holds (C1). */
    static SqlExpr collectAsList(SqlSelect proj, boolean collMapper,
            boolean scalarCells, String sub) {
        Gathered order = gatheredOrder(proj, sub, "a mapped relation's values gathered into a list");
        SqlExpr cellRead = SqlExpr.Column.of(sub, proj.outputs(), "value");
        SqlExpr collected = scalarCells
                ? new SqlExpr.ArrayLit(List.of(cellRead)) : cellRead;
        SqlSelect agg = SqlSelect.starOf(new SqlSource.Subselect(order.source(), sub, null))
                .withProjections(List.of(new SqlSelect.Projection(
                        new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(
                                collected), false, order.keys()),
                        null,
                        new OutputCol("value",
                                SqlType.Scalar.VARCHAR, true))));
        SqlExpr listed = new SqlExpr.ScalarSubquery(agg);
        return collMapper
                ? SqlExpr.Call.of(SqlFn.LIST_FLATTEN, listed)
                : listed;
    }

    /** {@code SELECT LIST(col)} over {@code rel} — the single-column
     * value collection. */
    static SqlSelect columnList(SqlSelect rel, String col, String sub) {
        Gathered order = gatheredOrder(rel, sub, "a relation's column gathered into a list");
        return SqlSelect.starOf(new SqlSource.Subselect(order.source(), sub, null))
                .withProjections(List.of(new SqlSelect.Projection(
                        new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(
                                SqlExpr.Column.of(sub, rel.outputs(),
                                        col)),
                                false, order.keys()),
                        null,
                        new OutputCol(col, SqlType.Scalar.VARCHAR,
                                true))));
    }

    /**
     * A MULTI-column relation as a ROW-MAJOR value collection: a TAGGED LIST over the relation's CELLS (track L,
     * 2026-10-29; the spelling carrier's text flatten, {@link #rowMajorCellList}, until then). The relation's rows
     * are numbered once ({@code ROW_NUMBER() OVER ()}, the scan's order, as the text flatten aggregated it) and
     * crossed with the column indexes {@code 1..w} (a VALUES table), one row per cell in row-major order: its
     * position {@code (rn - 1) * w + i}, its tag (the channel of the column's kind, {@link MixedEncoding#columnChannel}),
     * its comparable ({@link MixedEncoding#rankedComparableOf}) and every channel's value -- the cell, in its slot,
     * where the column is the channel's, NULL elsewhere. The list's arrays are ordered aggregates over the cells, its
     * positions {@code 1..n}, and it carries the cells as its rows, so a root reads them in order and the list's
     * equality compares channel arrays: lambda-free, every database. Null where a column's kind has no channel (a
     * class; the caller keeps the variant lane).
     */
    public static SqlExpr.@com.legend.base.Nullable TaggedList rowMajorTaggedList(SqlSelect rel, Type.RelationType rt,
            java.util.function.Supplier<String> alias) {
        int w = rt.columns().size();
        List<SqlType.Tagged.Slot> channels = new ArrayList<>();
        List<Integer> channelOf = new ArrayList<>(w);
        var cellOf = SqlExpr.Column.lookup(null, rel.outputs());
        for (Type.Column c : rt.columns()) {
            SqlType.Tagged.Slot ch = MixedEncoding.columnChannel(c.type(),
                    cellOf.apply(c.name()).type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null);
            if (ch == null) {
                return null;
            }
            if (!channels.contains(ch)) {
                channels.add(ch);
            }
            channelOf.add(channels.indexOf(ch));
        }
        // the rows numbered ONCE and DETERMINISTICALLY: the list's arrays are aggregates over the cells, each its
        // own scan of the relation, so the numbering must come out the same on every scan (the L1 audit,
        // 2026-10-29: ROW_NUMBER() OVER () over an unordered scan may not) -- by the relation's own sort keys where
        // it has them, else by the order its source carries where that order can be read outside it (an ordered
        // subselect, Sorts.carriedName), then by every column (equal rows are interchangeable: a relation of no
        // order is read in all-columns order, the closest thing to an arrival order no database promises;
        // register S124). A sorted relation keeps its order.
        String inner = alias.get();
        var innerCell = SqlExpr.Column.lookup(inner, rel.outputs());
        List<SqlSelect.Projection> numbered = new ArrayList<>();
        List<SqlSelect.SortKey> order = new ArrayList<>(carriedOrder(rel, innerCell));
        for (OutputCol oc : rel.outputs()) {
            numbered.add(new SqlSelect.Projection(innerCell.apply(oc.name()), oc.name(), oc));
            order.add(new SqlSelect.SortKey(innerCell.apply(oc.name()), true, null, null));
        }
        OutputCol rnOut = new OutputCol("__rn", SqlType.Scalar.BIGINT, false);
        SqlSelect numberedRel;
        boolean star = rel.projections().isEmpty() || rel.projections().stream().anyMatch(
                pr -> pr.expr() instanceof SqlExpr.Star || pr.expr() instanceof SqlExpr.StarExcept);
        if (!rel.orderBy().isEmpty() && !rel.distinct()) {
            // the relation's own sort keys are in scope inside it: the number is one of its projections; a star
            // frame's projections are spelled out first (one per output, the source's column: the L2 audit,
            // 2026-10-29, a sorted star frame -- a sorted table, a sorted raw grid -- threw here)
            List<SqlSelect.Projection> shown = star ? spelledOut(rel) : rel.projections();
            List<SqlSelect.SortKey> keys = new ArrayList<>(rel.orderBy());
            for (SqlSelect.Projection pr : shown) {
                keys.add(new SqlSelect.SortKey(pr.expr(), true, null, null));
            }
            List<SqlSelect.Projection> own = new ArrayList<>(shown);
            own.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                    new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(), keys, null), "__rn", rnOut));
            List<OutputCol> outs = new ArrayList<>(rel.outputs());
            outs.add(rnOut);
            SqlSelect numberedInside = rel.withProjections(own, outs);
            var nCellInner = SqlExpr.Column.lookup(inner, numberedInside.outputs());
            List<SqlSelect.Projection> pass = new ArrayList<>();
            for (OutputCol oc : numberedInside.outputs()) {
                pass.add(new SqlSelect.Projection(nCellInner.apply(oc.name()), oc.name(), oc));
            }
            numberedRel = SqlSelect.starOf(new SqlSource.Subselect(numberedInside, inner, null)).withProjections(pass);
        } else {
            numbered.add(new SqlSelect.Projection(new SqlExpr.WindowCall(
                    new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()), List.of(), order, null), "__rn", rnOut));
            numberedRel = SqlSelect.starOf(new SqlSource.Subselect(rel, inner, null)).withProjections(numbered);
        }
        // crossed with the column indexes: one row per cell
        String n = alias.get();
        String cAlias = alias.get();
        OutputCol iOut = new OutputCol("__i", SqlType.Scalar.INTEGER, false);
        List<List<SqlExpr>> indexRows = new ArrayList<>(w);
        for (int i = 1; i <= w; i++) {
            indexRows.add(List.of(new SqlExpr.IntLit(i)));
        }
        SqlSource.Values index = new SqlSource.Values(indexRows, List.of("__i"), cAlias, List.of(iOut));
        SqlSource from = new SqlSource.Join(new SqlSource.Subselect(numberedRel, n, null), index,
                SqlSource.Join.Kind.CROSS, null);
        var nCell = SqlExpr.Column.lookup(n, numberedRel.outputs());
        SqlExpr i = SqlExpr.Column.of(cAlias, iOut);
        SqlExpr rn = nCell.apply("__rn");
        SqlExpr pos = SqlExpr.Call.of(SqlFn.PLUS, SqlExpr.Call.of(SqlFn.TIMES,
                SqlExpr.Call.of(SqlFn.MINUS, rn, new SqlExpr.IntLit(1)), new SqlExpr.IntLit(w)), i);
        List<SqlExpr> whens = new ArrayList<>(w);
        List<Type> kinds = new ArrayList<>(w);
        List<SqlExpr> values = new ArrayList<>(w);
        for (int k = 0; k < w; k++) {
            whens.add(SqlExpr.Call.of(SqlFn.EQUAL, i, new SqlExpr.IntLit(k + 1)));
            kinds.add(rt.columns().get(k).type());
            values.add(nCell.apply(rt.columns().get(k).name()));
        }
        SqlSelect cellsRel = cells(from, pos, whens, kinds, values, channelOf, channels);
        return cellsRel == null ? null : overCells(cellsRel, channels, alias.get());
    }

    /**
     * THE CELLS RELATION of a list whose elements are read from {@code from}, one row per element: its position
     * {@code pos}; and, by which of {@code whens} holds for the row (arm {@code k}: the element is of {@code kinds[k]},
     * its value {@code values[k]}, held in channel {@code channelOf[k]}), its tag, its comparable
     * ({@link MixedEncoding#rankedComparableOf}) and every channel's value. Shared by the row-major flatten (an arm
     * per column) and a side bound to its typed rows (an arm per kind: {@code EqOverRows.listOverRows}). Null where
     * a kind has no rank.
     */
    static @com.legend.base.Nullable SqlSelect cells(SqlSource from, SqlExpr pos, List<SqlExpr> whens, List<Type> kinds,
            List<SqlExpr> values, List<Integer> channelOf, List<SqlType.Tagged.Slot> channels) {
        return cells(from, pos, whens, kinds, values, channelOf, channels,
                (kind, value) -> MixedEncoding.rankedComparableOf(kind, null, value));
    }

    /** {@link #cells}, each element's rank by {@code rankOf} (a side bound to its rows ranks a date held as its
     *  text by its instant where it is one: {@code EqOverRows.listOverRows}). */
    static @com.legend.base.Nullable SqlSelect cells(SqlSource from, SqlExpr pos, List<SqlExpr> whens, List<Type> kinds,
            List<SqlExpr> values, List<Integer> channelOf, List<SqlType.Tagged.Slot> channels,
            java.util.function.BiFunction<Type, SqlExpr, SqlExpr> rankOf) {
        int w = whens.size();
        List<SqlExpr.Case.When> tagArms = new ArrayList<>(w);
        List<SqlExpr> ranks = new ArrayList<>(w);
        java.util.Set<Integer> groups = new java.util.HashSet<>();
        for (int k = 0; k < w; k++) {
            tagArms.add(new SqlExpr.Case.When(whens.get(k), new SqlExpr.IntLit(channelOf.get(k) + 1)));
            SqlExpr rank = rankOf.apply(kinds.get(k), values.get(k));
            if (rank == null) {
                return null;
            }
            ranks.add(rank);
            groups.add((int) ((SqlExpr.IntLit) ((SqlExpr.StructLit) rank).fields().get(0).value()).value());
        }
        // one comparison group of numbers or dates: the group's own channel (MixedEncoding.taggedList's rule)
        MixedEncoding.dropUndecidingPrecision(ranks);
        if (groups.size() == 1) {
            int g = groups.iterator().next();
            if (MixedEncoding.oneChannelOrders(ranks, g)) {
                for (int k = 0; k < w; k++) {
                    ranks.set(k, ((SqlExpr.StructLit) ranks.get(k)).fields().get(g == 0 ? 1 : 2).value());
                }
            }
        }
        // the comparable's channels as SCALAR columns of the cells (a struct reaches no cell: H2 has none; the rank
        // struct is built in the comparable's own aggregate, rendered only where a sort reads it)
        boolean struct = ranks.get(0) instanceof SqlExpr.StructLit;
        List<SqlSelect.Projection> cells = new ArrayList<>();
        List<OutputCol> cellOuts = new ArrayList<>();
        OutputCol posOut = new OutputCol(SqlExpr.TaggedList.ROW_POSITION, SqlType.Scalar.BIGINT, false);
        OutputCol tagOut = new OutputCol(SqlExpr.TaggedList.ROW_TAG, SqlType.Scalar.INTEGER, false);
        cells.add(new SqlSelect.Projection(pos, posOut.name(), posOut));
        cells.add(new SqlSelect.Projection(new SqlExpr.Case(tagArms, null, SqlExpr.Reason.CARRIER), tagOut.name(), tagOut));
        cellOuts.add(posOut);
        cellOuts.add(tagOut);
        // the rank's fields as built: g, n, d and s, and p where the dates' precisions differ (O2's D1)
        List<String> rankFields = struct ? ((SqlExpr.StructLit) ranks.get(0)).fields().stream()
                .map(SqlExpr.StructLit.Field::name).toList() : List.of(SqlExpr.TaggedList.ROW_COMPARABLE);
        // the one-group comparable's type is the group's (numbers a DOUBLE, dates a TIMESTAMP), never read off a
        // column's rank, which a partial date leaves NULL (the L1 audit, 2026-10-29)
        List<SqlType> rankTypes = struct
                ? List.<SqlType>of(SqlType.Scalar.INTEGER, SqlType.Scalar.DOUBLE, SqlType.Scalar.TIMESTAMP,
                        SqlType.Scalar.VARCHAR, SqlType.Scalar.BIGINT).subList(0, rankFields.size())
                : List.<SqlType>of(groups.iterator().next() == 0 ? SqlType.Scalar.DOUBLE : SqlType.Scalar.TIMESTAMP);
        for (int f = 0; f < rankFields.size(); f++) {
            List<SqlExpr.Case.When> arms = new ArrayList<>(w);
            for (int k = 0; k < w; k++) {
                SqlExpr field = struct ? ((SqlExpr.StructLit) ranks.get(k)).fields().get(f).value() : ranks.get(k);
                arms.add(new SqlExpr.Case.When(whens.get(k), field));
            }
            String name = struct ? SqlExpr.TaggedList.ROW_COMPARABLE + "_" + rankFields.get(f)
                    : SqlExpr.TaggedList.ROW_COMPARABLE;
            OutputCol out = new OutputCol(name, rankTypes.get(f), true);
            cells.add(new SqlSelect.Projection(new SqlExpr.Cast(new SqlExpr.Case(arms, null, SqlExpr.Reason.CARRIER), rankTypes.get(f), SqlExpr.Reason.CARRIER),
                    name, out));
            cellOuts.add(out);
        }
        for (int j = 0; j < channels.size(); j++) {
            SqlType.Tagged.Slot ch = channels.get(j);
            List<SqlExpr.Case.When> arms = new ArrayList<>();
            for (int k = 0; k < w; k++) {
                if (channelOf.get(k) == j) {
                    arms.add(new SqlExpr.Case.When(whens.get(k), MixedEncoding.columnCell(ch, values.get(k))));
                }
            }
            OutputCol chOut = new OutputCol(SqlExpr.TaggedList.ROW_CHANNEL(j), ch.type(), true);
            // (a channel of date-times written past the microsecond is not narrowed to its slot's SQL type, which
            // holds six digits where a database's plain date-time does: its values keep the type their own statement
            // gave them. Bound for an assert, .123456789 was cut to .123456 and equalled it -- core's
            // AssertBarTest.aDateTimeIsComparedAtEveryDigitItCarries, 2026-11-29)
            Integer digits = MixedEncoding.writtenDigits(ch.kind());
            SqlExpr cell = new SqlExpr.Case(arms, null, SqlExpr.Reason.CARRIER);
            cells.add(new SqlSelect.Projection(digits != null && digits > 6 ? cell
                    : new SqlExpr.Cast(cell, ch.type(), SqlExpr.Reason.CARRIER), chOut.name(), chOut));
            cellOuts.add(chOut);
        }
        return new SqlSelect(cells, false, from, null, List.of(), null, null, List.of(), null, null, cellOuts);
    }

    /**
     * A LIST OVER ITS ROWS from its cells relation (one row per element: {@link SqlExpr.TaggedList#ROW_POSITION}
     * 1..n, {@link SqlExpr.TaggedList#ROW_TAG}, the comparable's scalar columns, each channel's value): every array an
     * ordered aggregate over the cells by position -- the tags, each channel's values, and the comparable (a rank
     * across kinds built as a struct inside its own aggregate, so no struct reaches a cell: H2 has none) -- and the
     * positions {@code 1..n}. The one construction of such a list: the row-major flatten's
     * ({@link #rowMajorTaggedList}), and a sort's over its renumbered cells ({@code TaggedLists.sortRows}).
     */
    static SqlExpr.TaggedList overCells(SqlSelect cellsRel, List<SqlType.Tagged.Slot> channels, String v) {
        var vCell = SqlExpr.Column.lookup(v, cellsRel.outputs());
        java.util.function.Function<SqlExpr, SqlExpr> agg = value -> new SqlExpr.ScalarSubquery(new SqlSelect(
                List.of(new SqlSelect.Projection(new SqlExpr.OrderedListAgg(value,
                        vCell.apply(SqlExpr.TaggedList.ROW_POSITION)), "s", null)),
                false, new SqlSource.Subselect(cellsRel, v, null), null, List.of(), null, null, List.of(), null,
                null, List.of()));
        OutputCol countOut = new OutputCol("__n", SqlType.Scalar.BIGINT, false);
        SqlExpr count = new SqlExpr.ScalarSubquery(new SqlSelect(
                List.of(new SqlSelect.Projection(new SqlAgg.Reducer(SqlAgg.Fn.COUNT, List.of(), false, List.of()),
                        "__n", countOut)),
                false, new SqlSource.Subselect(cellsRel, v, null), null, List.of(), null, null, List.of(), null,
                null, List.of(countOut)));
        SqlExpr positions = SqlExpr.Call.of(SqlFn.RANGE_FN, new SqlExpr.IntLit(1),
                SqlExpr.Call.of(SqlFn.PLUS, count, new SqlExpr.IntLit(1)));
        List<SqlExpr.TaggedList.Channel> listChannels = new ArrayList<>(channels.size());
        for (int j = 0; j < channels.size(); j++) {
            listChannels.add(new SqlExpr.TaggedList.Channel(channels.get(j).kind(), channels.get(j).type(),
                    agg.apply(vCell.apply(SqlExpr.TaggedList.ROW_CHANNEL(j)))));
        }
        // the rank across kinds: its fields the cells' __cmp_<field> columns, in their order
        String rankPrefix = SqlExpr.TaggedList.ROW_COMPARABLE + "_";
        List<SqlExpr.StructLit.Field> fields = new ArrayList<>(5);
        for (OutputCol o : cellsRel.outputs()) {
            if (o.name().startsWith(rankPrefix)) {
                fields.add(new SqlExpr.StructLit.Field(o.name().substring(rankPrefix.length()), vCell.apply(o.name()),
                        o.type()));
            }
        }
        SqlExpr comparable = agg.apply(fields.isEmpty() ? vCell.apply(SqlExpr.TaggedList.ROW_COMPARABLE)
                : new SqlExpr.StructLit(fields));
        return new SqlExpr.TaggedList(positions, agg.apply(vCell.apply(SqlExpr.TaggedList.ROW_TAG)), comparable,
                listChannels, new SqlExpr.ScalarSubquery(cellsRel));
    }

    /** A star frame's projections spelled out: one per output, the source's own column (the frame reads it so). */
    private static List<SqlSelect.Projection> spelledOut(SqlSelect rel) {
        List<SqlSelect.Projection> out = new ArrayList<>(rel.outputs().size());
        for (OutputCol oc : rel.outputs()) {
            SqlExpr.Column c = Fold.sourceColumn(rel.from(), oc.name());
            if (c == null) {
                throw new IllegalStateException("the cells of a sorted relation: its column '" + oc.name()
                        + "' cannot be read from its source " + rel.from().getClass().getSimpleName()
                        + " to number its rows by its own order");
            }
            out.add(new SqlSelect.Projection(c, oc.name(), oc));
        }
        return out;
    }

    /**
     * THE QUERY'S ORDER, CARRIED INTO WHAT GATHERS ITS ROWS (decision 20, the user, 2026-12-07: "Yes on 20"): a list or a
     * text gathered from {@code rel}'s rows (a LIST or a STRING_AGG over it, read as {@code sub}) is ordered by the
     * order the query defines for {@code rel}: its own ORDER BY, lifted over {@code sub} ({@link Render#liftOrder});
     * else the ORDER BY of the subselect a star wrapper reads ({@link #carriedOrder}); else the ordinal its plan
     * defines ({@link SideOrdinal#defined}: a written {@code #TDS}'s rows, a concatenate's operands in turn, a written
     * list's positions), carried as the source's {@code __ord}. A relation whose query defines no order (a store read
     * with no sort) gathers in the database's order, as its rows arrive (S446's kind: an equality over it is refused,
     * decision 19); one whose sort cannot be carried is refused by name, never gathered unordered. Until then the
     * aggregate carried no ORDER BY, and the order the query defined was the database's luck (stable by accident on
     * DuckDB, H2 and Postgres; documented as varying on Trino, ClickHouse, Databricks, BigQuery and Snowflake: the
     * determinism spike, 2026-12-07, its F1, F2 and F4).
     */
    static Gathered gatheredOrder(SqlSelect rel, String sub, String what) {
        Render.Lifted lifted = Render.liftOrder(rel, sub, what);
        if (lifted == null) {
            throw new com.legend.error.NotImplementedException(what + " over a DISTINCT or star select ordered by a"
                    + " key that is not one of its columns");
        }
        if (!lifted.keys().isEmpty()) {
            return new Gathered(lifted.source(), lifted.keys());
        }
        List<SqlSelect.SortKey> carried = carriedOrder(rel, SqlExpr.Column.lookup(sub, rel.outputs()));
        if (!carried.isEmpty()) {
            return new Gathered(rel, carried);
        }
        com.legend.sql.SqlQuery defined = SideOrdinal.defined(rel);
        if (defined != null && defined != rel) {
            return new Gathered(defined, List.of(new SqlSelect.SortKey(
                    SqlExpr.Column.of(sub, defined.outputs(), SideOrdinal.ORD), true, null, null)));
        }
        return new Gathered(rel, List.of());
    }

    /** What gathers a relation's rows reads: its {@code source} (the relation, its sort key or its ordinal beside its
     *  columns) and the {@code keys} the aggregate orders by. */
    record Gathered(com.legend.sql.SqlQuery source, List<SqlSelect.SortKey> keys) {
    }

    /**
     * The order a relation of NO sort keys of its own still carries, read outside it as columns of {@code innerCell}
     * (the subselect the numbering ranges over): a DISTINCT frame's own ORDER BY (the number cannot stand among its
     * projections, which would undo the distinct), and a star frame's ordered SOURCE ({@link Sorts#carriedName}: the
     * name the source shows each key under, as a sort over a sorted subselect carries them). A key that cannot be
     * read outside is refused by name: the order would be dropped silently.
     */
    private static List<SqlSelect.SortKey> carriedOrder(SqlSelect rel,
            java.util.function.Function<String, SqlExpr.Column> innerCell) {
        List<SqlSelect.SortKey> out = new ArrayList<>();
        boolean star = rel.projections().isEmpty() || rel.projections().stream().anyMatch(
                pr -> pr.expr() instanceof SqlExpr.Star || pr.expr() instanceof SqlExpr.StarExcept);
        SqlSelect ordered;
        if (!rel.orderBy().isEmpty() && rel.distinct()) {
            ordered = rel;
        } else if (rel.orderBy().isEmpty() && star && rel.from() instanceof SqlSource.Subselect sub
                && sub.inner() instanceof SqlSelect inside && !inside.orderBy().isEmpty()) {
            ordered = inside;
        } else {
            return out;
        }
        for (SqlSelect.SortKey k : ordered.orderBy()) {
            String name = Sorts.carriedName(ordered, k);
            if (name == null || rel.outputs().stream().noneMatch(oc -> oc.name().equals(name))) {
                throw new com.legend.error.NotImplementedException("the cells of a sorted relation whose sort key "
                        + k.expr() + " cannot be read outside it (no output shows it): its rows cannot be numbered"
                        + " in its order");
            }
            out.add(new SqlSelect.SortKey(innerCell.apply(name), k.ascending(), k.nullOrder(), null));
        }
        return out;
    }

    /** {@code SELECT flatten(LIST([cells...]))} over {@code rel}: a MULTI-column relation as a ROW-MAJOR value
     *  collection on the VARIANT carrier, for a column of a kind no tagged channel holds (a class; the tagged list,
     *  {@link #rowMajorTaggedList}, carries every other). The LITERAL spelling carrier stood here until track L's
     *  L2, 2026-10-29. */
    static SqlSelect rowMajorCellList(SqlSelect rel, Type.RelationType rt,
            String sub) {
        List<SqlExpr> cells = new ArrayList<>();
        var column = SqlExpr.Column.lookup(sub, rel.outputs());
        for (Type.Column c : rt.columns()) {
            cells.add(SqlExpr.Call.of(SqlFn.TO_VARIANT, column.apply(c.name())));
        }
        return SqlSelect.starOf(new SqlSource.Subselect(rel, sub, null))
                .withProjections(List.of(new SqlSelect.Projection(
                        SqlExpr.Call.of(SqlFn.LIST_FLATTEN,
                                new SqlAgg.Reducer(SqlAgg.Fn.LIST, List.of(
                                        new SqlExpr.ArrayLit(cells)),
                                        false, java.util.List.of())),
                        null,
                        new OutputCol("value", SqlType.Scalar.VARCHAR, true))));
    }

    /** Delegates to the canonical reader on the node itself. */
    static @com.legend.base.Nullable String autoMapHop(TypedSpec spec) {
        return com.legend.compiler.spec.typed.TypedMap.singleHopProperty(spec);
    }

    /** The C1 SINGLETON-COLLAPSE predicate — one statement of the rule
     * both collection arms share (D4: it was restated inline in each):
     * a one-element collection whose stamp admits at most one value IS
     * its element; only the CARRIER differs per arm (plain vs the
     * Any-LUB variant wrap). */
    static boolean c1Singleton(TypedCollection tc) {
        return tc.elements().size() == 1 && Stamps.atMostOne(tc);
    }

    // isRowCells (the TDSRow-cells SHAPE-MATCHER) DELETED (TDSNull-is-a-
    // value slice): the fact is CONSTRUCTION-DECLARED now —
    // TypedCollection.rowCells(), set only by the Typer's rowCells()
    // synthesis. Recognizing our own synthesis by shape at consumption
    // was the sniffing disease applied to ourselves; the distinction the
    // roster test carried ($r.values vs a hand-written cell list — engine
    // joinStrings semantics, bare columns, no TDSNull) is the same
    // distinction the declaration carries, minus the accidental-match
    // hole.

    /** The rowCells makeString/joinStrings join: the cells' texts joined
     * by the database ({@code STRING_AGG} over the cells as a list, which
     * skips an empty cell: phase D's D1.3, 2026-11-15), then (start?) and
     * (end?) -- args beyond the collection arrive lowered in order ([sep]
     * or [start, sep, end]). */
    static com.legend.sql.SqlExpr rowCellsJoin(
            java.util.List<com.legend.sql.SqlExpr> cells,
            java.util.List<com.legend.sql.SqlExpr> rest) {
        com.legend.sql.SqlExpr sep = rest.size() == 1 ? rest.get(0)
                : rest.size() == 3 ? rest.get(1) : new com.legend.sql.SqlExpr.StringLit("");
        com.legend.sql.SqlExpr joined = com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.COALESCE,
                new com.legend.sql.SqlExpr.ReduceCollection(com.legend.sql.SqlAgg.Fn.STRING_AGG,
                        new com.legend.sql.SqlExpr.ArrayLit(cells), java.util.List.of(sep)),
                new com.legend.sql.SqlExpr.StringLit(""));
        if (rest.size() == 3) {
            return com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.CONCAT, rest.get(0),
                    com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.CONCAT, joined, rest.get(2)));
        }
        return joined;
    }

    /** A row's cells joined where NO cell is skipped (the editions' {@code makeStringWritingEmpty},
     *  whose every cell has a text): the cells' {@code texts} and the separator one after another, a static
     *  concatenation -- an empty separator, the one-argument {@code makeString}'s, is no part, and one cell alone is
     *  itself -- then (start?) and (end?) as {@link #rowCellsJoin} writes them. No cell at all is that join's own
     *  empty text. (The form the compatibility edge's pass rewrote {@link #rowCellsJoin}'s to until 2026-11-28,
     *  {@code edge.PurePrintForms}, moved here unchanged.) */
    static com.legend.sql.SqlExpr rowCellsInterleaved(
            java.util.List<com.legend.sql.SqlExpr> texts,
            java.util.List<com.legend.sql.SqlExpr> rest) {
        if (texts.isEmpty()) {
            return rowCellsJoin(texts, rest);
        }
        com.legend.sql.SqlExpr given = rest.size() == 1 ? rest.get(0) : rest.size() == 3 ? rest.get(1) : null;
        com.legend.sql.SqlExpr sep = given instanceof com.legend.sql.SqlExpr.StringLit s && s.value().isEmpty()
                ? null : given;
        java.util.List<com.legend.sql.SqlExpr> parts = new java.util.ArrayList<>();
        for (com.legend.sql.SqlExpr text : texts) {
            if (!parts.isEmpty() && sep != null) {
                parts.add(sep);
            }
            parts.add(text);
        }
        com.legend.sql.SqlExpr joined = parts.size() == 1 ? parts.get(0)
                : new com.legend.sql.SqlExpr.Call(com.legend.sql.SqlFn.CONCAT, parts);
        if (rest.size() == 3) {
            return com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.CONCAT, rest.get(0),
                    com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.CONCAT, joined, rest.get(2)));
        }
        return joined;
    }

    static boolean isCollectionMapper(TypedLambda ml) {
        // Collection mapper iff the lowered value is a SQL LIST, which is
        // exactly a TypedCollection body (list_value carrier). A loose
        // declared multiplicity over a non-collection body still lowers to
        // a plain scalar column — wrapping it in UNNEST/flatten is a type
        // error, not a flatten. Casts distribute element-wise over
        // collections (the value stays a LIST) — look through them
        // ($x.values->cast(@StrictDate), calendar DateRange).
        TypedSpec last = ml.body().get(ml.body().size() - 1);
        while (last instanceof TypedCast tc) {
            last = tc.source();
        }
        // a JSON tree read that yields the element/member LIST (the
        // variant lane's list value) is a collection mapper too: pure's
        // $rows.keyValuePairs / $arrays.values flatten
        if (last instanceof com.legend.compiler.spec.typed.TypedJsonAccess ja) {
            return ja.op() == com.legend.compiler.spec.typed.TypedJsonAccess.Op.MEMBERS
                    || ja.op() == com.legend.compiler.spec.typed.TypedJsonAccess.Op.ELEMENTS;
        }
        return last instanceof TypedCollection;
    }
}
