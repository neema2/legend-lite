// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * A SIDE BOUND TO ITS ROWS (the clean equality's second carrier: a test's assert binds each side once, as a common
 * table of its typed rows): the value the one rule compares, read from those rows.
 */
public final class EqOverRows {

    private EqOverRows() {
    }

    /** A side typed when the query runs, bound once ({@link #listOverRows}): {@code arrays}, the one row that holds
     *  the list's arrays, to be read as {@code alias} where the comparison stands, and the list over them. */
    record ListOverRows(com.legend.sql.SqlSelect arrays, SqlExpr.TaggedList list) {
    }

    /** A SIDE TYPED WHEN THE QUERY RUNS, BOUND ONCE, AS THE LIST THE PRODUCT COMPARES: {@code rows} (the common
     *  table {@code cte}: {@code __o} the index of each value's kind among the side's slots, {@code __s1, ...} one
     *  column per slot, {@code __rn} its place) as the list of its kinds' channels -- its tags, its comparable and
     *  each channel an ordered aggregate of the rows' cells ({@link ValueCollections#cells}), computed ONCE in one
     *  row read as {@code alias} (a list function's lambda reads a column, never a sub-query). So an assert's side
     *  is the same list a query's is, and one rule compares both. Null where the side states no slots or a kind has
     *  no rank. */
    static @com.legend.base.Nullable ListOverRows listOverRows(String cte, com.legend.sql.SqlQuery rows, String alias) {
        if (!(rows.outputs().get(0).type() instanceof com.legend.sql.SqlType.Tagged carrier)) {
            return null;
        }
        List<com.legend.sql.SqlType.Tagged.Slot> slots = carrier.slots();
        var cell = SqlExpr.Column.lookup(cte, rows.outputs());
        SqlExpr tag = new SqlExpr.Cast(cell.apply(rows.outputs().get(0).name()), com.legend.sql.SqlType.Scalar.INTEGER,
                SqlExpr.Reason.CARRIER);
        List<SqlExpr> whens = new java.util.ArrayList<>(slots.size());
        List<Type> kinds = new java.util.ArrayList<>(slots.size());
        List<SqlExpr> values = new java.util.ArrayList<>(slots.size());
        List<Integer> channelOf = new java.util.ArrayList<>(slots.size());
        int byForm = -1;
        for (int k = 0; k < slots.size(); k++) {
            byForm = MixedEncoding.ANY.equals(slots.get(k).kind()) ? k : byForm;
        }
        for (int k = 0; k < slots.size(); k++) {
            // (the forms' slot is named by no tag: its value rides the rows whose tag names the slot of the values
            // compared by their forms, which stands before it -- that slot's arm answers the tag and the rank)
            whens.add(SqlExpr.Call.of(SqlFn.EQUAL, tag, new SqlExpr.IntLit(
                    MixedEncoding.ANY_FORM.equals(slots.get(k).kind()) ? byForm : k)));
            kinds.add(MixedEncoding.kindType(slots.get(k).kind()));
            values.add(cell.apply(rows.outputs().get(k + 1).name()));
            channelOf.add(k);
        }
        com.legend.sql.SqlSelect cells = ValueCollections.cells(new com.legend.sql.SqlSource.Table(cte, cte,
                rows.outputs(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                cell.apply(rows.outputs().get(rows.outputs().size() - 1).name()), whens, kinds, values, channelOf, slots,
                // (a date typed the abstract Date, held as its text: ranked by its instant where it is one -- a
                // year or a year and month has none; a bound side is compared, never sorted, so the rank orders
                // nothing here)
                (kind, value) -> kind instanceof Type.ClassType ? MixedEncoding.formRank(cell.apply(rows.outputs().get(
                        1 + slots.indexOf(new com.legend.sql.SqlType.Tagged.Slot(MixedEncoding.ANY_FORM,
                                com.legend.sql.SqlType.Scalar.VARCHAR))).name()))
                        : kind != Type.Primitive.DATE ? MixedEncoding.rankedComparableOf(kind, null, value)
                        : new SqlExpr.StructLit(List.of(
                                new SqlExpr.StructLit.Field("g", new SqlExpr.IntLit(1)),
                                new SqlExpr.StructLit.Field("n", new SqlExpr.NullLit(), com.legend.sql.SqlType.Scalar.DOUBLE),
                                new SqlExpr.StructLit.Field("d", SideEqualities.instantOfTextOrNone(value),
                                        com.legend.sql.SqlType.Scalar.TIMESTAMP),
                                new SqlExpr.StructLit.Field("s", new SqlExpr.NullLit(), com.legend.sql.SqlType.Scalar.VARCHAR),
                                new SqlExpr.StructLit.Field("p", new SqlExpr.NullLit(), com.legend.sql.SqlType.Scalar.BIGINT))));
        if (cells == null) {
            return null;
        }
        String c = cte + "c";
        var of = SqlExpr.Column.lookup(c, cells.outputs());
        SqlExpr pos = of.apply(SqlExpr.TaggedList.ROW_POSITION);
        List<com.legend.sql.SqlSelect.Projection> ps = new java.util.ArrayList<>();
        List<com.legend.sql.OutputCol> outs = new java.util.ArrayList<>();
        java.util.function.BiConsumer<String, SqlExpr> array = (name, value) -> {
            SqlExpr listed = new SqlExpr.OrderedListAgg(value, pos);
            com.legend.sql.OutputCol o = new com.legend.sql.OutputCol(name, listed.type()
                    instanceof com.legend.sql.TypeFact.Typed t ? t.type() : new com.legend.sql.SqlType.Array(
                            com.legend.sql.SqlType.Scalar.VARCHAR), true);
            ps.add(new com.legend.sql.SqlSelect.Projection(listed, name, o));
            outs.add(o);
        };
        array.accept("__tags", of.apply(SqlExpr.TaggedList.ROW_TAG));
        // (the rank across kinds: its fields the cells' __cmp_<field> columns, as ValueCollections.overCells reads them)
        String rank = SqlExpr.TaggedList.ROW_COMPARABLE + "_";
        List<SqlExpr.StructLit.Field> fields = new java.util.ArrayList<>(5);
        for (com.legend.sql.OutputCol o : cells.outputs()) {
            if (o.name().startsWith(rank)) {
                fields.add(new SqlExpr.StructLit.Field(o.name().substring(rank.length()), of.apply(o.name()), o.type()));
            }
        }
        array.accept("__cmp", fields.isEmpty() ? of.apply(SqlExpr.TaggedList.ROW_COMPARABLE) : new SqlExpr.StructLit(fields));
        for (int k = 0; k < slots.size(); k++) {
            array.accept("__ch" + k, of.apply(SqlExpr.TaggedList.ROW_CHANNEL(k)));
        }
        com.legend.sql.OutputCol positions = new com.legend.sql.OutputCol("__pos", new com.legend.sql.SqlType.Array(
                com.legend.sql.SqlType.Scalar.BIGINT), false);
        // (the count a statement of its own over the side's rows, as ValueCollections.overCells counts its cells: a
        // database that writes a range as a recursive query -- SQLite -- takes no aggregate of this row inside it)
        com.legend.sql.OutputCol counted = new com.legend.sql.OutputCol("__n", com.legend.sql.SqlType.Scalar.BIGINT, false);
        SqlExpr count = new SqlExpr.ScalarSubquery(new com.legend.sql.SqlSelect(List.of(
                new com.legend.sql.SqlSelect.Projection(new com.legend.sql.SqlAgg.Reducer(com.legend.sql.SqlAgg.Fn.COUNT,
                        List.of(), false, List.of()), "__n", counted)), false, new com.legend.sql.SqlSource.Table(cte,
                cte + "n", rows.outputs(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE), null, List.of(),
                null, null, List.of(), null, null, List.of(counted)));
        ps.add(new com.legend.sql.SqlSelect.Projection(SqlExpr.Call.of(SqlFn.RANGE_FN, new SqlExpr.IntLit(1),
                SqlExpr.Call.of(SqlFn.PLUS, count, new SqlExpr.IntLit(1))), "__pos", positions));
        outs.add(positions);
        com.legend.sql.SqlSelect arrays = new com.legend.sql.SqlSelect(ps, false, new com.legend.sql.SqlSource.Subselect(
                cells, c, null), null, List.of(), null, null, List.of(), null, null, outs);
        var read = SqlExpr.Column.lookup(alias, outs);
        List<SqlExpr.TaggedList.Channel> channels = new java.util.ArrayList<>(slots.size());
        for (int k = 0; k < slots.size(); k++) {
            channels.add(new SqlExpr.TaggedList.Channel(slots.get(k).kind(), slots.get(k).type(), read.apply("__ch" + k)));
        }
        return new ListOverRows(arrays, new SqlExpr.TaggedList(read.apply("__pos"), read.apply("__tags"),
                read.apply("__cmp"), channels));
    }
}
