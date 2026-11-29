// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * "THE SAME" OF TWO FORMS, AND THE COMPARING FUNCTIONS AS SENTENCES OVER IT (the clean equality): two sides of one
 * shape, two lists of objects, two maps, the same elements in any order, and {@code in}, {@code contains},
 * {@code indexOf}, {@code isDistinct}, {@code removeDuplicates} over a list of values compared by their forms
 * ({@link EqForm}).
 */
public final class EqSame {

    private EqSame() {
    }

    // the comparing functions the forms answer, by the family name the registry gives a call (builtin.Comparisons)
    static final String IN = "meta::pure::functions::collection::in";

    static final String CONTAINS = "meta::pure::functions::collection::contains";

    static final String INDEX_OF = "meta::pure::functions::collection::indexOf";

    static final String IS_DISTINCT = "meta::pure::functions::collection::isDistinct";

    static final String REMOVE_DUPLICATES = "meta::pure::functions::collection::removeDuplicates";

    static final String DISTINCT = "meta::pure::functions::collection::distinct";

    /** Two sides of one shape, the same where their forms are: one value each, or each a list compared in order. */
    static SqlExpr sameByForm(TypedSpec left, SqlExpr l, TypedSpec right, SqlExpr r,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        boolean many = Stamps.isMany(left);
        return SqlExpr.Call.of(SqlFn.NULL_SAFE_EQUAL,
                many ? EqForm.forms(l, EqForm.stated(l), left.info().type(), keysOf, sqlTypeOf, 0)
                        : EqForm.form(l, left.info().type(), keysOf, sqlTypeOf),
                many ? EqForm.forms(r, EqForm.stated(r), right.info().type(), keysOf, sqlTypeOf, 0)
                        : EqForm.form(r, right.info().type(), keysOf, sqlTypeOf));
    }

    /** {@code ==} of two lists of objects: the same forms in order; a side that holds nothing is the empty list, a
     *  side of one object the list of it. A side an author upcast to Any is the objects it holds
     *  ({@link #objectsUnderAny}). */
    static SqlExpr sameObjectLists(TypedSpec left, SqlExpr l, TypedSpec right, SqlExpr r,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        SqlExpr empty = new SqlExpr.Cast(CanonicalRenderSql.emptyArray(),
                new com.legend.sql.SqlType.Array(com.legend.sql.SqlType.Scalar.VARCHAR), SqlExpr.Reason.OPERATOR);
        SqlExpr ls = PureSql.asList(l, Stamps.isMany(left));
        SqlExpr rs = PureSql.asList(r, Stamps.isMany(right));
        Type lu = objectsUnderAny(left);
        Type ru = objectsUnderAny(right);
        Type lt = lu != null ? lu : left.info().type();
        Type rt = ru != null ? ru : right.info().type();
        return SqlExpr.Call.of(SqlFn.EQUAL,
                SqlExpr.Call.of(SqlFn.COALESCE, EqForm.forms(ls, EqForm.stated(ls), lt, keysOf, sqlTypeOf, 0), empty),
                SqlExpr.Call.of(SqlFn.COALESCE, EqForm.forms(rs, EqForm.stated(rs), rt, keysOf, sqlTypeOf, 0), empty));
    }

    /** The class of the objects {@code side} holds where its author upcast them to Any (a filter over the upcast
     *  keeps them): the type they are compared as. Null for any other side. */
    public static @com.legend.base.Nullable Type objectsUnderAny(TypedSpec side) {
        if (!com.legend.compiler.element.type.PlatformTypes.isAny(side.info().type())) {
            return null;
        }
        TypedSpec at = side;
        while (at instanceof com.legend.compiler.spec.typed.TypedFilter kept) {
            at = kept.source();
        }
        if (at instanceof com.legend.compiler.spec.typed.TypedCollection written && !written.elements().isEmpty()) {
            // (the upcast folded into the written list: its elements' one class)
            Type first = written.elements().get(0).info().type();
            return EqForm.anObject(first) && written.elements().stream().allMatch(e -> e.info().type().equals(first))
                    ? first : null;
        }
        if (!(at instanceof com.legend.compiler.spec.typed.TypedCast up) || up.wire()) {
            return null;
        }
        Type was = up.source().info().type();
        return EqForm.anObject(was) ? was : objectsUnderAny(up.source());
    }

    /** hasSameElements of two sides of containers that have a form: the same forms, in any order, duplicates
     *  counted. A side of one value is the list of it. */
    static SqlExpr sameElementsByForm(TypedSpec left, SqlExpr l, TypedSpec right, SqlExpr r,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, listOfForms(left, l, keysOf, sqlTypeOf),
                listOfForms(right, r, keysOf, sqlTypeOf));
    }

    static SqlExpr listOfForms(TypedSpec side, SqlExpr value,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return Stamps.isMany(side) ? EqForm.forms(value, EqForm.stated(value), side.info().type(), keysOf, sqlTypeOf, 0)
                : new SqlExpr.ArrayLit(List.of(EqForm.form(value, side.info().type(), keysOf, sqlTypeOf)));
    }

    /** THE COMPARING FUNCTIONS OVER FORMS: {@code n} -- in, contains, indexOf, removeDuplicates, distinct or
     *  isDistinct -- over a list of containers that have a form of their own, each a sentence over "the same form".
     *  Null where {@code n} is none of them, or its elements are their own form (the database's comparison is the
     *  rule there). */
    static @com.legend.base.Nullable SqlExpr overForms(com.legend.compiler.spec.typed.TypedNativeCall n,
            java.util.function.Function<TypedSpec, SqlExpr> scalar,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        String callee = com.legend.builtin.Comparisons.name(n.callee().qualifiedName());
        boolean in = IN.equals(callee);
        if (n.args().size() == 2 && (in || CONTAINS.equals(callee)
                || INDEX_OF.equals(callee))) {
            TypedSpec list = n.args().get(in ? 1 : 0);
            TypedSpec sought = n.args().get(in ? 0 : 1);
            if (!EqForm.needsForms(list) || !EqForm.needsForms(sought) || Stamps.isMany(sought)) {
                return null;
            }
            SqlExpr among = listOfForms(list, scalar.apply(list), keysOf, sqlTypeOf);
            SqlExpr its = EqForm.form(scalar.apply(sought), sought.info().type(), keysOf, sqlTypeOf);
            return INDEX_OF.equals(callee)
                    ? SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_POSITION,
                            among, its), new SqlExpr.IntLit(0)), new SqlExpr.IntLit(1))
                    : SqlExpr.Call.of(SqlFn.COALESCE, new SqlExpr.Membership(its, among), new SqlExpr.BoolLit(false));
        }
        boolean distinct = IS_DISTINCT.equals(callee);
        boolean dedup = REMOVE_DUPLICATES.equals(callee)
                || DISTINCT.equals(callee);
        // (the function first: nothing is lowered for a call that is none of these -- the audit of 2026-11-29, H1)
        if (!distinct && !dedup || n.args().size() != 1 || !EqForm.needsForms(n.args().get(0))
                || !Stamps.isMany(n.args().get(0))) {
            return null;
        }
        TypedSpec list = n.args().get(0);
        SqlExpr values = scalar.apply(list);
        SqlExpr forms = EqForm.forms(values, EqForm.stated(values), list.info().type(), keysOf, sqlTypeOf, 0);
        if (distinct) {
            return SqlExpr.Call.of(SqlFn.EQUAL,
                    SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                            SqlExpr.Call.of(SqlFn.LIST_DISTINCT, forms)), new SqlExpr.IntLit(0)),
                    SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH, forms), new SqlExpr.IntLit(0)));
        }
        // the elements whose form is met there first
        String e = EqForm.ELEMENT + "d";
        String i = EqForm.ELEMENT + "i";
        com.legend.sql.SqlType own = EqForm.stated(values) instanceof com.legend.sql.SqlType.Array a ? a.element() : null;
        // (the element's own form where the list states its layout; else the form already made for its position)
        SqlExpr its = own == null ? SqlExpr.Call.of(SqlFn.LIST_GET, forms, SqlExpr.Column.derived(null, i))
                : EqForm.form(SqlExpr.Column.of(null, e, own, true, com.legend.sql.OutputCol.Origin.DERIVED), own,
                        list.info().type(), keysOf, sqlTypeOf, 1);
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, values, new SqlExpr.Lambda(List.of(e, i),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_POSITION, forms, its),
                        SqlExpr.Column.derived(null, i))));
    }

    /** Two maps are the same when their entries are, in any order: each map as the list of its (key, value)
     *  entries, the two lists compared by the "same values in any order" instruction. */
    static SqlExpr sameMaps(SqlExpr left, SqlExpr right) {
        return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, entries(left), entries(right));
    }

    static SqlExpr entries(SqlExpr map) {
        return SqlExpr.Call.of(SqlFn.LIST_ZIP, SqlExpr.Call.of(SqlFn.MAP_KEYS, map),
                SqlExpr.Call.of(SqlFn.MAP_VALUES, map));
    }
}
