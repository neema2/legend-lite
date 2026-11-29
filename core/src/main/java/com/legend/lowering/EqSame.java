// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.EqualityFacts;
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
    /** {@code removeDuplicatesBy}: each key's first element. */
    static final String REMOVE_DUPLICATES_BY = "meta::pure::functions::collection::removeDuplicatesBy";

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

    /** One typed leaf of an object: the field path from the object down to it, and its layout's SQL type. */
    record Leaf(List<String> path, com.legend.sql.SqlType type) {
    }

    /** TWO OBJECTS OF ONE KEYED OR KEYLESS CLASS, EACH A RECORD, THE SAME BY THEIR TYPED LEAVES: the class each is,
     *  then each key by its value (a nested keyed object's own leaves), or the identity of a keyless one -- each
     *  pair of leaves the database's own null-safe comparison of two values of one type, no text written. Null
     *  where a leaf has no typed reading (a key that holds many, a JSON value, a slot of another class) or the two
     *  layouts differ: the caller compares the texts of the keys. Restored 2026-11-29 (phase 0 of the plan of that
     *  day): comparing every two objects by the text of their keys doubled the statement of each such comparison
     *  (the worker's measure: 1,220 to 2,400 characters), and the product's SQL may only shrink. */
    static @com.legend.base.Nullable SqlExpr sameByTypedLeaves(SqlExpr e, com.legend.sql.SqlType.Struct es, SqlExpr a,
            com.legend.sql.SqlType.Struct as, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys keys) {
        List<Leaf> eLeaves = new java.util.ArrayList<>();
        List<Leaf> aLeaves = new java.util.ArrayList<>();
        if (!leaves(es, keys, List.of(), eLeaves) || !leaves(as, keys, List.of(), aLeaves)
                || eLeaves.size() != aLeaves.size() || eLeaves.isEmpty()) {
            return null;
        }
        SqlExpr same = null;
        for (int i = 0; i < eLeaves.size(); i++) {
            Leaf el = eLeaves.get(i);
            Leaf al = aLeaves.get(i);
            if (!el.path().equals(al.path()) || !java.util.Objects.equals(leafClass(el.type()), leafClass(al.type()))) {
                return null;
            }
            SqlExpr one = SqlExpr.Call.of(SqlFn.NULL_SAFE_EQUAL, leafOf(e, el), leafOf(a, al));
            same = same == null ? one : SqlExpr.Call.of(SqlFn.AND, same, one);
        }
        return same;
    }

    /** One leaf of {@code object}: the field down its path, cast to its layout's type; an identity behind the guard
     *  that raises where the product does not track it. */
    private static SqlExpr leafOf(SqlExpr object, Leaf leaf) {
        SqlExpr v = object;
        for (String step : leaf.path()) {
            v = new SqlExpr.StructGet(v, step);
        }
        String last = leaf.path().get(leaf.path().size() - 1);
        return last.equals(com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID)
                ? new SqlExpr.Cast(EqForm.identity(((SqlExpr.StructGet) v).source()),
                        com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.JUDGE)
                : new SqlExpr.Cast(v, leaf.type(), SqlExpr.Reason.JUDGE);
    }

    /** The leaves of a record of layout {@code st}, into {@code out} (path-prefixed by {@code at}); false where one
     *  has no typed reading. */
    private static boolean leaves(com.legend.sql.SqlType.Struct st,
            com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys keys, List<String> at, List<Leaf> out) {
        com.legend.sql.SqlType type = SideEqualities.fieldType(st, com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE);
        if (type != null) {
            out.add(new Leaf(append(at, com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE), type));
        }
        if (keys == null) {
            // a keyless class: its identity, tracked where the product tracks it (S111)
            com.legend.sql.SqlType id = SideEqualities.fieldType(st, com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID);
            if (id == null || type == null) {
                return false;
            }
            out.add(new Leaf(append(at, com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID), id));
            return true;
        }
        for (com.legend.compiler.element.EqualityKeys.Key k : keys.keys()) {
            com.legend.sql.SqlType ft = SideEqualities.fieldType(st, k.name());
            if (ft == null || k.many()) {
                return false;
            }
            if (ft instanceof com.legend.sql.SqlType.Struct nested) {
                // a nested keyed object's own leaves; a slot whose class is keyless, polymorphic or Any has none here
                if (k.nested() == null || !leaves(nested, k.nested(), append(at, k.name()), out)) {
                    return false;
                }
            } else if (leafClass(ft) == null) {
                return false;
            } else {
                out.add(new Leaf(append(at, k.name()), ft));
            }
        }
        return true;
    }

    /** The kind a leaf's SQL type holds, or null where it has no typed reading here (a JSON value, a list, a map,
     *  a record). Two leaves compare only where their kinds agree. */
    private static @com.legend.base.Nullable String leafClass(com.legend.sql.SqlType t) {
        return switch (t) {
            case com.legend.sql.SqlType.Decimal d -> "Decimal";
            case com.legend.sql.SqlType.Scalar sc -> switch (sc) {
                case BOOLEAN -> "Boolean";
                case INTEGER, BIGINT, HUGEINT -> "Integer";
                case DOUBLE -> "Float";
                case VARCHAR -> "String";
                case DATE -> "StrictDate";
                case TIMESTAMP -> "DateTime";
                default -> null;
            };
            default -> null;
        };
    }

    private static List<String> append(List<String> at, String step) {
        List<String> path = new java.util.ArrayList<>(at);
        path.add(step);
        return List.copyOf(path);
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
        // removeDuplicatesBy by the element itself is removeDuplicates: legend-pure compares the keys of
        // removeDuplicatesBy by equal, as it does the elements of removeDuplicates (read from its sources,
        // 2026-11-29: pure-equality-definitions) -- a keyed object by its keys, never every field of its record
        boolean byItself = REMOVE_DUPLICATES_BY.equals(callee) && n.args().size() == 2
                && n.args().get(1) instanceof com.legend.compiler.spec.typed.TypedLambda key
                && key.parameters().size() == 1 && key.body().size() == 1
                && key.body().get(0) instanceof com.legend.compiler.spec.typed.TypedVariable itself
                && itself.name().equals(key.parameters().get(0));
        // (the function first: nothing is lowered for a call that is none of these -- the audit of 2026-11-29, H1)
        // (removeDuplicates with the comparing function {a, b | $a == $b} is removeDuplicates: the function is the
        // rule's own equality, so the elements are compared as the one-argument form compares them -- until
        // 2026-11-29 it fell to the plain rule, which compared an object's whole record)
        boolean byEquality = dedup && n.args().size() == 2 && Scalars.isEqualityComparator(n.args().get(1));
        if (!(byItself || byEquality || (distinct || dedup) && n.args().size() == 1)
                || !EqForm.needsForms(n.args().get(0))
                || !Stamps.isMany(n.args().get(0))) {
            return null;
        }
        TypedSpec list = n.args().get(0);
        SqlExpr values = scalar.apply(list);
        SqlExpr forms = EqForm.forms(values, EqForm.stated(values), list.info().type(), keysOf, sqlTypeOf, 0);
        if (distinct) {
            // (the one instruction every dialect writes for "no two the same", over the forms: the product's
            // isDistinct of plain values is the same instruction over the values)
            return SqlExpr.Call.of(SqlFn.ALL_DISTINCT, forms);
        }
        // the elements whose form is met there first
        String e = EqForm.ELEMENT + "d";
        String i = EqForm.ELEMENT + "i";
        com.legend.sql.SqlType own = EqForm.stated(values) instanceof com.legend.sql.SqlType.Array a ? a.element() : null;
        // (the element's own form where the list states its layout; else the form already made for its position)
        SqlExpr its = own == null ? SqlExpr.Call.of(SqlFn.LIST_GET, forms, SqlExpr.Column.derived(null, i))
                : EqForm.elementForm(values, SqlExpr.Column.of(null, e, own, true,
                        com.legend.sql.OutputCol.Origin.DERIVED), own, list.info().type(), keysOf, sqlTypeOf, 1);
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, values, new SqlExpr.Lambda(List.of(e, i),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_POSITION, forms, its),
                        SqlExpr.Column.derived(null, i))));
    }

    /** A MAP'S KEYS ARE COMPARED AS {@code ==} COMPARES (legend-pure: a map's keys by {@code equal} and its hash --
     *  two separate instances of a keyed class with equal keys are ONE key; read from its pinned sources,
     *  2026-11-29, {@code pure-equality-definitions}). The database's map compares a key as the record it is held
     *  as, every field of it, so where a key has a comparable form of its own (an object, a container that holds
     *  one) {@code get} finds the value by the keys' forms -- the LAST entry of that key's, as a later put replaces
     *  an earlier -- and {@code keys} answers each key once, the first met. Null for any other call, and for a map
     *  whose keys are their own form (the database's comparison is the rule there). The map is carried as it was. */
    static @com.legend.base.Nullable SqlExpr overMapKeys(com.legend.compiler.spec.typed.TypedNativeCall n,
            java.util.function.Function<TypedSpec, SqlExpr> scalar,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        boolean get = n.args().size() == 2 && com.legend.model.FunctionId.of(
                com.legend.builtin.Pure.MAP_GET__MAP_1__U_1).equals(n.callee().id());
        boolean keys = n.args().size() == 1 && com.legend.builtin.Pure.AT_COLLECTION_KEYS.contains(n.callee().id());
        if (!get && !keys || !(n.args().get(0).info().type() instanceof Type.GenericType mapOf)
                || !com.legend.compiler.element.type.PlatformTypes.isMapCarrier(mapOf)
                || mapOf.arguments().isEmpty() || !EqForm.hasOwnForm(mapOf.arguments().get(0))) {
            return null;
        }
        Type key = mapOf.arguments().get(0);
        SqlExpr map = scalar.apply(n.args().get(0));
        SqlExpr held = SqlExpr.Call.of(SqlFn.MAP_KEYS, map);
        // (a WRITTEN map's keys are its written entries' firsts, in the order the map holds them: each key's form
        // by its own layout -- one key written at two Decimal scales states no one layout for the keys' list)
        SqlExpr read = map instanceof SqlExpr.Call made && made.fn() == SqlFn.MAP_FROM_ENTRIES
                && made.args().size() == 1 && made.args().get(0) instanceof SqlExpr.ArrayLit entries
                && !entries.elements().isEmpty()
                && entries.elements().stream().allMatch(e -> e instanceof SqlExpr.StructLit)
                ? new SqlExpr.ArrayLit(entries.elements().stream().map(e -> SqlExpr.StructGet.of(e, "first")).toList())
                : held;
        SqlExpr forms = EqForm.forms(read, null, key, keysOf, sqlTypeOf, 0);
        if (keys) {
            return EqForm.firstOfEach(held, forms);
        }
        SqlExpr its = EqForm.form(scalar.apply(n.args().get(1)), n.args().get(1).info().type(), keysOf, sqlTypeOf);
        // (the last entry of the key: its place from the end of the keys, turned about; a key that is not there
        // has no place, and the read past the values answers no value)
        SqlExpr fromTheEnd = SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_POSITION,
                SqlExpr.Call.of(SqlFn.LIST_REVERSE, forms), its), new SqlExpr.IntLit(0));
        return SqlExpr.Call.of(SqlFn.LIST_GET, SqlExpr.Call.of(SqlFn.MAP_VALUES, map),
                SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.PLUS, SqlExpr.Call.of(SqlFn.LIST_LENGTH, forms),
                        new SqlExpr.IntLit(1)), fromTheEnd));
    }

    /** {@code get} of a map whose keys are their own form: the database's lookup. Where the keys' type and the
     *  sought value's are an exact number's and a Float's, which are never equal, no key is found -- the database's
     *  lookup would find 2 among Float keys -- and the map and the value are still evaluated. */
    static SqlExpr mapGet(com.legend.compiler.spec.typed.TypedNativeCall n, List<SqlExpr> args) {
        SqlExpr found = SqlExpr.Call.of(SqlFn.LIST_GET, SqlExpr.Call.of(SqlFn.MAP_EXTRACT, args.get(0), args.get(1)),
                new SqlExpr.IntLit(1));
        Type keys = n.args().get(0).info().type() instanceof Type.GenericType m && !m.arguments().isEmpty()
                ? m.arguments().get(0) : null;
        Type sought = EqForm.held(n.args().get(1)).info().type();
        return keys != null && (EqualityFacts.exactNumber(keys) && sought == Type.Primitive.FLOAT
                || keys == Type.Primitive.FLOAT && EqualityFacts.exactNumber(sought))
                ? new SqlExpr.Case(List.of(new SqlExpr.Case.When(Equalities.neverEqualButEvaluated(SqlExpr.Call.of(
                        SqlFn.LIST_LENGTH, SqlExpr.Call.of(SqlFn.MAP_KEYS, args.get(0))), args.get(1)), found)), null,
                        SqlExpr.Reason.OPERATOR)
                : found;
    }

    /** {@code eq}'s relation of kinds, lite's own: a value is {@code eq} only to one of its own type, so an
     *  Integer, a Float and a Decimal are three types (the user's ruling of 2026-11-29 on {@code eq(1, 1D)}). It is
     *  the product's rule for {@code eq}, stated here; it is no step for a compatibility door, whose own relation
     *  ({@code KindFamilies}' other one) only {@code AsWritten} names. */
    private static final KindFamilies SAME_TYPE = MixedEncoding::family;

    /** {@code eq}: THE SAME TYPE AND THE SAME VALUE (legend-pure's definition, read from its pinned sources,
     *  {@code pure-equality-definitions-2026-11-29}; the user, 2026-11-29, to "eq(1, 1D): Pure says false, lite says
     *  true. I recommend Pure's": "Yes to all decision"). It is {@code ==} but for an Integer beside a Decimal,
     *  which {@code ==} compares by value and {@code eq} never calls the same: false, both sides still evaluated,
     *  where the two types are written; by each value's own type where the types are known only when the query runs
     *  ({@link #SAME_TYPE}). A whole-number literal written against a Decimal VALUE still reads as a
     *  Decimal (the literal rule: {@code eq($x.salary, 50000)}); a Decimal literal's suffix states its type, so it
     *  reads as nothing else, and two literals are the two types they are written as. An object is its identity
     *  under both; two Pairs or Lists built apart are compared by their values (lite holds no identity for a
     *  written value: the register's row). */
    static SqlExpr eq(com.legend.compiler.spec.typed.TypedNativeCall n, List<SqlExpr> args) {
        return ofTwoExactTypes(n.args().get(0), n.args().get(1))
                ? Equalities.neverEqualButEvaluated(args.get(0), args.get(1))
                : Equalities.equal(n, args, SAME_TYPE);
    }

    /** Whether the two sides are an Integer and a Decimal as {@code eq} reads them: two types, never {@code eq}.
     *  The one statement of it: {@link #eq} and a test's {@code assertEq} (which asks {@code eq} then) read it. */
    public static boolean ofTwoExactTypes(TypedSpec left, TypedSpec right) {
        TypedSpec l = EqForm.held(left);
        TypedSpec r = EqForm.held(right);
        Type lt = l.info().type();
        Type rt = r.info().type();
        return EqualityFacts.exactNumber(lt)
                && EqualityFacts.exactNumber(rt)
                && (lt == Type.Primitive.INTEGER) != (rt == Type.Primitive.INTEGER)
                && !readsAsDecimal(lt == Type.Primitive.INTEGER ? l : r, lt == Type.Primitive.INTEGER ? r : l);
    }

    /** Whether {@code whole}, the Integer side, is a literal written against {@code decimal}, a Decimal value that is
     *  no literal itself: the literal rule reads it as a Decimal there. */
    private static boolean readsAsDecimal(TypedSpec whole, TypedSpec decimal) {
        return whole instanceof com.legend.compiler.spec.typed.TypedCInteger
                && !(decimal instanceof com.legend.compiler.spec.typed.TypedCDecimal);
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
