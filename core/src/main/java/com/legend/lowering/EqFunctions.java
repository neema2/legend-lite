// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * THE COMPARING FUNCTIONS, EACH A SENTENCE OVER "THE SAME ELEMENT" (the clean equality, step 1: single values;
 * {@code docs/records/edition-homework/step-6b/CLEAN-EQUALITY-DESIGN-2026-11-28.md}; the user, 2026-11-28: "build/port
 * the comparison rules from scratch in a clean set of classes"). What is here first is what the old rules refused: a
 * value typed only when the query runs ({@code Any}, {@code Number}, the abstract {@code Date}) met by
 * {@code isDistinct}, {@code contains}, {@code in} and {@code indexOf}. Two elements are the same when their kinds
 * can be equal (an Integer and a Decimal are one family, a Float another) and their values are; nothing here is told
 * which door asked.
 */
public final class EqFunctions {

    private EqFunctions() {
    }

    /** The element a lambda over a list ranges over. */
    private static final String ELEMENT = "_eqe";

    // the comparing functions the forms answer, by the family name the registry gives a call (builtin.Comparisons)
    private static final String IN = "meta::pure::functions::collection::in";
    private static final String CONTAINS = "meta::pure::functions::collection::contains";
    private static final String INDEX_OF = "meta::pure::functions::collection::indexOf";
    private static final String IS_DISTINCT = "meta::pure::functions::collection::isDistinct";
    private static final String REMOVE_DUPLICATES = "meta::pure::functions::collection::removeDuplicates";
    private static final String DISTINCT = "meta::pure::functions::collection::distinct";

    /** {@code isDistinct} of a list whose elements carry their kinds: removing duplicates leaves every element. */
    static SqlExpr isDistinct(SqlExpr.TaggedList list, int depth) {
        SqlExpr.TaggedList kept = TaggedLists.dedup(list, depth,
                (p, q) -> TaggedLists.sameElement(list, p, q, KindFamilies.EXACT_TOGETHER));
        return SqlExpr.Call.of(SqlFn.EQUAL, TaggedLists.size(kept), TaggedLists.size(list));
    }

    /** The 0-based place of the first element of a list whose elements carry their kinds that is the same as
     *  {@code needle}; -1 where none is. */
    static SqlExpr indexOf(SqlExpr.TaggedList list, TypedSpec needleSpec, SqlExpr needle) {
        SqlExpr at = SqlExpr.Column.derived(null, ELEMENT);
        SqlExpr first = SqlExpr.Call.of(SqlFn.LIST_GET, SqlExpr.Call.of(SqlFn.LIST_FILTER, list.positions(),
                new SqlExpr.Lambda(List.of(ELEMENT), sameAt(list, at, needleSpec, needle))), new SqlExpr.IntLit(1));
        return SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.COALESCE,
                SqlExpr.Call.of(SqlFn.LIST_POSITION, list.positions(), first), new SqlExpr.IntLit(0)),
                new SqlExpr.IntLit(1));
    }

    /** A VALUE TYPED WHEN THE QUERY RUNS SOUGHT IN A LIST OF ONE KIND ({@code [1, 2.0]->max()->in([2.0])}): whether
     *  some element of the list is the same as it -- the value is of that kind and equal ({@link
     *  TaggedLists#sameElement}); a list of one the SQL writes as its one value is compared with it. Until
     *  2026-11-29 only a mixed LIST had a membership: the value met the renderer and was refused. */
    static SqlExpr taggedAmong(SqlExpr.Tagged needle, String kind, SqlExpr list, KindFamilies families) {
        if (!Equalities.aList(list)) {
            return TaggedLists.sameElement(needle, kind, list, MixedEncoding.kindType(kind), families);
        }
        SqlExpr same = TaggedLists.sameElement(needle, kind, SqlExpr.Column.derived(null, ELEMENT),
                MixedEncoding.kindType(kind), families);
        return SqlExpr.Call.of(SqlFn.GREATER, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                SqlExpr.Call.of(SqlFn.LIST_FILTER, list, new SqlExpr.Lambda(List.of(ELEMENT), same))),
                new SqlExpr.IntLit(0)), new SqlExpr.IntLit(0));
    }

    /** The 0-based place in a list of one kind of the first element that is the same as a value typed when the
     *  query runs ({@link #taggedAmong}); -1 where none is. */
    static SqlExpr taggedPlaceIn(SqlExpr.Tagged needle, String kind, SqlExpr list, KindFamilies families) {
        String i = ELEMENT + "i";
        SqlExpr places = SqlExpr.Call.of(SqlFn.RANGE_FN, new SqlExpr.IntLit(1), SqlExpr.Call.of(SqlFn.PLUS,
                SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH, list), new SqlExpr.IntLit(0)),
                new SqlExpr.IntLit(1)));
        SqlExpr same = TaggedLists.sameElement(needle, kind, SqlExpr.Call.of(SqlFn.LIST_GET, list,
                SqlExpr.Column.derived(null, i)), MixedEncoding.kindType(kind), families);
        return SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_GET,
                SqlExpr.Call.of(SqlFn.LIST_FILTER, places, new SqlExpr.Lambda(List.of(i), same)), new SqlExpr.IntLit(1)),
                new SqlExpr.IntLit(0)), new SqlExpr.IntLit(1));
    }

    /** Whether the element of {@code list} at {@code position} is the same as {@code needle}: a value typed when
     *  the query runs by its own kind, a value of a kind the query's text names by that kind's channels. */
    private static SqlExpr sameAt(SqlExpr.TaggedList list, SqlExpr position, TypedSpec needleSpec, SqlExpr needle) {
        if (needle instanceof SqlExpr.Tagged tagged) {
            return TaggedLists.sameElement(list.element(position), tagged, KindFamilies.EXACT_TOGETHER);
        }
        String kind = MixedEncoding.kindOfValue(needleSpec, needle);
        if (kind == null) {
            throw new com.legend.error.NotImplementedException("the place in a mixed list of a value of type "
                    + needleSpec.info().type() + ", whose kind only its runtime value names: not lowered");
        }
        SqlExpr hit = new SqlExpr.BoolLit(false);
        for (int k : MixedEncoding.channelsOf(list, kind, KindFamilies.EXACT_TOGETHER)) {
            hit = SqlExpr.Call.of(SqlFn.OR, hit, SqlExpr.Call.of(SqlFn.AND,
                    SqlExpr.Call.of(SqlFn.EQUAL, list.tagAt(position), new SqlExpr.IntLit(k + 1)),
                    SqlExpr.Call.of(SqlFn.EQUAL, list.channelAt(k, position), needle)));
        }
        return SqlExpr.Call.of(SqlFn.COALESCE, hit, new SqlExpr.BoolLit(false));
    }

    /** What a side IS under an upcast its author wrote over it ({@code %2020->cast(@Date)} is the year,
     *  {@code 1->cast(@Any)} the Integer): the value compared, whatever type it was declared. */
    public static TypedSpec held(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCast up && !up.wire()
                && (up.target() == Type.Primitive.DATE || up.target() == Type.Primitive.NUMBER
                        || up.target() instanceof Type.ClassType c && com.legend.compiler.element.type.PlatformTypes.isAny(c))
                ? held(up.source()) : side;
    }

    /** {@code sides}, each what it IS under an upcast its author wrote ({@link #held}): what a test's assert
     *  judges -- the value, whatever type it was declared. */
    public static List<TypedSpec> held(List<TypedSpec> sides) {
        return sides.stream().map(EqFunctions::held).toList();
    }

    /** THE COMPARABLE FORM OF A DATE TYPED THE ABSTRACT {@code Date}, by how the SQL holds it: one text for every
     *  holding, so two such dates are the same where their forms are. A date written as its text (a year, a
     *  year-month, a day; a date-time to the hour or finer) is the text of its instant where it is one, else the
     *  text itself -- a year is its text and equals no other writing; a day the database holds is the day's text; a
     *  date-time it holds, its instant's. Null where the holding states none of these. */
    static @com.legend.base.Nullable SqlExpr dateForm(SqlExpr value, com.legend.sql.@com.legend.base.Nullable SqlType held) {
        if (held == com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT) {
            return SqlExpr.Call.of(SqlFn.COALESCE, new SqlExpr.Cast(SideEqualities.instantOfTextOrNone(value),
                    com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR), value);
        }
        return held == com.legend.sql.SqlType.Scalar.DATE || held == com.legend.sql.SqlType.Scalar.TIMESTAMP
                ? new SqlExpr.Cast(value, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR) : null;
    }

    /** {@link #dateForm} of {@code value} by the holding it states; null where it states none of them. */
    static @com.legend.base.Nullable SqlExpr dateFormOf(SqlExpr value) {
        return dateForm(value, stated(value));
    }

    /** {@code side}, a date typed the abstract Date or a list of them, as the list of its forms ({@link #dateForm});
     *  null where its holding states no form. */
    static @com.legend.base.Nullable SqlExpr dateForms(SqlExpr side) {
        com.legend.sql.SqlType held = stated(side);
        if (held instanceof com.legend.sql.SqlType.Array list) {
            String e = ELEMENT + "t";
            SqlExpr form = dateForm(SqlExpr.Column.of(null, e, list.element(), true,
                    com.legend.sql.OutputCol.Origin.DERIVED), list.element());
            return form == null ? null : SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, side, new SqlExpr.Lambda(List.of(e), form));
        }
        SqlExpr form = dateForm(side, held);
        return form == null ? null : PureSql.asList(form, false);
    }

    /** Whether one side is an enumeration's value under its author's upcast and the other a value of another type
     *  (a String, a number, another enumeration's): two types, never equal, whatever the upcast declared. */
    static boolean anEnumAgainstAnotherType(TypedSpec left, TypedSpec right) {
        TypedSpec l = held(left);
        TypedSpec r = held(right);
        if (l == left && r == right || !Stamps.toOne(left) || !Stamps.toOne(right)) {
            return false;
        }
        Type lt = l.info().type();
        Type rt = r.info().type();
        boolean concrete = (lt instanceof Type.EnumType || lt instanceof Type.Primitive && lt != Type.Primitive.DATE
                && lt != Type.Primitive.NUMBER) && (rt instanceof Type.EnumType || rt instanceof Type.Primitive
                && rt != Type.Primitive.DATE && rt != Type.Primitive.NUMBER);
        return concrete && (lt instanceof Type.EnumType || rt instanceof Type.EnumType) && !lt.equals(rt);
    }

    /** Whether no element of a written list can be the same as {@code needle} because one is a year or a
     *  year-month and the other a day, an instant or a partial date of another precision: a partial date is its own
     *  kind (the equality rule), read through any upcast its author wrote. */
    static boolean apartByPrecision(TypedSpec listSpec, TypedSpec needleSpec) {
        if (!(held(listSpec) instanceof com.legend.compiler.spec.typed.TypedCollection list)
                || list.elements().isEmpty() || !aDate(needleSpec)) {
            return false;
        }
        Integer sought = Scalars.partialPrecision(held(needleSpec));
        return list.elements().stream().allMatch(e -> aDate(e)
                && !java.util.Objects.equals(sought, Scalars.partialPrecision(held(e))));
    }

    /** Whether {@code side} is a written date or a day or an instant, under any upcast. */
    private static boolean aDate(TypedSpec side) {
        Type t = held(side).info().type();
        return held(side) instanceof com.legend.compiler.spec.typed.TypedCDate || t == Type.Primitive.STRICT_DATE
                || t == Type.Primitive.DATE_TIME;
    }

    /** A DAY the database holds against a date carried as its text (a computed year, year-month or day typed the
     *  abstract Date): the same where the text is that day's own -- a year's or a date-time's text never is, so a
     *  day is never the same as a year or an instant. Null where the two sides are not held so. */
    static @com.legend.base.Nullable SqlExpr dayAgainstText(List<TypedSpec> specs, List<SqlExpr> sides) {
        for (int held = 0; held < 2; held++) {
            SqlExpr text = sides.get(1 - held);
            if (!Equalities.carriedAs(text, com.legend.sql.SqlType.Scalar.TEMPORAL_TEXT)) {
                continue;
            }
            if (Equalities.carriedAs(sides.get(held), com.legend.sql.SqlType.Scalar.DATE)) {
                return SqlExpr.Call.of(SqlFn.EQUAL, new SqlExpr.Cast(sides.get(held),
                        com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR), text);
            }
            // an INSTANT the database holds against a text declared the abstract Date: the text's instant where it
            // is written with a time, and no instant -- so not the same -- where it is a year, a month or a day
            if (Equalities.carriedAs(sides.get(held), com.legend.sql.SqlType.Scalar.TIMESTAMP)
                    && specs.get(1 - held).info().type() == Type.Primitive.DATE) {
                return SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.EQUAL, sides.get(held),
                        SideEqualities.instantOfTextOrNone(text)), new SqlExpr.BoolLit(false));
            }
        }
        return null;
    }

    /** {@code value}, or where {@code side} is one value under its author's upcast ({@code 1->cast(@Any)}), the
     *  value with the kind it is ({@link #byItsKind}): what a written list's element is. */
    static SqlExpr withItsKind(TypedSpec side, SqlExpr value) {
        SqlExpr.Tagged known = Stamps.isMany(side) ? null : byItsKind(side, value);
        return known != null ? known : value;
    }

    /** A value its author upcast to {@code Any}, {@code Number} or the abstract {@code Date}, as the value typed
     *  when the query runs that it is: its one kind (what it was before the upcast) and its value. So a statement's
     *  answer and an assert's side carry {@code 1.0D->cast(@Any)} as a Decimal, where the variant a value of no
     *  kind is written as loses which number it was. Null where {@code side} is no such upcast or its kind has no
     *  channel. */
    static SqlExpr.@com.legend.base.Nullable Tagged byItsKind(TypedSpec side, SqlExpr value) {
        TypedSpec was = held(side);
        if (was == side || !Stamps.toOne(side) || value instanceof SqlExpr.Tagged
                || value instanceof SqlExpr.TaggedList) {
            return null;   // (a value that may be absent has no kind to carry when it is)
        }
        SqlExpr plain = MixedEncoding.unwrapVariant(value);
        com.legend.sql.SqlType own = plain.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null;
        Type kind = was.info().type();
        if ((kind == Type.Primitive.DECIMAL || kind instanceof Type.PrecisionDecimal)
                && !(own instanceof com.legend.sql.SqlType.Decimal)) {
            return null;
        }
        com.legend.sql.SqlType.Tagged.Slot channel = MixedEncoding.columnChannel(kind, own);
        SqlExpr rank = channel == null ? null : MixedEncoding.rankedComparableOf(kind, was, plain);
        return channel == null || rank == null ? null : new SqlExpr.Tagged(new SqlExpr.IntLit(1), rank,
                List.of(new SqlExpr.Tagged.Candidate(channel.kind(), channel.type(), plain)));
    }

    /** The SQL type {@code e} states for itself; null where it states none. */
    private static com.legend.sql.@com.legend.base.Nullable SqlType stated(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null;
    }

    /** A list's elements, each as its comparable form; the list itself where its elements are their own form.
     *  {@code listType} is the list's SQL type where the caller knows it (a literal's layout is its expression's,
     *  never a declared class's), else null and the declared type's is asked. */
    private static SqlExpr forms(SqlExpr list, com.legend.sql.@com.legend.base.Nullable SqlType listType,
            Type element,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf, int depth) {
        if (!hasOwnForm(element)) {
            return list;
        }
        if (listType == null && stated(list) == null && list instanceof SqlExpr.ArrayLit written) {
            // a written list that states no one layout (two elements state two: a Decimal at two scales): each
            // element's form by its own. Any other list's form is written ONCE, in the list's function (lean SQL:
            // unrolled, each element's literal was written three and four times -- measured 2026-11-29)
            return new SqlExpr.ArrayLit(written.elements().stream().map(e -> form(e, stated(e), element, keysOf,
                    sqlTypeOf, depth)).toList());
        }
        String name = ELEMENT + depth;
        com.legend.sql.SqlType own = listType instanceof com.legend.sql.SqlType.Array a ? a.element()
                : stated(list) instanceof com.legend.sql.SqlType.Array a ? a.element() : sqlTypeOf.apply(element);
        SqlExpr each = SqlExpr.Column.of(null, name, own, true, com.legend.sql.OutputCol.Origin.DERIVED);
        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, list, new SqlExpr.Lambda(List.of(name),
                form(each, own, element, keysOf, sqlTypeOf, depth + 1)));
    }

    /** Whether a value of type {@code t} is compared by a form of its own, never by the database's comparison of
     *  the value as it is held: an object, a map, or a Pair, a list or a map that holds one. */
    static boolean hasOwnForm(Type t) {
        return anObject(t) || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t)
                || (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t))
                && t instanceof Type.GenericType holder && holder.arguments().stream().anyMatch(EqFunctions::hasOwnForm);
    }

    /** Whether {@code side} is typed a container: a Pair, a List or a map (one, or a list of them). */
    public static boolean aContainer(TypedSpec side) {
        Type t = side.info().type();
        return com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t);
    }

    /** Whether {@code side} is compared by its form: a container, or an object. */
    public static boolean comparedByForm(TypedSpec side) {
        return aContainer(side) || anObject(side.info().type());
    }

    /** Whether {@code side} is typed a class of objects (one, or a list of them). */
    public static boolean anObject(TypedSpec side) {
        return anObject(side.info().type());
    }

    /** Whether {@code t} is a class of objects: a user's class, never a table's type. */
    private static boolean anObject(Type t) {
        return InstanceEquality.userClass(t) && !Type.isRelation(t);
    }

    /** Whether a list function over {@code side} needs the forms: its elements have a form of their own, or are
     *  objects, or are Lists (a written list of Lists is no list of their elements). Any other container is compared by the
     *  database as it is held, by the function's own rule. */
    private static boolean needsForms(TypedSpec side) {
        return containerWithAForm(side) || anObject(side.info().type())
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(side.info().type());
    }

    /** Whether {@code side} is a container compared by its form ({@link #hasOwnForm}): not an object itself. */
    public static boolean containerWithAForm(TypedSpec side) {
        Type t = side.info().type();
        return hasOwnForm(t) && !InstanceEquality.userClass(t) && !Type.isRelation(t);
    }

    /** Whether {@code side} is a container (a Pair, a list, a map) that holds an object at some depth: a value no
     *  typed rows carry, so a test's assert over it is the comparison it means. */
    public static boolean containerHoldingAnObject(TypedSpec side) {
        Type t = side.info().type();
        return !InstanceEquality.userClass(t) && !Type.isRelation(t) && holdsAUserClass(t);
    }

    /** Whether either side is a container holding an object ({@link #containerHoldingAnObject}). */
    public static boolean eitherHoldsAnObject(TypedSpec one, TypedSpec other) {
        return containerHoldingAnObject(one) || containerHoldingAnObject(other);
    }

    private static boolean holdsAUserClass(Type t) {
        return anObject(t) || t instanceof Type.GenericType holder
                && (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                        || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t))
                && holder.arguments().stream().anyMatch(EqFunctions::holdsAUserClass);
    }

    /** Two sides of one shape, the same where their forms are: one value each, or each a list compared in order. */
    static SqlExpr sameByForm(TypedSpec left, SqlExpr l, TypedSpec right, SqlExpr r,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        boolean many = Stamps.isMany(left);
        return SqlExpr.Call.of(SqlFn.NULL_SAFE_EQUAL,
                many ? forms(l, stated(l), left.info().type(), keysOf, sqlTypeOf, 0)
                        : form(l, left.info().type(), keysOf, sqlTypeOf),
                many ? forms(r, stated(r), right.info().type(), keysOf, sqlTypeOf, 0)
                        : form(r, right.info().type(), keysOf, sqlTypeOf));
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
                SqlExpr.Call.of(SqlFn.COALESCE, forms(ls, stated(ls), lt, keysOf, sqlTypeOf, 0), empty),
                SqlExpr.Call.of(SqlFn.COALESCE, forms(rs, stated(rs), rt, keysOf, sqlTypeOf, 0), empty));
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
            return anObject(first) && written.elements().stream().allMatch(e -> e.info().type().equals(first))
                    ? first : null;
        }
        if (!(at instanceof com.legend.compiler.spec.typed.TypedCast up) || up.wire()) {
            return null;
        }
        Type was = up.source().info().type();
        return anObject(was) ? was : objectsUnderAny(up.source());
    }

    /** hasSameElements of two sides of containers that have a form: the same forms, in any order, duplicates
     *  counted. A side of one value is the list of it. */
    static SqlExpr sameElementsByForm(TypedSpec left, SqlExpr l, TypedSpec right, SqlExpr r,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, listOfForms(left, l, keysOf, sqlTypeOf),
                listOfForms(right, r, keysOf, sqlTypeOf));
    }

    private static SqlExpr listOfForms(TypedSpec side, SqlExpr value,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return Stamps.isMany(side) ? forms(value, stated(value), side.info().type(), keysOf, sqlTypeOf, 0)
                : new SqlExpr.ArrayLit(List.of(form(value, side.info().type(), keysOf, sqlTypeOf)));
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
            if (!needsForms(list) || !needsForms(sought) || Stamps.isMany(sought)) {
                return null;
            }
            SqlExpr among = listOfForms(list, scalar.apply(list), keysOf, sqlTypeOf);
            SqlExpr its = form(scalar.apply(sought), sought.info().type(), keysOf, sqlTypeOf);
            return INDEX_OF.equals(callee)
                    ? SqlExpr.Call.of(SqlFn.MINUS, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_POSITION,
                            among, its), new SqlExpr.IntLit(0)), new SqlExpr.IntLit(1))
                    : SqlExpr.Call.of(SqlFn.COALESCE, new SqlExpr.Membership(its, among), new SqlExpr.BoolLit(false));
        }
        boolean distinct = IS_DISTINCT.equals(callee);
        boolean dedup = REMOVE_DUPLICATES.equals(callee)
                || DISTINCT.equals(callee);
        // (the function first: nothing is lowered for a call that is none of these -- the audit of 2026-11-29, H1)
        if (!distinct && !dedup || n.args().size() != 1 || !needsForms(n.args().get(0))
                || !Stamps.isMany(n.args().get(0))) {
            return null;
        }
        TypedSpec list = n.args().get(0);
        SqlExpr values = scalar.apply(list);
        SqlExpr forms = forms(values, stated(values), list.info().type(), keysOf, sqlTypeOf, 0);
        if (distinct) {
            return SqlExpr.Call.of(SqlFn.EQUAL,
                    SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                            SqlExpr.Call.of(SqlFn.LIST_DISTINCT, forms)), new SqlExpr.IntLit(0)),
                    SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH, forms), new SqlExpr.IntLit(0)));
        }
        // the elements whose form is met there first
        String e = ELEMENT + "d";
        String i = ELEMENT + "i";
        com.legend.sql.SqlType own = stated(values) instanceof com.legend.sql.SqlType.Array a ? a.element() : null;
        // (the element's own form where the list states its layout; else the form already made for its position)
        SqlExpr its = own == null ? SqlExpr.Call.of(SqlFn.LIST_GET, forms, SqlExpr.Column.derived(null, i))
                : form(SqlExpr.Column.of(null, e, own, true, com.legend.sql.OutputCol.Origin.DERIVED), own,
                        list.info().type(), keysOf, sqlTypeOf, 1);
        return SqlExpr.Call.of(SqlFn.LIST_FILTER, values, new SqlExpr.Lambda(List.of(e, i),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.LIST_POSITION, forms, its),
                        SqlExpr.Column.derived(null, i))));
    }

    /** THE COMPARABLE FORM of a value of type {@code t} (the design's table): an object of a keyed class its
     *  run-time class and its keys, of a keyless class its identity; a Pair the forms of its two values; a list the
     *  forms of its elements; a map its entries' forms in one order; any other value itself. Two values are the
     *  same where their forms are. */
    static SqlExpr form(SqlExpr value, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf) {
        return form(value, stated(value), t, keysOf, sqlTypeOf, 1);
    }

    private static SqlExpr form(SqlExpr value, com.legend.sql.@com.legend.base.Nullable SqlType own, Type t,
            java.util.function.Function<Type, com.legend.compiler.element.@com.legend.base.Nullable EqualityKeys> keysOf,
            java.util.function.Function<Type, com.legend.sql.SqlType> sqlTypeOf, int depth) {
        if (!hasOwnForm(t)) {
            return value;
        }
        if (com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t) && t instanceof Type.GenericType pair) {
            List<SqlExpr.StructLit.Field> fields = new java.util.ArrayList<>(2);
            for (int i = 0; i < 2; i++) {
                String field = i == 0 ? "first" : "second";
                com.legend.sql.SqlType fieldType = own instanceof com.legend.sql.SqlType.Struct st ? st.fields().stream()
                        .filter(f -> f.name().equals(field)).map(com.legend.sql.SqlType.Struct.Field::type).findFirst()
                        .orElse(null) : null;
                fields.add(new SqlExpr.StructLit.Field(field, form(new SqlExpr.StructGet(value, field), fieldType,
                        pair.arguments().get(i), keysOf, sqlTypeOf, depth)));
            }
            return new SqlExpr.StructLit(fields);
        }
        if (com.legend.compiler.element.type.PlatformTypes.isListCarrier(t) && t instanceof Type.GenericType list) {
            return forms(value, own, list.arguments().get(0), keysOf, sqlTypeOf, depth);
        }
        if (com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t) && t instanceof Type.GenericType map) {
            com.legend.sql.SqlType.Map layout = own instanceof com.legend.sql.SqlType.Map m ? m : null;
            return SqlExpr.Call.of(SqlFn.LIST_SORT, SqlExpr.Call.of(SqlFn.LIST_ZIP,
                    forms(SqlExpr.Call.of(SqlFn.MAP_KEYS, value), layout == null ? null
                            : new com.legend.sql.SqlType.Array(layout.key()), map.arguments().get(0), keysOf, sqlTypeOf,
                            depth),
                    forms(SqlExpr.Call.of(SqlFn.MAP_VALUES, value), layout == null ? null
                            : new com.legend.sql.SqlType.Array(layout.value()), map.arguments().get(1), keysOf,
                            sqlTypeOf, depth)));
        }
        com.legend.compiler.element.EqualityKeys keys = keysOf.apply(t);
        // (a key declared Variant: comparing two such objects compares their Variants, register S401, refused by name)
        com.legend.compiler.spec.typed.VariantEquality.refuseVariantKeys(keys);
        if (keys == null) {
            return CanonicalRenderSql.trackedId(value);
        }
        // the keys' text, which carries the class the object IS (CanonicalRenderSql.classItIs): an object declared
        // its parent's class is the same as itself declared its own (the audit of 2026-11-29, H2)
        SqlExpr text = CanonicalRenderSql.instanceEqualityCanon(value, keys, keys.classFqn(),
                own != null ? own : sqlTypeOf.apply(t));
        if (text == null) {
            throw new com.legend.error.NotImplementedException("equal over objects whose key has no canonical form"
                    + " here");
        }
        return new SqlExpr.Cast(text, com.legend.sql.SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR);
    }

    /** Whether {@code side} is ONE map (at most one value, typed a map): what is compared as the value it is. A
     *  list of maps is a list. */
    public static boolean oneMap(TypedSpec side) {
        return com.legend.compiler.element.type.PlatformTypes.isMapCarrier(side.info().type())
                && side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.upper() != null && b.upper() <= 1;
    }

    /** Two maps are the same when their entries are, in any order: each map as the list of its (key, value)
     *  entries, the two lists compared by the "same values in any order" instruction. */
    static SqlExpr sameMaps(SqlExpr left, SqlExpr right) {
        return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, entries(left), entries(right));
    }

    private static SqlExpr entries(SqlExpr map) {
        return SqlExpr.Call.of(SqlFn.LIST_ZIP, SqlExpr.Call.of(SqlFn.MAP_KEYS, map),
                SqlExpr.Call.of(SqlFn.MAP_VALUES, map));
    }

    /** TWO MIXED LISTS HOLD THE SAME ELEMENTS IN ANY ORDER, duplicates counted: the same size, and every element of
     *  {@code a} as many times in {@code b} as in {@code a} -- each two elements by the one rule for two such
     *  ({@link TaggedLists#sameElement}). {@code other} with its {@code kind} in place of {@code b} where the second
     *  side is a list of one kind. */
    static SqlExpr sameMixedInAnyOrder(SqlExpr.TaggedList a, SqlExpr.@com.legend.base.Nullable TaggedList b,
            @com.legend.base.Nullable String kind, @com.legend.base.Nullable SqlExpr other) {
        String p = "_eqp";
        String q = "_eqq";
        SqlExpr.Tagged x = a.element(SqlExpr.Column.derived(null, p));
        java.util.function.BiFunction<SqlExpr, SqlExpr, SqlExpr> count = (list, same) -> SqlExpr.Call.of(SqlFn.COALESCE,
                SqlExpr.Call.of(SqlFn.LIST_LENGTH, SqlExpr.Call.of(SqlFn.LIST_FILTER, list,
                        new SqlExpr.Lambda(List.of(q), same))), new SqlExpr.IntLit(0));
        SqlExpr inA = count.apply(a.positions(), TaggedLists.sameElement(x, a.element(SqlExpr.Column.derived(null, q)),
                KindFamilies.EXACT_TOGETHER));
        SqlExpr inB = b != null ? count.apply(b.positions(), TaggedLists.sameElement(x,
                b.element(SqlExpr.Column.derived(null, q)), KindFamilies.EXACT_TOGETHER))
                : count.apply(java.util.Objects.requireNonNull(other), TaggedLists.sameElement(x, kind,
                        SqlExpr.Column.derived(null, q), MixedEncoding.kindType(java.util.Objects.requireNonNull(kind)),
                        KindFamilies.EXACT_TOGETHER));
        SqlExpr differing = SqlExpr.Call.of(SqlFn.LIST_FILTER, a.positions(), new SqlExpr.Lambda(List.of(p),
                SqlExpr.Call.of(SqlFn.NOT, SqlExpr.Call.of(SqlFn.EQUAL, inA, inB))));
        SqlExpr size = b != null ? TaggedLists.size(b) : SqlExpr.Call.of(SqlFn.COALESCE,
                SqlExpr.Call.of(SqlFn.LIST_LENGTH, java.util.Objects.requireNonNull(other)), new SqlExpr.IntLit(0));
        return SqlExpr.Call.of(SqlFn.AND, SqlExpr.Call.of(SqlFn.EQUAL, TaggedLists.size(a), size),
                SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH, differing),
                        new SqlExpr.IntLit(0)), new SqlExpr.IntLit(0)));
    }

    /** Two sides of numbers of which one at least is typed {@code Number}, by the kinds the query's text names for
     *  them: TRUE where the two can be equal by the number rule (two exact kinds, two Floats:
     *  {@code SideEqualities.heldInOneKind}), FALSE where they never can (an exact kind and a Float), null where the
     *  text names no kind for a side or the sides are no such numbers. */
    public static @com.legend.base.Nullable Boolean numbersOfOneFamily(TypedSpec left, TypedSpec right) {
        if (left.info().type() != Type.Primitive.NUMBER && right.info().type() != Type.Primitive.NUMBER) {
            return null;
        }
        String l = MixedEncoding.kindOfElements(left);
        String r = MixedEncoding.kindOfElements(right);
        return l == null || r == null || MixedEncoding.numberTypePlace(l) < 0 || MixedEncoding.numberTypePlace(r) < 0
                ? null : KindFamilies.EXACT_TOGETHER.canEqual(l, r);
    }

    /** The one kind every element of the list {@code side} is of (its family's: a date-time at any written
     *  precision is a DateTime), or null where its elements are of more than one or of none the types state. */
    static @com.legend.base.Nullable String oneKindOf(TypedSpec side) {
        if (!(side instanceof com.legend.compiler.spec.typed.TypedCollection written)) {
            return MixedEncoding.kindOf(side);
        }
        String kind = null;
        for (TypedSpec element : written.elements()) {
            String k = MixedEncoding.kindOf(element);
            if (k == null || kind != null && !kind.equals(MixedEncoding.family(k))) {
                return null;
            }
            kind = MixedEncoding.family(k);
        }
        return kind;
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
        for (int k = 0; k < slots.size(); k++) {
            whens.add(SqlExpr.Call.of(SqlFn.EQUAL, tag, new SqlExpr.IntLit(k)));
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
                (kind, value) -> kind != Type.Primitive.DATE ? MixedEncoding.rankedComparableOf(kind, null, value)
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
        ps.add(new com.legend.sql.SqlSelect.Projection(SqlExpr.Call.of(SqlFn.RANGE_FN, new SqlExpr.IntLit(1),
                SqlExpr.Call.of(SqlFn.PLUS, new com.legend.sql.SqlAgg.Reducer(com.legend.sql.SqlAgg.Fn.COUNT, List.of(),
                        false, List.of()), new SqlExpr.IntLit(1))), "__pos", positions));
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

    /** A value typed when the query runs as the list of that one element: each of its candidates a channel of one
     *  value. What a list function is handed where a one-element written list stood as its element. */
    static SqlExpr.TaggedList listOfOne(SqlExpr.Tagged value) {
        List<SqlExpr.TaggedList.Channel> channels = new java.util.ArrayList<>(value.candidates().size());
        for (SqlExpr.Tagged.Candidate c : value.candidates()) {
            channels.add(new SqlExpr.TaggedList.Channel(c.kind(), c.slot(), new SqlExpr.Cast(
                    new SqlExpr.ArrayLit(List.of(c.value())), new com.legend.sql.SqlType.Array(c.slot()),
                    SqlExpr.Reason.CARRIER)));
        }
        return new SqlExpr.TaggedList(new SqlExpr.ArrayLit(List.of(new SqlExpr.IntLit(1))),
                new SqlExpr.ArrayLit(List.of(value.tag())), new SqlExpr.ArrayLit(List.of(value.comparable())),
                channels);
    }

    /** A value typed when the query runs as the variant a list of no static kind holds its elements as. */
    static SqlExpr asVariant(SqlExpr.Tagged value) {
        List<SqlExpr.Case.When> whens = new java.util.ArrayList<>(value.candidates().size());
        for (int i = 0; i < value.candidates().size(); i++) {
            whens.add(new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.EQUAL, value.tag(), new SqlExpr.IntLit(i + 1)),
                    SqlExpr.Call.of(SqlFn.TO_VARIANT, value.candidates().get(i).value())));
        }
        return new SqlExpr.Case(whens, null, SqlExpr.Reason.CARRIER);
    }

}
