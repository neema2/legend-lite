// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import java.util.List;

/**
 * VALUES TYPED WHEN THE QUERY RUNS ({@code Any}, {@code Number}, the abstract {@code Date}; a mixed list), compared
 * (the clean equality): two elements are the same when their kinds can be equal (an Integer and a Decimal are one
 * family, a Float another) and their values are. What a side IS under an upcast its author wrote, the functions over
 * a mixed list, and a value of one beside a list of one kind.
 */
public final class EqTagged {

    private EqTagged() {
    }

    /** {@code compared} over two lists, A COMPUTED LIST'S POSITIONS READ ONCE (lean SQL, 2026-11-29): a sorted
     *  list's positions are a subquery, and a comparison that reads the positions for their length and again for
     *  their elements wrote that subquery each time (a query's last statement had a form of its own that bound each
     *  side, deleted with the whole-side forms: PCT's {@code [...]->removeDuplicates()->sort() == [...]} grew by 780
     *  characters on DuckDB and by 29,000 on Snowflake). The comparison stands over each such subquery's own one
     *  row instead -- the two side by side, never one inside the other -- its positions that row's column. A
     *  written list's positions are read as they are, and the statement is as it was. */
    static SqlExpr positionsOnce(SqlExpr.TaggedList a, SqlExpr.@com.legend.base.Nullable TaggedList b,
            java.util.function.BiFunction<SqlExpr.TaggedList, SqlExpr.TaggedList, SqlExpr> compared) {
        List<com.legend.sql.SqlSource> rows = new java.util.ArrayList<>();
        SqlExpr.TaggedList x = overItsRow(a, "_tla", rows);
        SqlExpr.TaggedList y = b == null ? null : overItsRow(b, "_tlb", rows);
        SqlExpr same = compared.apply(x, y);
        if (rows.isEmpty()) {
            return same;
        }
        com.legend.sql.OutputCol out = new com.legend.sql.OutputCol("v", com.legend.sql.SqlType.Scalar.BOOLEAN, true);
        return new SqlExpr.ScalarSubquery(new com.legend.sql.SqlSelect(
                List.of(new com.legend.sql.SqlSelect.Projection(same, "v", out)), false,
                rows.size() == 1 ? rows.get(0) : SideEqualities.cross(rows.get(0), rows.get(1)), null, List.of(), null,
                null, List.of(), null, null, List.of(out)));
    }

    /** {@code list} with its positions read from its subquery's row ({@code alias}, added to {@code rows}); the
     *  list itself where its positions are no subquery of one column. */
    private static SqlExpr.TaggedList overItsRow(SqlExpr.TaggedList list, String alias,
            List<com.legend.sql.SqlSource> rows) {
        // (the subquery wherever it stands in the positions: a sorted list reversed is a list function over it,
        // which no database runs a subquery inside -- the audit of phase 0, M1)
        SqlExpr.ScalarSubquery sq = list.rows() != null ? null : subqueryIn(list.positions());
        if (sq == null || !(sq.subquery() instanceof com.legend.sql.SqlSelect one) || one.projections().size() != 1
                || !(sq.type() instanceof com.legend.sql.TypeFact.Typed held)
                || !(one.projections().get(0).alias() instanceof String column)) {
            return list;
        }
        rows.add(new com.legend.sql.SqlSource.Subselect(one, alias, null));
        SqlExpr read = SqlExpr.Column.of(alias, column, held.type(), true, com.legend.sql.OutputCol.Origin.DERIVED);
        return list.withPositions(with(list.positions(), sq, read)).withOrder(list.order());
    }

    /** The one subquery {@code e} holds, itself or under list functions; null where it holds none or more. */
    private static SqlExpr.@com.legend.base.Nullable ScalarSubquery subqueryIn(SqlExpr e) {
        if (e instanceof SqlExpr.ScalarSubquery itself) {
            return itself;
        }
        List<SqlExpr.ScalarSubquery> found = e instanceof SqlExpr.Call ? e.children().stream()
                .map(EqTagged::subqueryIn).filter(java.util.Objects::nonNull).toList() : List.of();
        return found.size() == 1 ? found.get(0) : null;
    }

    private static SqlExpr with(SqlExpr e, SqlExpr what, SqlExpr by) {
        return e == what ? by : e.mapChildren(c -> with(c, what, by));
    }

    /** The position {@code list} holds at {@code index} (1-based). A list in its own written order holds each
     *  position at its own index, so the index is the position and no list of positions is written to be read (lean
     *  SQL, 2026-11-29: the written list's {@code [1, 2, ..]} was read at every arm of every comparison; ClickHouse
     *  guards each read). An index past the list reads no element either way. */
    static SqlExpr positionAt(SqlExpr.TaggedList list, SqlExpr index) {
        return list.identityPositions() ? index : SqlExpr.Call.of(SqlFn.LIST_GET, list.positions(), index);
    }

    /** Two mixed lists are the same list, element by element, each computed side's positions read once. */
    static SqlExpr sameLists(SqlExpr.TaggedList a, SqlExpr.TaggedList b, KindFamilies families) {
        return positionsOnce(a, b, (x, y) -> TaggedLists.sameList(x, y, families));
    }

    /** A mixed list is the same as a list of one {@code kind}, the mixed list's computed positions read once. */
    static SqlExpr sameListOfKind(SqlExpr.TaggedList list, String kind, SqlExpr other, KindFamilies families) {
        return positionsOnce(list, null, (x, none) -> TaggedLists.sameListOfKind(x, kind, other, families));
    }

    /** {@code isDistinct} of a list whose elements carry their kinds: removing duplicates leaves every element. */
    static SqlExpr isDistinct(SqlExpr.TaggedList list, int depth) {
        SqlExpr.TaggedList kept = TaggedLists.dedup(list, depth,
                (p, q) -> TaggedLists.sameElement(list, p, q, KindFamilies.EXACT_TOGETHER));
        return SqlExpr.Call.of(SqlFn.EQUAL, TaggedLists.size(kept), TaggedLists.size(list));
    }

    /** The 0-based place of the first element of a list whose elements carry their kinds that is the same as
     *  {@code needle}; -1 where none is. */
    static SqlExpr indexOf(SqlExpr.TaggedList list, TypedSpec needleSpec, SqlExpr needle) {
        SqlExpr at = SqlExpr.Column.derived(null, EqForm.ELEMENT);
        SqlExpr first = SqlExpr.Call.of(SqlFn.LIST_GET, SqlExpr.Call.of(SqlFn.LIST_FILTER, list.positions(),
                new SqlExpr.Lambda(List.of(EqForm.ELEMENT), sameAt(list, at, needleSpec, needle))), new SqlExpr.IntLit(1));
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
        SqlExpr same = TaggedLists.sameElement(needle, kind, SqlExpr.Column.derived(null, EqForm.ELEMENT),
                MixedEncoding.kindType(kind), families);
        return SqlExpr.Call.of(SqlFn.GREATER, SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.LIST_LENGTH,
                SqlExpr.Call.of(SqlFn.LIST_FILTER, list, new SqlExpr.Lambda(List.of(EqForm.ELEMENT), same))),
                new SqlExpr.IntLit(0)), new SqlExpr.IntLit(0));
    }

    /** The 0-based place in a list of one kind of the first element that is the same as a value typed when the
     *  query runs ({@link #taggedAmong}); -1 where none is. */
    static SqlExpr taggedPlaceIn(SqlExpr.Tagged needle, String kind, SqlExpr list, KindFamilies families) {
        String i = EqForm.ELEMENT + "i";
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
    static SqlExpr sameAt(SqlExpr.TaggedList list, SqlExpr position, TypedSpec needleSpec, SqlExpr needle) {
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

    /** Whether one side is an enumeration's value under its author's upcast and the other a value of another type
     *  (a String, a number, another enumeration's): two types, never equal, whatever the upcast declared. */
    static boolean anEnumAgainstAnotherType(TypedSpec left, TypedSpec right) {
        TypedSpec l = EqForm.held(left);
        TypedSpec r = EqForm.held(right);
        if (l == left && r == right || !Stamps.toOne(left) || !Stamps.toOne(right)) {
            return false;
        }
        Type lt = com.legend.compiler.element.type.Type.withoutDatePrecision(l.info().type());
        Type rt = com.legend.compiler.element.type.Type.withoutDatePrecision(r.info().type());
        boolean concrete = (lt instanceof Type.EnumType || lt instanceof Type.Primitive && lt != Type.Primitive.DATE
                && lt != Type.Primitive.NUMBER) && (rt instanceof Type.EnumType || rt instanceof Type.Primitive
                && rt != Type.Primitive.DATE && rt != Type.Primitive.NUMBER);
        return concrete && (lt instanceof Type.EnumType || rt instanceof Type.EnumType) && !lt.equals(rt);
    }

    /** Whether no element of a written list can be the same as {@code needle} because one is a year or a
     *  year-month and the other a day, an instant or a partial date of another precision: a partial date is its own
     *  kind (the equality rule), read through any upcast its author wrote. */
    static boolean apartByPrecision(TypedSpec listSpec, TypedSpec needleSpec) {
        if (!(EqForm.held(listSpec) instanceof com.legend.compiler.spec.typed.TypedCollection list)
                || list.elements().isEmpty() || !aDate(needleSpec)) {
            return false;
        }
        Integer sought = Scalars.partialPrecision(EqForm.held(needleSpec));
        return list.elements().stream().allMatch(e -> aDate(e)
                && !java.util.Objects.equals(sought, Scalars.partialPrecision(EqForm.held(e))));
    }

    /** Whether {@code side} is a written date or a day or an instant, under any upcast. */
    static boolean aDate(TypedSpec side) {
        Type t = com.legend.compiler.element.type.Type.withoutDatePrecision(EqForm.held(side).info().type());
        return EqForm.held(side) instanceof com.legend.compiler.spec.typed.TypedCDate || t == Type.Primitive.STRICT_DATE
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
                    && com.legend.compiler.element.type.Type.withoutDatePrecision(specs.get(1 - held).info().type()) == Type.Primitive.DATE) {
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
        TypedSpec was = EqForm.held(side);
        if (was == side || !Stamps.toOne(side) || value instanceof SqlExpr.Tagged
                || value instanceof SqlExpr.TaggedList) {
            return null;   // (a value that may be absent has no kind to carry when it is)
        }
        SqlExpr plain = MixedEncoding.unwrapVariant(value);
        com.legend.sql.SqlType own = plain.type() instanceof com.legend.sql.TypeFact.Typed t ? t.type() : null;
        Type kind = com.legend.compiler.element.type.Type.withoutDatePrecision(was.info().type());
        if ((kind == Type.Primitive.DECIMAL || kind instanceof Type.PrecisionDecimal)
                && !(own instanceof com.legend.sql.SqlType.Decimal)) {
            return null;
        }
        com.legend.sql.SqlType.Tagged.Slot channel = MixedEncoding.columnChannel(kind, own);
        SqlExpr rank = channel == null ? null : MixedEncoding.rankedComparableOf(kind, was, plain);
        return channel == null || rank == null ? null : new SqlExpr.Tagged(new SqlExpr.IntLit(1), rank,
                List.of(new SqlExpr.Tagged.Candidate(channel.kind(), channel.type(), plain)));
    }

    /** TWO MIXED LISTS HOLD THE SAME ELEMENTS IN ANY ORDER, duplicates counted: the same size, and every element of
     *  {@code a} as many times in {@code b} as in {@code a} -- each two elements by the one rule for two such
     *  ({@link TaggedLists#sameElement}). {@code other} with its {@code kind} in place of {@code b} where the second
     *  side is a list of one kind. */
    static SqlExpr sameMixedInAnyOrder(SqlExpr.TaggedList a, SqlExpr.@com.legend.base.Nullable TaggedList b,
            @com.legend.base.Nullable String kind, @com.legend.base.Nullable SqlExpr other) {
        String p = "_qp";
        String q = "_qq";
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

    /** {@code side}, a written side of ONE plain kind beside a list of no stated kind (a grid's untyped cells), as
     *  the list of variants it holds ({@link #asVariants(SqlExpr)}); a side of one value as the list of it. Only
     *  for a kind whose variant IS its value -- an Integer, a Float, a String, a Boolean. Null for any other: a
     *  Decimal's variant is its written text ({@code 2D} beside the cell 2 would answer false), a date's its
     *  text, and no rule compares those there yet. */
    static @com.legend.base.Nullable SqlExpr asVariants(TypedSpec side, SqlExpr value) {
        Type kind = Equalities.valueType(side);
        boolean itsOwnVariant = kind == Type.Primitive.INTEGER || kind == Type.Primitive.FLOAT
                || kind == Type.Primitive.STRING || kind == Type.Primitive.BOOLEAN;
        return itsOwnVariant ? asVariants(PureSql.asList(value, Stamps.isMany(side))) : null;
    }

    /** {@code list}, a list of ONE plain kind the SQL states, as the list of variants it holds: each element on the
     *  variant carrier, where a list of no stated kind (a grid's untyped cells) is met. */
    static SqlExpr asVariants(SqlExpr list) {
        com.legend.sql.SqlType element = list.type() instanceof com.legend.sql.TypeFact.Typed t
                && t.type() instanceof com.legend.sql.SqlType.Array a ? a.element() : null;
        String e = "_qv";
        SqlExpr each = element == null ? SqlExpr.Column.derived(null, e)
                : SqlExpr.Column.of(null, e, element, true, com.legend.sql.OutputCol.Origin.DERIVED);
        return SqlExpr.Call.of(SqlFn.LIST_TRANSFORM, list, new SqlExpr.Lambda(List.of(e),
                SqlExpr.Call.of(SqlFn.TO_VARIANT, each)));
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

    /** {@code hasSameElements} of two lists typed when the query runs -- mixed lists, two of them or one beside a
     *  list of one kind, and lists on the variant carrier (a row's untyped cells): every element as many times in
     *  the one as in the other. {@code l} and {@code r} are the two sides as lowered. Null where neither side is
     *  such a list. Moved from the main lowering file, where it was a comparison written outside the equality
     *  classes (the one-equality plan's phase 3, 2026-11-29). */
    static @com.legend.base.Nullable SqlExpr sameElementsTypedAtRunTime(TypedSpec left, SqlExpr l, TypedSpec right,
            SqlExpr r) {
        if (Boolean.FALSE.equals(EqTagged.numbersOfOneFamily(left, right))
                // (a Variant against values of other types alone, register S401: never the same value)
                || com.legend.compiler.spec.typed.VariantEquality.between(left, right)
                        == com.legend.compiler.spec.typed.VariantEquality.Verdict.DISJOINT) {
            // two lists of numbers whose kinds the query's text names and that can never be equal (an exact
            // kind and a Float): the same only where both hold nothing, each side still evaluated
            return Equalities.sameOnlyWhereBothEmpty(Equalities.holdsNothing(left, l),
                    Equalities.holdsNothing(right, r));
        }
        SqlExpr.TaggedList la = Scalars.asTaggedList(left, l);
        SqlExpr.TaggedList lb = Scalars.asTaggedList(right, r);
        if (la != null && lb != null) {
            return EqTagged.sameMixedInAnyOrder(la, lb, null, null);
        }
        if (la == null && lb == null && Equalities.variantList(l) != Equalities.variantList(r)) {
            // a written list of ONE kind beside a list on the variant carrier (a one-column grid's untyped
            // cells): the written list's elements each on that carrier (EqTagged.asVariants) -- core's
            // TaggedListTest, [2, 11] against a grid of 10 and 2, refused since the whole-side statement for
            // it was deleted
            // (only a kind whose variant IS its value, and a side of one value as the list of it: the audit of
            // phase 0, H2 and M2 -- a Decimal's variant is its written text, so [2D, 10D] beside the cells 10
            // and 2 answered false; a written Decimal list is refused by name again, below)
            if (Equalities.variantList(l) && EqTagged.asVariants(right, r) instanceof SqlExpr vr) {
                r = vr;
            } else if (Equalities.variantList(r) && EqTagged.asVariants(left, l) instanceof SqlExpr vl) {
                l = vl;
            }
        }
        if (la == null && lb == null && Equalities.variantList(l) && Equalities.variantList(r)) {
            // two lists on the variant carrier (a row's cells, values of no kind the plan names): as == compares
            // them, in any order
            return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, l, r);
        }
        if ((la == null) != (lb == null) && Equalities.variantList(la != null ? r : l)) {
            // a written list of mixed kinds beside a list on the variant carrier (a grid's untyped cells, which
            // are read on that lane and no other): the written list as the variants it holds, the two in any
            // order, as two variant lists are compared. Until 2026-11-29 only the planner's whole-side statement
            // read this pair; with that statement gone it was refused (core's TaggedListTest, three bodies)
            return SqlExpr.Call.of(SqlFn.SAME_IN_ANY_ORDER, la != null ? TaggedLists.asVariantList(la) : l,
                    lb != null ? TaggedLists.asVariantList(lb) : r);
        }
        String kind = la == null && lb == null ? null : EqTagged.oneKindOf(la != null ? right : left);
        SqlExpr other = la != null ? r : l;
        return kind == null || !Equalities.aList(other) ? null
                : EqTagged.sameMixedInAnyOrder(java.util.Objects.requireNonNull(la != null ? la : lb), null,
                        kind, other);
    }
}
