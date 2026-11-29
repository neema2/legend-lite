// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;

import java.util.List;
import java.util.Objects;

/**
 * THE PRODUCT'S EQUALITY, IN ONE PLACE (the edition program's step 6, slice 6.4, piece a, 2026-11-27: one owner, no
 * behaviour change). What {@code ==} and {@code eq} lower to: the empty ladder, a tagged value or a mixed list on a
 * side, a partial date's precision, the wire operands, an enumeration's stored value, and where the comparison is
 * null-safe. It was the body of the scalar rules' entry for {@code equal} and {@code eq}, their private helpers, and
 * {@code NullSemantics.equalNullArms}; each is moved here as it stood.
 *
 * <p>Still elsewhere, to arrive with the pieces that rework them: an instance's equality ({@link InstanceEquality},
 * piece c), and the equality decisions of {@code contains}, {@code in} and {@code indexOf} (the scalar rules' own
 * arms and {@link TaggedLists}).
 */
final class Equalities {

    private Equalities() {
    }

    /**
     * AN EQUALITY'S EMPTY SIDES, AS PURE ANSWERS THEM (the edition program's step 6; the user, 2026-11-27: "Yes do the
     * empty side fix", then "why cant we do the work we promised to get to one equality?"). Pure's {@code ==} is
     * two-valued: {@code [] == 'a'} is false and {@code [] == []} is true. A database's {@code =} over a side that
     * holds no value answers "no value", which is the same as false only where the comparison stands as a positive
     * condition ({@code Lowerer.asCondition}). So {@code compared}, the plain {@code =} of {@code n}'s two sides:
     * <ul>
     *   <li>BOTH sides may be empty: the null-safe equality, in every position -- two empties are equal, in a
     *       filter too (two plain optional columns were written so already, {@link #nullArms}), an enumeration's
     *       like any other;</li>
     *   <li>exactly ONE side may be empty, and the comparison is no positive condition: false where that side is
     *       empty, the comparison written once ({@code COALESCE(l = r, FALSE)});</li>
     *   <li>otherwise as it is.</li>
     * </ul>
     * Anything that is no plain {@code =} of two operands (a null-safe form, a list's or an instance's comparison,
     * a constant) is left as it is: it answers for its empty sides itself.
     */
    static SqlExpr emptySidesAsPure(TypedNativeCall n, SqlExpr compared, boolean positiveCondition) {
        if (!(compared instanceof SqlExpr.Call c) || c.fn() != SqlFn.EQUAL || c.args().size() != 2
                || n.args().size() != 2) {
            return compared;
        }
        boolean first = mayHoldNoValue(n.args().get(0), c.args().get(0));
        boolean second = mayHoldNoValue(n.args().get(1), c.args().get(1));
        if (first && second) {
            // (an enumeration's too: until step 6B's slice 5 it was left the plain =, as legend-engine's SQL writes
            // one, and two empty optional enumerations answered no value where Pure says true; legend-engine's OWN
            // equality inside a store query never reaches here, Lowerer.written -- one the store builds itself does)
            return new SqlExpr.Call(SqlFn.NULL_SAFE_EQUAL, c.args());
        }
        if (first == second || positiveCondition) {
            return compared;
        }
        return SqlExpr.Call.of(SqlFn.COALESCE, compared, new SqlExpr.BoolLit(false));
    }

    /** Whether {@code side}, written as {@code lowered}, is ONE SQL value that may be no value: declared to hold at
     *  most one and possibly none; or declared many and possibly none where the SQL carries one value a row (a row's
     *  column read under a {@code forAll} over the rows is typed many, measured 2026-11-27: read by its declaration
     *  alone it was never guarded, and the {@code forAll} answered true over a row whose comparison had no value).
     *  A list value is no such side: it is empty as a list, which its own comparison answers. */
    private static boolean mayHoldNoValue(TypedSpec side, SqlExpr lowered) {
        if (!(side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b)
                || b.lower() != 0) {
            return false;
        }
        return Integer.valueOf(1).equals(b.upper()) || oneValue(lowered);
    }

    /** Whether the SQL carries {@code lowered} as ONE value, whatever its side is declared to hold: its type says a
     *  scalar that is no JSON (a JSON value may be a list). A list, a mixed list and a value that states no type
     *  are not known to be one. */
    static boolean oneValue(SqlExpr lowered) {
        return !(lowered instanceof SqlExpr.TaggedList)
                && lowered.type() instanceof com.legend.sql.TypeFact.Typed held
                && (held.type() instanceof SqlType.Decimal
                        || held.type() instanceof SqlType.Scalar one && one != SqlType.Scalar.JSON);
    }

    /**
     * THE "SAME VALUES" INSTRUCTION OVER TWO SIDE VALUES (step 6B, slice 1, 2026-11-27; the user: "isn't that just a
     * dialect rendering of single representation of rules? Isn't that what the dialect is for?"). {@code compared} is
     * {@code n}'s plain {@code =} of two values the SQL carries as lists, of exact numbers or of Strings
     * ({@link SideEqualities#comparedAsValues}): it becomes ONE instruction, {@code SAME_IN_ORDER}, over the two
     * list VALUES, wherever the comparison stands -- a query's answer, an {@code if}, a lambda, a filter. Each
     * dialect writes it: a database that compares lists writes the two values ({@code AnsiSqlRenderer.sameLists});
     * one that compares rows reads the two sides' rows, which ride as the third and fourth arguments where the
     * lowering has them ({@code sideRows}: a side that reads nothing of the row, from the planner), and without them
     * writes the comparison of the two values it wrote before this slice ({@code AnsiSqlRenderer.sameValues}).
     * Anything else is left as it is.
     */
    static SqlExpr asSameValues(TypedNativeCall n, SqlExpr compared,
            java.util.function.Function<TypedSpec, com.legend.sql.@com.legend.base.Nullable SqlQuery> sideRows) {
        return asSameValues(n, compared, sideRows, false);
    }

    /** {@link #asSameValues(TypedNativeCall, SqlExpr, java.util.function.Function)}; {@code boundSides}: the two
     *  sides are bound once to a statement's columns ({@code Lowerer.overSides}), so their rows ride whatever the
     *  sides are -- a database that compares rows then reads the bound rows, as an assert's member always did, and
     *  never the two bound values. */
    static SqlExpr asSameValues(TypedNativeCall n, SqlExpr compared,
            java.util.function.Function<TypedSpec, com.legend.sql.@com.legend.base.Nullable SqlQuery> sideRows,
            boolean boundSides) {
        if (!(compared instanceof SqlExpr.Call c) || c.fn() != SqlFn.EQUAL || c.args().size() != 2
                || n.args().size() != 2) {
            return compared;
        }
        SqlExpr same = sameValues(n, c.args(), sideRows, SqlFn.SAME_IN_ORDER, boundSides);
        return same == null ? compared : same;
    }

    /**
     * {@code hasSameElements(a, b)} OVER TWO LIST VALUES (step 6B, slice 5): the same instruction in ANY order
     * ({@code SAME_IN_ANY_ORDER}), over the same two values and by the same decisions {@code ==} reads -- the kinds
     * that are compared as values, date-times by their instants, empty slots dropped, the rows riding where the
     * lowering has them. Null where the two sides are no such pair (a table, a mixed list, two kinds): the planner's
     * statement answers those, or the refusal by name. Until this slice every {@code hasSameElements} inside an
     * expression was the planner's statement, read as a sub-query, which a list's function cannot hold on a
     * database that runs none there.
     */
    static @com.legend.base.Nullable SqlExpr asSameElements(TypedNativeCall n, List<SqlExpr> sides,
            java.util.function.Function<TypedSpec, com.legend.sql.@com.legend.base.Nullable SqlQuery> sideRows) {
        if (n.args().size() != 2 || sides.size() != 2) {
            return null;
        }
        // a side whose type says it holds nothing (the written empty list, a list typed Nil): the two hold the same
        // elements only where the other is empty too, each side still evaluated -- as == answers such a pair
        if (PlatformTypes.isNil(valueType(n.args().get(0))) || PlatformTypes.isNil(valueType(n.args().get(1)))) {
            return sameOnlyWhereBothEmpty(holdsNothing(n.args().get(0), sides.get(0)),
                    holdsNothing(n.args().get(1), sides.get(1)));
        }
        SqlExpr dates = datesByTheirForms(n, sides, SqlFn.SAME_IN_ANY_ORDER);
        if (dates != null) {
            return dates;
        }
        List<SqlExpr> instants = asInstants(n, sides);
        List<SqlExpr> values = instants == null ? sides : instants;
        // (a list of days or of date-times held any other way than the value form reads it -- a text column, a day
        // column under a property declared DateTime: the planner's statement reads each row as its instant, which
        // this form does not; RootComparison.heldAsTheValueFormReads asks the same of ==)
        // (one value beside a list -- a written [3] the SQL writes as its one value: the list of it, as == reads it;
        // read so BEFORE the holding is asked: a written list of one day was no list of days by its SQL type, and
        // assertSameElements([two days], [one day]) was refused -- core's AssertBarTest, 2026-11-29)
        List<SqlExpr> lists = oneValueAsItsList(n, values);
        if (!heldAsItsDateKind(valueType(n.args().get(0)), lists.get(0))
                || !heldAsItsDateKind(valueType(n.args().get(1)), lists.get(1))) {
            return null;
        }
        return sameValues(n, lists, sideRows, SqlFn.SAME_IN_ANY_ORDER, false);
    }

    /** Whether two sides of these types are dates of which one at least is typed the abstract Date: compared by the
     *  forms of their holdings ({@link EqForm#dateForm}). */
    static boolean datesReadByTheirForms(Type lt, Type rt) {
        return aDate(lt) && aDate(rt) && (lt == Type.Primitive.DATE || rt == Type.Primitive.DATE);
    }

    private static boolean aDate(Type t) {
        return t == Type.Primitive.DATE || t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME;
    }

    /** {@code n}'s two sides, both typed the abstract Date, compared by {@code same} over the lists of their forms
     *  ({@link EqForm#dateForms}); null where a side is no such date or its holding states no form. */
    private static @com.legend.base.Nullable SqlExpr datesByTheirForms(TypedNativeCall n, List<SqlExpr> sides, SqlFn same) {
        Type lt = valueType(n.args().get(0));
        Type rt = valueType(n.args().get(1));
        // (two dates of which one at least is typed the abstract Date: a day's or a date-time's side beside it is
        // read by the same form)
        if (!datesReadByTheirForms(lt, rt)) {
            return null;
        }
        SqlExpr l = EqForm.dateForms(sides.get(0));
        SqlExpr r = EqForm.dateForms(sides.get(1));
        return l == null || r == null ? null : new SqlExpr.Call(same, List.of(l, r));
    }

    /** Whether the list {@code value} of {@code type} is held as the value form compares that type: days as the
     *  database's DATE, date-times as its TIMESTAMP; any type that is no day and no date-time, as it is. */
    private static boolean heldAsItsDateKind(Type type, SqlExpr value) {
        return type == Type.Primitive.STRICT_DATE ? listOf(value, SqlType.Scalar.DATE)
                : type != Type.Primitive.DATE_TIME || listOf(value, SqlType.Scalar.TIMESTAMP);
    }

    /** The instruction {@code same} over {@code n}'s two side values {@code values}, or null where they are not two
     *  lists of one compared kind ({@link #asSameValues}, {@link #asSameElements}). */
    private static @com.legend.base.Nullable SqlExpr sameValues(TypedNativeCall n, List<SqlExpr> values,
            java.util.function.Function<TypedSpec, com.legend.sql.@com.legend.base.Nullable SqlQuery> sideRows,
            SqlFn same, boolean boundSides) {
        // (in any order, a side whose SQL type the lowering does not state -- a list read from a store through a
        // sub-query -- is taken on its Pure type's word, as == over the same two values is left as written
        // (asSameValues): until the planner's whole-side statement for it was deleted, 2026-11-29, that statement
        // answered hasSameElements over such a side, and without it the call was refused -- core's
        // RootComparisonTest.anUnsortedListIsRefusedUnderEquals)
        boolean anyOrder = same == SqlFn.SAME_IN_ANY_ORDER;
        if (!(plainList(values.get(0)) || anyOrder && unstated(values.get(0)))
                || !(plainList(values.get(1)) || anyOrder && unstated(values.get(1)))
                || !(SideEqualities.comparedAsValues(valueType(n.args().get(0)), valueType(n.args().get(1)))
                        || heldAsOneKind(n, values))) {
            return null;
        }
        // the rows ride where a database that compares rows needs them: a computed side; or two written lists of
        // exact numbers, whose JSON texts are not their values (1.0 and 1.000 are one number; measured 2026-11-27 on
        // H2: read by their SQL types alone, which were the same, the two lists were compared as texts again). Two
        // written lists of Strings are compared as they were: a database's comparison of two String COLUMNS follows
        // its collation, its comparison of two lists does not
        boolean written = n.args().get(0) instanceof TypedCollection && n.args().get(1) instanceof TypedCollection;
        // (in ANY order the rows always ride: a database that compares rows has no other writing of it -- the review
        // of slice 5, finding 1: without them two written lists of Strings under hasSameElements, which the
        // planner's statement answered until then, were refused on every such database)
        boolean rows = boundSides || same == SqlFn.SAME_IN_ANY_ORDER || !written
                || SideEqualities.exactNumber(valueType(n.args().get(0)));
        // (each side's rows read as its VALUE is compared: a day or a date-time by its instant, a text carried as
        // written parsed, a held one in the database's one form -- SideEqualities.instants, the reading the planner's
        // own statement gave these sides; review 4 of slice 3a, blocker 1: the raw rows met a text against a
        // TIMESTAMP on a database that compares rows)
        com.legend.sql.SqlQuery left = rows
                ? SideEqualities.instants(sideRows.apply(n.args().get(0)), valueType(n.args().get(0))) : null;
        com.legend.sql.SqlQuery right = left == null ? null
                : SideEqualities.instants(sideRows.apply(n.args().get(1)), valueType(n.args().get(1)));
        // (the two VALUES with their empty slots dropped: a list's SQL value holds a NULL where an element was empty,
        // which is no element of the Pure list -- the rows that ride have dropped them already, SideEqualities
        // .valueRows; review 6 of slice 3, and slice 1's own miss)
        SqlExpr l = CollectionLanes.compacted(n.args().get(0), values.get(0));
        SqlExpr r = CollectionLanes.compacted(n.args().get(1), values.get(1));
        return new SqlExpr.Call(same, left == null || right == null ? List.of(l, r)
                : List.of(l, r, new SqlExpr.ScalarSubquery(left), new SqlExpr.ScalarSubquery(right)));
    }

    /** The two sides of an equality {@link #emptySidesAsPure} wrote as "false where a side is empty", or null where
     *  {@code e} is no such form: its negation is the null-safe not-equal of the two ({@link NullSemantics#negate}),
     *  as an unguarded equality's is. */
    static @com.legend.base.Nullable List<SqlExpr> guardedSides(SqlExpr e) {
        return e instanceof SqlExpr.Call guard && guard.fn() == SqlFn.COALESCE && guard.args().size() == 2
                && guard.args().get(1) instanceof SqlExpr.BoolLit otherwise && !otherwise.value()
                && guard.args().get(0) instanceof SqlExpr.Call equal && equal.fn() == SqlFn.EQUAL
                && equal.args().size() == 2 ? equal.args() : null;
    }

    /** The rule of {@code equal} and {@code eq}. It is PRECISION-AWARE over dates: a partial-date literal (a year, a
     *  year-month) equals only a same-precision value: another literal's by the two precisions, a computed value's
     *  (carried as the text it prints) by the two texts; a column and any day or date-time is full-precision, never
     *  equal to one; same-precision partials compare as ISO-prefix strings. {@code eq} is strict equality, the {@code =} operator
     *  here. It takes NO optional-operand guards deliberately (T1.4): equal is a total native ({@code [] == []} is
     *  true; the guard would spell it false). The residual both-NULL divergence (SQL NULL where Pure says true) is
     *  the reference engine's own behaviour (a bare {@code =}). */
    static SqlExpr equal(TypedNativeCall n, List<SqlExpr> args) {
        // ENGINE-VERBATIM empty ladder (pureToSQLQuery.pure
        // nullSafeEqualsOperation: "a literal empty ([])
        // operand degenerates to a null check on the other
        // side ([] == [] is statically true)"; frontier
        // witness testEqualEmpty — the engine's relational
        // DuckDB executor passes it). Scoped to the LITERAL
        // empty collection: the engine's [0..0] criterion is
        // honest post-routing, but OUR checker types some
        // subtype navigations [0..0] that still read real
        // columns (the gate-4 mapping-family regression
        // pinned that narrowing at burn slice 4).
        if (EqForm.oneMap(n.args().get(0)) && EqForm.oneMap(n.args().get(1))) {
            return EqSame.sameMaps(args.get(0), args.get(1));
        }
        if (EqTagged.anEnumAgainstAnotherType(n.args().get(0), n.args().get(1))) {
            return neverEqualButEvaluated(args.get(0), args.get(1));
        }
        boolean le = writtenEmpty(n.args().get(0));
        boolean re = writtenEmpty(n.args().get(1));
        // A side whose TYPE is Nil and that is no written [] (the empty list through a filter or a map; step 6B,
        // slice 3, 2026-11-28: two such sides compared inside a list's function answered no value, their SQL a NULL
        // list no `=` answers for). Nil says the side holds no value IF it answers -- []->toOne() is Nil too, and
        // raises -- so nothing is dropped: the comparison is "both sides hold nothing", each side written and
        // evaluated (review 4 of slice 3a, blocker 2: a first cut took the type for the written [] and dropped the
        // side)
        // (a LIST typed Nil alone: one value typed Nil -- the element of an empty list, `[]->forAll(e | $e == 0)` -- is
        // never there to compare, and its comparison stays as it was written; the product's SQL size pin, 2026-11-28)
        if (!(le || re) && (nilList(n.args().get(0)) || nilList(n.args().get(1)))) {
            // (never an AND of the two: a database answers false from one operand and leaves the other, and the
            // error it would raise, unread -- probed 2026-11-28, []->toOne() == 1 answered false so)
            return sameOnlyWhereBothEmpty(holdsNothing(n.args().get(0), args.get(0)),
                    holdsNothing(n.args().get(1), args.get(1)));
        }
        if (le || re) {
            if (le && re) {
                return new SqlExpr.BoolLit(true);
            }
            // equal to [] where it holds nothing. A value the SQL carries as a list (a mixed list, a computed list): its
            // size or its length -- a computed list of no element is an empty list, never NULL (until the edition
            // program's step 6 this was a NULL test for every side, which answered false for
            // [1, 2]->filter(x | $x > 5) == []). Anything else, a to-many navigation's column among them (one value a
            // row, whatever its declared multiplicity): its absence, as before
            SqlExpr other = args.get(le ? 1 : 0);
            // (a list's length with its empty slots dropped: [1, 2]->map(x | if($x > 5, |1, |[])) == [] is true)
            return other instanceof SqlExpr.TaggedList ? Scalars.emptiness(n.args().get(le ? 1 : 0), other)
                    : aList(other) ? holdsNothing(n.args().get(le ? 1 : 0), other)
                    : SqlExpr.Call.of(SqlFn.IS_NULL, other);
        }
        // a TAGGED value or list on a side (track L, 2026-10-29): equality by kind and value -- two
        // elements the same channel's values, an element against a value of a static kind that
        // channel's value, two lists element by element; a kind no channel holds is never equal
        SqlExpr taggedEq = taggedEquality(n.args().get(0), args.get(0), n.args().get(1), args.get(1),
                KindFamilies.EXACT_TOGETHER);
        if (taggedEq != null) {
            return taggedEq;
        }
        // two dates typed the abstract Date where a side is a LIST (a year passed through a filter, a list of days):
        // the two lists of their comparable forms (EqForm.dateForm: one reading for every holding -- a text, a
        // day, an instant), in order
        if (aList(args.get(0)) || aList(args.get(1))) {
            SqlExpr dates = datesByTheirForms(n, args, SqlFn.EQUAL);
            if (dates != null) {
                return dates;
            }
        }
        SqlExpr partial = partialDates(n, args);
        if (partial == null) {
            partial = EqTagged.dayAgainstText(n.args(), args);
        }
        if (partial != null) {
            return partial;
        }
        // a date-time carried as its written text (date(2015, 4, 16, 14): a date built to the hour or the minute keeps
        // how it prints) against one the database holds as a TIMESTAMP: by its instant, the text read as the assert's
        // judge reads it (register S399; SideEqualities.instantOfText). Until the edition program's step 6 the
        // database was handed the text against a TIMESTAMP and refused it ("invalid timestamp field format")
        // (a LIST of such texts too, against one held date-time or a list of them: each read as its instant -- step
        // 6B, 2026-11-28: a date built to the hour, passed through a filter, never equalled the literal it equals
        // where it stands alone)
        // (two single dates, one at least typed the abstract Date, BOTH carried as their written texts: by their
        // forms -- the instant's text where the text is one, as two lists of them are compared above. Bound for an
        // assert, '...T10:00:00.5' and '...T10:00:00.500' were compared as the texts they are: core's
        // AssertBarTest.aDateTimeIsComparedAtEveryDigitItCarries, 2026-11-29)
        if (datesReadByTheirForms(n.args().get(0).info().type(), n.args().get(1).info().type())
                && carriedAs(args.get(0), SqlType.Scalar.TEMPORAL_TEXT)
                && carriedAs(args.get(1), SqlType.Scalar.TEMPORAL_TEXT)) {
            SqlExpr l = EqForm.dateFormOf(args.get(0));
            SqlExpr r = EqForm.dateFormOf(args.get(1));
            if (l != null && r != null) {
                return new SqlExpr.Call(SqlFn.EQUAL, List.of(l, r));
            }
        }
        List<SqlExpr> instants = asInstants(n, args);
        List<SqlExpr> cargs = wired(n, instants == null ? args : instants);
        SqlExpr inv = EnumSourceValues.decodeInvert(n.args().get(0), n.args().get(1), cargs.get(0), cargs.get(1));
        if (inv != null) {
            return inv;
        }
        cargs = oneValueAsItsList(n, cargs);
        // two values typed only when the query runs, which the SQL holds in two types that are never equal
        SqlExpr apart = heldApart(n, cargs);
        // nullable col-vs-col equality is NULL-SAFE (engine isEqualsFromFilter; task #62's equal-side arm)
        return apart != null ? apart : nullArms(n, cargs);
    }

    /** A year or a year-month on a side of an equality (the rule's javadoc, "PRECISION-AWARE"): the answer where
     *  the two sides' precisions or kinds give it; null where neither side is one, or the other side is typed only
     *  when the query runs. */
    static @com.legend.base.Nullable SqlExpr partialDates(TypedNativeCall n, List<SqlExpr> args) {
        Integer p0 = Scalars.partialPrecision(EqForm.held(n.args().get(0)));
        Integer p1 = Scalars.partialPrecision(EqForm.held(n.args().get(1)));
        if (p0 != null || p1 != null) {
            if (Objects.equals(p0, p1)) {
                return new SqlExpr.Call(SqlFn.EQUAL, args);
            }
            int o = p0 != null ? 1 : 0;
            Type other = EqForm.held(n.args().get(o)).info().type();
            // a year or a year-month COMPUTED (date(1973), a partial's datePart, a partial moved by years or by
            // months) is typed the abstract Date and carried, as the literal is, as the text it prints
            // (TEMPORAL_TEXT): the two texts are compared, equal at the same precision and value alone. Until the
            // closing batch of the edition program's step 6 "a partial is a literal only" answered false here with
            // no read (measured 2026-11-27: %1973 == date(1973) false where an assert of the two passes; six of
            // legend-pure's own date tests, on every database)
            if (other == Type.Primitive.DATE && (p0 == null || p1 == null)
                    && carriedAs(args.get(o), SqlType.Scalar.TEMPORAL_TEXT)) {
                return new SqlExpr.Call(SqlFn.EQUAL, args);
            }
            // Covers both a full-precision opposite side AND a
            // different-precision partial (whose static type is
            // also Date) — never equal.
            if (isFullPrecisionDate(other)) {
                return new SqlExpr.BoolLit(false);
            }
            // A Date is never equal to a NON-date kind — the
            // string carrier must not leak into '2014'=='2014'
            // being true (audit). Any stays dynamic (fall through).
            if (!PlatformTypes.isAny(other)) {
                return new SqlExpr.BoolLit(false);
            }
        }
        return null;
    }

    /** The two sides as the database compares them: each on the wire type the other gives it ({@link CastPolicy}),
     *  and a literal side meeting a variant-carried side joined to it there (the spelling carrier's equality by
     *  emission left with track L's L2, 2026-10-29: a mixed value is tagged). */
    static List<SqlExpr> wired(TypedNativeCall n, List<SqlExpr> sides) {
        return VariantShapes.alignLiteralToJson(n.args(), List.of(
                CastPolicy.comparisonWireOperand(n.args().get(0), sides.get(0), n.args().get(1)),
                CastPolicy.comparisonWireOperand(n.args().get(1), sides.get(1), n.args().get(0))));
    }

    /** One value against a value the SQL carries as a list: the value as the list of it, so the two are compared as
     *  lists (equal where the list holds that one value; until the edition program's step 6 a value was compared
     *  with an array, which a database refuses). By the SQL fact, never the declared multiplicity: a to-many
     *  navigation's column is one value a row. Any other pair as given. */
    static List<SqlExpr> oneValueAsItsList(TypedNativeCall n, List<SqlExpr> sides) {
        boolean list0 = aList(sides.get(0));
        boolean list1 = aList(sides.get(1));
        return list0 != list1 && Scalars.isToOne(n.args().get(list0 ? 1 : 0))
                ? List.of(PureSql.asList(sides.get(0), list0), PureSql.asList(sides.get(1), list1)) : sides;
    }

    /**
     * TWO VALUES TYPED ONLY WHEN THE QUERY RUNS, HELD IN TWO TYPES THAT ARE NEVER EQUAL (step 6B, ahead of slice 3,
     * 2026-11-28): a side declared {@code Number}, {@code Any} or the abstract {@code Date} is compared by the type
     * it holds (AGENTS.md, "Types known only at run time"), and the SQL type each side is carried in says which that
     * is. An exact number against a Float, a number against a text, a day against a date-time: false, both sides
     * still evaluated ({@link #neverEqualButEvaluated}); two that may both hold no value, or two lists: the same only
     * where both are empty ({@link #sameOnlyWhereBothEmpty}). Until then the database's own {@code =} compared them
     * (measured: {@code let a = 1->cast(@Any); let b = '1'->cast(@Any); $a == $b} answered true on DuckDB and H2,
     * where the same comparison written without the lets answers false).
     *
     * <p>Null, the comparison as it was, where ONE side is a written literal (a number literal reads as the type of
     * the value it is written against: {@code compiler.spec.NumberLiterals}), where neither side is typed at run
     * time (the type-checker and {@link HeldKinds} have ruled the pair), or where a side's carrier names no one
     * type (JSON, a date as its text, a tagged value: their own comparisons).
     */
    private static @com.legend.base.Nullable SqlExpr heldApart(TypedNativeCall n, List<SqlExpr> sides) {
        if (n.pos() == null) {
            return null;   // a comparison lite writes itself (a mapping's translation, a milestoning filter): as HeldKinds
        }
        TypedSpec l = n.args().get(0);
        TypedSpec r = n.args().get(1);
        // two WRITTEN values that reach here in two types are two the type-checker met as values typed at run time:
        // a let's cast is gone once the let is read where it is used (probed 2026-11-28: `let a = 1->cast(@Number);
        // let b = 1.0->cast(@Number); $a == $b` arrives as the literals 1 and 1.0, and no record of the comparison
        // having been kept for its types). A value read through such a let against a COLUMN is not caught here: the
        // literal rule below reads it as the column's type (review 4 of slice 3a, note 9: open)
        boolean bothWritten = literal(l) && literal(r);
        if (!bothWritten && !(typedAtRunTime(l) || typedAtRunTime(r))) {
            return null;
        }
        // each side's kind where the query's own TEXT names it (MixedEncoding.kindThroughUpcasts: its Pure type, the
        // value under an upcast, through a filter), and whether two kinds can be equal by the product's number rule.
        // A column's kind is its column's, and two columns are HeldKinds' to refuse, not this rule's to answer; a
        // conditional's or arithmetic's SQL type is a promotion of several kinds, never read as one (review 5 of
        // slice 3, blocker 1 and note 6). No kind named: the comparison as it was
        String left = MixedEncoding.kindThroughUpcasts(l);
        String right = MixedEncoding.kindThroughUpcasts(r);
        if (left == null || right == null || KindFamilies.EXACT_TOGETHER.canEqual(left, right)) {
            return null;
        }
        // a NUMBER literal the query writes against a value of the other number family reads as that family where
        // it is exact there (the literal rule, HeldKinds.readsAs); two literals never do
        if (!bothWritten && MixedEncoding.numberTypePlace(left) >= 0 && MixedEncoding.numberTypePlace(right) >= 0
                && (HeldKinds.readsAs(l, right) || HeldKinds.readsAs(r, left))) {
            return null;
        }
        if (aList(sides.get(0)) || aList(sides.get(1))) {
            return sameOnlyWhereBothEmpty(holdsNothing(l, sides.get(0)), holdsNothing(r, sides.get(1)));
        }
        return mayHoldNoValue(l, sides.get(0)) && mayHoldNoValue(r, sides.get(1))
                ? sameOnlyWhereBothEmpty(isNone(sides.get(0)), isNone(sides.get(1)))
                : neverEqualButEvaluated(sides.get(0), sides.get(1));
    }

    /** Whether {@code side} is the WRITTEN empty list: {@code []}, and {@code []} read as a type
     *  ({@code []->cast(@Integer)}), which is the written empty list still -- its SQL is no list at all, and
     *  compared as a value with a computed list that holds nothing it answered false (measured 2026-11-28:
     *  {@code []->cast(@Integer) == [1, 2]->filter(x | $x > 5)} false on DuckDB and SQLite; found where an assert of
     *  the two became the product's comparison, step 6B's slice 6). */
    private static boolean writtenEmpty(TypedSpec side) {
        return side instanceof TypedCollection c ? c.elements().isEmpty()
                : side instanceof com.legend.compiler.spec.typed.TypedCast cast && writtenEmpty(cast.source());
    }

    private static boolean nilList(TypedSpec side) {
        return PlatformTypes.isNil(side.info().type()) && side.info().multiplicity().isMany();
    }

    /** Whether {@code side}, lowered as {@code lowered}, holds nothing: a list the SQL holds as a list by its length
     *  (a NULL list none), a tagged list by its size, any other value by its absence -- chosen by what the SQL
     *  holds, never by the side's declared multiplicity (a to-many navigation's column is one value a row; review 4
     *  of slice 3a, note 6). */
    static SqlExpr holdsNothing(TypedSpec side, SqlExpr lowered) {
        if (lowered instanceof SqlExpr.TaggedList) {
            return Scalars.emptiness(side, lowered);
        }
        // (a list of no stated SQL type -- the empty list through a filter -- is the NULL list, read by its absence:
        // read by its length, SQLite never evaluated a source that raises, and []->toOne() through a filter answered
        // false where it raises; measured 2026-11-28, review 5 of slice 3, note 10, tried and withdrawn)
        return aList(lowered) ? Scalars.noElements(CollectionLanes.compacted(side, lowered)) : isNone(lowered);
    }

    /**
     * A MEMBERSHIP TEST'S TWO SIDES, READ BY THE ONE EQUALITY (step 6B, slice 5, 2026-11-28): {@code contains},
     * {@code in} and {@code indexOf} ask whether some element of a list is the same value as a needle, which is the
     * equality rule's question (AGENTS.md: "{@code ==}, {@code !=}, {@code in}, {@code contains}, {@code indexOf} ...
     * all hold to it"). Until this slice their rules asked the database's own membership with none of the readings
     * {@link #equal} makes; measured: two values declared {@code Number} holding an Integer and a Float were found
     * in one another by {@code contains}, a day was found among date-times under the abstract {@code Date}, and a
     * date built to the hour met a held date-time as a text and failed when the query ran.
     *
     * @param never  where the rule answers "no element is the needle" by the two sides' kinds: a Boolean that is
     *               false and still evaluates both sides ({@link #neverAmongButEvaluated}); else null
     * @param list   the list as the membership reads it (date-times by their instants where the needle is one)
     * @param needle the needle as the membership reads it
     */
    record Member(@com.legend.base.Nullable SqlExpr never, SqlExpr list, SqlExpr needle) {
    }

    /** {@link Member} of {@code list} and {@code needle} under the product's own rule. The kinds are read as
     *  {@link #heldApart} reads them: where a side is typed only when the query runs and the query's text names
     *  both kinds; a number literal the query writes still reads as the other family where it is exact there. */
    static Member member(TypedNativeCall n, TypedSpec listSpec, SqlExpr list, TypedSpec needleSpec, SqlExpr needle) {
        // (two WRITTEN sides that reach here in two kinds are two the type-checker met as values typed at run time,
        // their upcasts gone: heldApart's own reading)
        if (EqTagged.apartByPrecision(listSpec, needleSpec)) {
            return new Member(neverAmongButEvaluated(List.of(aList(list) ? Scalars.noElements(list) : list, needle),
                    false), list, needle);
        }
        boolean bothWritten = literal(listSpec) && literal(needleSpec);
        // (only a membership the QUERY's author wrote, as heldApart reads == : one in a function's body is the
        // function's, its literals read against the caller's value by the literal rule where the call is typed --
        // `f(v: Float[1]) { $v->in([0, 1]) }` called as f(1.0) arrives here as two literals of two families, the
        // whole numbers left as written because every database reads them as the Float exactly. Read as "two kinds
        // named by the text" it answered false; LiteralRuleAnswersTest, the first full round of slice 5)
        if (n.pos() != null && (bothWritten || typedAtRunTime(listSpec) || typedAtRunTime(needleSpec))) {
            String elements = MixedEncoding.kindOfElements(listSpec);
            String sought = MixedEncoding.kindThroughUpcasts(needleSpec);
            boolean numbers = elements != null && sought != null && MixedEncoding.numberTypePlace(elements) >= 0
                    && MixedEncoding.numberTypePlace(sought) >= 0;
            if (elements != null && sought != null && !KindFamilies.EXACT_TOGETHER.canEqual(elements, sought)
                    && (bothWritten || !(numbers && (HeldKinds.readsAs(needleSpec, elements)
                            || HeldKinds.readsAs(listSpec, sought))))) {
                // (false, the list and the needle still evaluated: the list by its emptiness, never as a text --
                // not every database casts a list to one; the review of slice 5, finding 4)
                return new Member(neverAmongButEvaluated(List.of(aList(list) ? Scalars.noElements(list) : list,
                        needle), false), list, needle);
            }
        }
        // two dates of which one is typed the abstract Date: by their forms, as == and hasSameElements read two such
        // (datesByTheirForms; until 2026-11-29 a membership read them as they were held, and a day's text met a
        // date-time the database holds)
        if (datesReadByTheirForms(listSpec.info().type(), needleSpec.info().type()) && !EqForm.heldAlike(list, needle)) {
            SqlExpr forms = EqForm.dateForms(list);
            SqlExpr form = EqForm.dateFormOf(needle);
            if (forms != null && form != null) {
                // (stated a list of texts: what reads the membership asks whether its list is one)
                return new Member(null, new SqlExpr.Cast(forms, new SqlType.Array(SqlType.Scalar.VARCHAR),
                        SqlExpr.Reason.OPERATOR), form);
            }
        }
        // a date-time carried as its written text against ones the database holds: by their instants, as == reads
        // them (asInstants)
        if (carriedAs(needle, SqlType.Scalar.TEMPORAL_TEXT) && listOf(list, SqlType.Scalar.TIMESTAMP)) {
            return new Member(null, instantsOfHeld(list), SideEqualities.instantOfText(needle));
        }
        if (carriedAs(needle, SqlType.Scalar.TIMESTAMP) && listOf(list, SqlType.Scalar.TEMPORAL_TEXT)
                && listSpec.info().type() == Type.Primitive.DATE_TIME) {
            return new Member(null, instantsOfTexts(list), SideEqualities.instantOfHeld(needle));
        }
        // (a date-time carried as its text among date-times carried as theirs, both sides declared DateTime: by
        // their instants too, as == reads two such -- asInstants; a list of one the SQL writes as its one value)
        if (carriedAs(needle, SqlType.Scalar.TEMPORAL_TEXT) && needleSpec.info().type() == Type.Primitive.DATE_TIME
                && listSpec.info().type() == Type.Primitive.DATE_TIME) {
            if (listOf(list, SqlType.Scalar.TEMPORAL_TEXT)) {
                return new Member(null, instantsOfTexts(list), SideEqualities.instantOfText(needle));
            }
            if (carriedAs(list, SqlType.Scalar.TEMPORAL_TEXT)) {
                return new Member(null, SideEqualities.instantOfText(list), SideEqualities.instantOfText(needle));
            }
        }
        // (a list of ONE the SQL writes as its one value: the two values by their instants, as == reads them)
        if (carriedAs(needle, SqlType.Scalar.TEMPORAL_TEXT) && carriedAs(list, SqlType.Scalar.TIMESTAMP)) {
            return new Member(null, SideEqualities.instantOfHeld(list), SideEqualities.instantOfText(needle));
        }
        if (carriedAs(needle, SqlType.Scalar.TIMESTAMP) && carriedAs(list, SqlType.Scalar.TEMPORAL_TEXT)) {
            return new Member(null, SideEqualities.instantOfText(list), SideEqualities.instantOfHeld(needle));
        }
        return new Member(null, list, needle);
    }

    /** The LIST of a membership test {@code n} ({@code contains}'s first argument, {@code in}'s second), or null
     *  where {@code n} is neither: the side whose rows a database with no list membership reads
     *  ({@link #amongRows}). */
    static @com.legend.base.Nullable TypedSpec membershipList(TypedNativeCall n) {
        if (n.args().size() != 2) {
            return null;
        }
        return com.legend.builtin.Pure.AT_COLLECTION_CONTAINS.contains(n.callee().id()) ? n.args().get(0)
                : com.legend.builtin.Pure.AT_COLLECTION_IN.contains(n.callee().id()) ? n.args().get(1) : null;
    }

    /**
     * A MEMBERSHIP WITH ITS LIST'S ROWS RIDING (step 6B, slice 6): {@code lowered} is the product's lowering of a
     * {@code contains} or an {@code in} whose list side is bound once to a statement's column, {@code rows} that
     * side's typed rows. The membership node the rule wrote keeps its two values and carries the rows beside them
     * ({@code SqlExpr.Membership.rows}), as the "same values" instruction carries its sides' rows: a database with
     * a list membership writes the two values, one without reads the needle among the rows. Anything the rule wrote
     * that is no membership of two values (never a member by the kinds, a comparator's filter, a mixed list's) is
     * left as it is.
     */
    static SqlExpr amongRows(SqlExpr lowered, com.legend.sql.SqlQuery rows) {
        if (lowered instanceof SqlExpr.Membership m && m.rows() == null) {
            return new SqlExpr.Membership(m.needle(), m.collection(), new SqlExpr.ScalarSubquery(rows));
        }
        if (lowered instanceof SqlExpr.Call guard && guard.fn() == SqlFn.COALESCE && guard.args().size() == 2
                && guard.args().get(0) instanceof SqlExpr.Membership m && m.rows() == null) {
            return SqlExpr.Call.of(SqlFn.COALESCE, new SqlExpr.Membership(m.needle(), m.collection(),
                    new SqlExpr.ScalarSubquery(rows)), guard.args().get(1));
        }
        return lowered;
    }

    private static boolean typedAtRunTime(TypedSpec side) {
        Type t = side.info().type();
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE || PlatformTypes.isAny(t);
    }

    private static boolean literal(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCInteger
                || side instanceof com.legend.compiler.spec.typed.TypedCFloat
                || side instanceof com.legend.compiler.spec.typed.TypedCDecimal
                || side instanceof com.legend.compiler.spec.typed.TypedCString
                || side instanceof com.legend.compiler.spec.typed.TypedCBoolean
                || side instanceof com.legend.compiler.spec.typed.TypedCDate
                // (a written list of written values: one that holds a column or a computation is a value, against
                // which a written number still reads as its type)
                || side instanceof TypedCollection c && !c.elements().isEmpty()
                        && c.elements().stream().allMatch(Equalities::literal);
    }

    /**
     * Whether {@code n}'s two sides, one of them declared {@code Number} (a type the value fills in when the query
     * runs), are each held by the SQL as a typed list of ONE plain kind, the two of
     * one family ({@link SideEqualities#heldInOneKind}: the kind under each side's upcast, by the product's number
     * rule): such sides are compared as the two values, by the one "same values" instruction, wherever the
     * comparison stands (step 6B, slice 3: {@code [1, 2]->cast(@Number) == [1D, 2D]->cast(@Number)}). The planner
     * stands aside for the same pairs by the same reading ({@code planner.RootComparison}). Two families never
     * reach the instruction ({@link #heldApart} answered them); a list that holds several types is a tagged list,
     * no plain one (part 2).
     */
    static boolean heldAsOneKind(TypedNativeCall n, List<SqlExpr> sides) {
        return n.args().size() == 2 && sides.size() == 2 && plainList(sides.get(0)) && plainList(sides.get(1))
                && SideEqualities.heldInOneKind(n.args().get(0), n.args().get(1));
    }

    /**
     * The false of two sides that hold two types, both sides still evaluated ({@code TypedRunTimeComparison
     * .answeredNeverEqual}): each side's text behind a mark of its own, compared -- two texts that differ at their
     * first character, so the answer is false whatever the sides hold, and no database can know that without
     * computing them; a side that holds no value makes the comparison NULL, which is false too. A constant false
     * here would let the database, and lite, leave a side unevaluated, and an error it raises unraised.
     */
    /** {@code side} as one value a text can be made of: a value carried with its kind, by its variant. */
    private static SqlExpr read(SqlExpr side) {
        return MixedEncoding.unwrapVariant(side) instanceof SqlExpr.Tagged t ? EqTagged.asVariant(t) : side;
    }

    static SqlExpr neverEqualButEvaluated(SqlExpr left, SqlExpr right) {
        SqlExpr l = SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("l"), new SqlExpr.Cast(read(left),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR));
        SqlExpr r = SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("r"), new SqlExpr.Cast(read(right),
                SqlType.Scalar.VARCHAR, SqlExpr.Reason.OPERATOR));
        return SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.EQUAL, l, r), new SqlExpr.BoolLit(false));
    }

    /**
     * Two sides of two types, which are never equal -- unless BOTH hold no value, which are ({@code [] == []} is
     * true): each side's "none, or some" as one character, the two joined and compared with "none, none".
     * {@code leftNone} and {@code rightNone} say whether each side holds no value ({@link #isNone} of one value or
     * of a list's fold, {@code Scalars.emptiness} of a list where it stands). Each is written once and read, so a
     * side that fails raises; no text is made of a value, so a side may hold anything.
     */
    static SqlExpr sameOnlyWhereBothEmpty(SqlExpr leftNone, SqlExpr rightNone) {
        return SqlExpr.Call.of(SqlFn.EQUAL, SqlExpr.Call.of(SqlFn.CONCAT, noneOrSome(leftNone), noneOrSome(rightNone)),
                new SqlExpr.StringLit("nn"));
    }

    /** {@code none}, whether a side holds no value, as one character: {@code n}, or {@code v}. */
    static SqlExpr noneOrSome(SqlExpr none) {
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(none, new SqlExpr.StringLit("n"))),
                new SqlExpr.StringLit("v"), SqlExpr.Reason.OPERATOR);
    }

    /** Whether {@code value}, one SQL value, is no value. */
    static SqlExpr isNone(SqlExpr value) {
        return SqlExpr.Call.of(SqlFn.IS_NULL, value);
    }

    /** {@link #neverEqualButEvaluated} for a membership or an index of two types ({@code in}, {@code contains},
     *  {@code indexOf}): false, or -1 for {@code index}, each of {@code singles} -- the single values among the
     *  comparison's sides -- still evaluated, their texts joined behind a mark and compared with another. */
    static SqlExpr neverAmongButEvaluated(List<SqlExpr> singles, boolean index) {
        SqlExpr read = new SqlExpr.StringLit("l");
        for (SqlExpr single : singles) {
            read = SqlExpr.Call.of(SqlFn.CONCAT, read, new SqlExpr.Cast(read(single), SqlType.Scalar.VARCHAR,
                    SqlExpr.Reason.OPERATOR));
        }
        SqlExpr never = SqlExpr.Call.of(SqlFn.COALESCE, SqlExpr.Call.of(SqlFn.EQUAL, read, new SqlExpr.StringLit("r")),
                new SqlExpr.BoolLit(false));
        return !index ? never : new SqlExpr.Case(List.of(new SqlExpr.Case.When(never, new SqlExpr.IntLit(0))),
                new SqlExpr.IntLit(-1), SqlExpr.Reason.OPERATOR);
    }

    /** Whether {@code e}'s SQL type is known to be a list of {@code element}. */
    private static boolean listOf(SqlExpr e, SqlType element) {
        // (through "or the empty list": a side bound once whose list may be none reads as the list it is)
        if (e instanceof SqlExpr.Call or && or.fn() == SqlFn.COALESCE && !or.args().isEmpty()) {
            return listOf(or.args().get(0), element);
        }
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof SqlType.Array a
                && a.element() == element;
    }

    /** A list of date-times carried as their written texts, each read as the instant it writes
     *  ({@link SideEqualities#instantOfText}). */
    private static SqlExpr instantsOfTexts(SqlExpr texts) {
        return InstanceEquality.equalValues(texts, SqlType.Scalar.VARCHAR, SideEqualities::instantOfText, () -> "_dtx");
    }

    /** A list of dates carried as their written texts, each read as the instant it writes where it is written with
     *  a time and as no value otherwise ({@link SideEqualities#instantOfTextOrNone}). */
    private static SqlExpr instantsWhereWritten(SqlExpr texts) {
        return InstanceEquality.equalValues(texts, SqlType.Scalar.VARCHAR, SideEqualities::instantOfTextOrNone,
                () -> "_dtx");
    }

    /** A list of date-times the database holds, each as the instant compared with one read from its text
     *  ({@link SideEqualities#instantOfHeld}). */
    private static SqlExpr instantsOfHeld(SqlExpr held) {
        // (the element stated as the TIMESTAMP it is: the dialect's cast reads a value of no stated type as a text)
        return InstanceEquality.equalValues(held, SqlType.Scalar.TIMESTAMP, SideEqualities::instantOfHeld, () -> "_dth");
    }

    /** The two sides where a date-time carried as its written text (or a list of such texts) meets one the database
     *  holds as a TIMESTAMP (or a list of them), each read as its instant, in the order given; null where the sides
     *  are no such pair. One value against a list is the list of that value. Two lists of texts are among the
     *  forms where both sides are declared DateTime, and two SINGLE texts both declared DateTime, by their instants
     *  (a year or a year-month, typed the abstract Date, is compared by the rule above this call). An instant finer
     *  than the database's TIMESTAMP holds is refused by name where it is read ({@code instantOfText}'s cast), as in
     *  every arm here: two such texts, the same to the letter, were "equal" as texts before the arm read them. */
    private static @com.legend.base.Nullable List<SqlExpr> asInstants(TypedNativeCall n, List<SqlExpr> args) {
        SqlExpr l = args.get(0);
        SqlExpr r = args.get(1);
        boolean lTexts = listOf(l, SqlType.Scalar.TEMPORAL_TEXT);
        boolean rTexts = listOf(r, SqlType.Scalar.TEMPORAL_TEXT);
        if (lTexts && rTexts) {
            // two lists of texts: by their instants where BOTH sides are declared DateTime -- such a list holds
            // date-times alone, each written to the hour or finer (review 5 of slice 3, blocker 2: the planner's own
            // statement read these as instants, and compared as texts '...T14' never equalled '...T14:00'). Under any
            // other declaration a list of texts may hold a year or a year-month, which is no instant, and the two
            // are compared as the texts they are
            return n.args().get(0).info().type() == Type.Primitive.DATE_TIME
                    && n.args().get(1).info().type() == Type.Primitive.DATE_TIME
                    ? List.of(instantsOfTexts(l), instantsOfTexts(r)) : null;
        }
        // (one list of texts against held date-times: read as instants whatever the side is declared -- restricting
        // the arm to sides declared DateTime, review 6's note 1, was tried and withdrawn: it left a Date-declared
        // list of date-time texts to the database's `=`, which answered false. Under the abstract Date a text may be
        // a year or a day, which is no instant and equals none: it reads as no value there, instantOfTextOrNone --
        // until slice 5 it was read as an instant too, and the query failed)
        // (ONE date-time written as its text beside a list of such texts, both sides declared DateTime: the list of
        // its instant against the list's -- review 7 of slice 3: the planner stands aside for the pair, and compared
        // as texts '...T14' never equalled '...T14:00')
        if (lTexts != rTexts && carriedAs(lTexts ? r : l, SqlType.Scalar.TEMPORAL_TEXT)
                && n.args().get(0).info().type() == Type.Primitive.DATE_TIME
                && n.args().get(1).info().type() == Type.Primitive.DATE_TIME) {
            SqlExpr one = PureSql.asList(SideEqualities.instantOfText(lTexts ? r : l), false);
            return lTexts ? List.of(instantsOfTexts(l), one) : List.of(one, instantsOfTexts(r));
        }
        if (lTexts != rTexts) {
            boolean dateTimes = n.args().get(lTexts ? 0 : 1).info().type() == Type.Primitive.DATE_TIME;
            SqlExpr a = lTexts ? (dateTimes ? instantsOfTexts(l) : instantsWhereWritten(l)) : heldInstants(l, dateTimes);
            SqlExpr b = rTexts ? (dateTimes ? instantsOfTexts(r) : instantsWhereWritten(r)) : heldInstants(r, dateTimes);
            return a == null || b == null ? null : List.of(a, b);
        }
        // (TWO single date-times, each carried as its written text, both sides declared DateTime: by their instants
        // -- a compatibility door's comparison reads the written precision as part of the value. Until step 6B's
        // slice 5 no arm read this pair, and date(2020, 1, 1, 10) == date(2020, 1, 1, 10, 0) compared the texts
        // '...T10' and '...T10:00': false, where the same two as a list each, or one of them written, answered true)
        if (carriedAs(l, SqlType.Scalar.TEMPORAL_TEXT) && carriedAs(r, SqlType.Scalar.TEMPORAL_TEXT)
                && n.args().get(0).info().type() == Type.Primitive.DATE_TIME
                && n.args().get(1).info().type() == Type.Primitive.DATE_TIME) {
            return List.of(SideEqualities.instantOfText(l), SideEqualities.instantOfText(r));
        }
        // (one text against a LIST of held date-times: the list of its instant against the list's)
        int t = carriedAs(l, SqlType.Scalar.TEMPORAL_TEXT) ? 0 : 1;
        if (carriedAs(args.get(t), SqlType.Scalar.TEMPORAL_TEXT) && listOf(args.get(1 - t), SqlType.Scalar.TIMESTAMP)) {
            SqlExpr a = PureSql.asList(SideEqualities.instantOfText(args.get(t)), false);
            return t == 0 ? List.of(a, instantsOfHeld(r)) : List.of(instantsOfHeld(l), a);
        }
        return textAgainstHeld(args);
    }

    /** One date-time carried as its written text against one the database holds as a TIMESTAMP, each as its
     *  instant, in the order given; null where the sides are no such pair. */
    static @com.legend.base.Nullable List<SqlExpr> textAgainstHeld(List<SqlExpr> args) {
        int t = carriedAs(args.get(0), SqlType.Scalar.TEMPORAL_TEXT) ? 0 : 1;
        if (!carriedAs(args.get(t), SqlType.Scalar.TEMPORAL_TEXT)
                || !carriedAs(args.get(1 - t), SqlType.Scalar.TIMESTAMP)) {
            return null;
        }
        SqlExpr a = SideEqualities.instantOfText(args.get(t));
        SqlExpr b = SideEqualities.instantOfHeld(args.get(1 - t));
        return t == 0 ? List.of(a, b) : List.of(b, a);
    }

    /** {@link #instantListOf} of the held {@code side}; where the texts beside it are read as "no instant" for a
     *  year or a day ({@code !dateTimes}: {@link #instantsWhereWritten} leaves a NULL for one), with its own empty
     *  slots dropped -- a held side's NULL is an element that is not there, the texts' NULL an element that is no
     *  instant, and a database that compares two lists calls two NULLs in one place the same (the review of slice
     *  5, finding 5: a year against an optional date-time that held nothing answered true). */
    private static @com.legend.base.Nullable SqlExpr heldInstants(SqlExpr side, boolean dateTimes) {
        SqlExpr held = instantListOf(side);
        return held == null || dateTimes ? held : new SqlExpr.CompactList(held);
    }

    /** {@code side}, met beside a list of date-times carried as their written texts, as the list of instants it is:
     *  a list of held date-times each as its instant, one held date-time as the list of its instant; null where it
     *  is neither (the comparison is then as it was). */
    private static @com.legend.base.Nullable SqlExpr instantListOf(SqlExpr side) {
        if (listOf(side, SqlType.Scalar.TIMESTAMP)) {
            return instantsOfHeld(side);
        }
        return carriedAs(side, SqlType.Scalar.TIMESTAMP)
                ? PureSql.asList(SideEqualities.instantOfHeld(side), false) : null;
    }

    /** Whether {@code e}'s SQL type is known to be {@code type}. */
    static boolean carriedAs(SqlExpr e, SqlType type) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() == type;
    }

    /** A date type whose VALUES are always full-precision (columns, full literals). */
    private static boolean isFullPrecisionDate(Type t) {
        return t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME
                || t == Type.Primitive.DATE;
    }

    /** Equality where a side is a tagged value or a tagged list (track L); null where neither is. */
    static @com.legend.base.Nullable SqlExpr taggedEquality(TypedSpec s0, SqlExpr a, TypedSpec s1, SqlExpr b,
            KindFamilies families) {
        if (a instanceof SqlExpr.Tagged x && b instanceof SqlExpr.Tagged y) {
            return TaggedLists.sameElement(x, y, families);
        }
        if (a instanceof SqlExpr.Tagged x) {
            return TaggedLists.sameElement(x, MixedEncoding.kindOfValue(s1, b), b, s1.info().type(), families);
        }
        if (b instanceof SqlExpr.Tagged y) {
            return TaggedLists.sameElement(y, MixedEncoding.kindOfValue(s0, a), a, s0.info().type(), families);
        }
        SqlExpr.TaggedList la = Scalars.asTaggedList(s0, a);
        SqlExpr.TaggedList lb = Scalars.asTaggedList(s1, b);
        if (la != null && lb != null) {
            return sameTaggedLists(s0, la, s1, lb, families);
        }
        if (la != null || lb != null) {
            // a mixed list against a list of ONE kind: equal where every element is of that kind and equals the
            // other's at its index (a kind the mixed list has no channel for is never equal)
            SqlExpr.TaggedList tl = java.util.Objects.requireNonNull(la != null ? la : lb);
            TypedSpec otherSpec = la != null ? s1 : s0;
            SqlExpr other = la != null ? b : a;
            // a list of ONE declared kind that is not a literal collection (a String[*] variable, a map's result):
            // its kind is its element type's (the L1 audit, 2026-10-29)
            String kind = otherSpec instanceof TypedCollection ? null : MixedEncoding.kindOf(otherSpec);
            if (otherSpec instanceof TypedCollection oc && !oc.elements().isEmpty()) {
                // a row's cells (the Typer's rowCells collection, on the variant carrier for its NULL cells) are a
                // literal collection of static kinds: read as a tagged list, the two compare kind by kind
                if (other instanceof SqlExpr.ArrayLit oal && oal.elements().size() == oc.elements().size()) {
                    SqlExpr.TaggedList ot = MixedEncoding.taggedList(oc, oal.elements());
                    if (ot != null) {
                        return sameTaggedLists(la != null ? s0 : s1, tl, otherSpec, ot, families);
                    }
                }
                // a list of ONE static kind (one family: a date-time at any written precision is a DateTime)
                for (TypedSpec el : oc.elements()) {
                    String k = MixedEncoding.kindOf(el);
                    if (k == null || (kind != null && !kind.equals(MixedEncoding.family(k)))) {
                        kind = null;
                        break;
                    }
                    kind = MixedEncoding.family(k);
                }
            }
            if (kind != null) {
                return EqTagged.sameListOfKind(tl, kind, other, families);
            }
            if (variantList(other)) {
                // against a list on the VARIANT carrier (a row's cells read in a lambda, an Any value): the mixed
                // list joins it there, and the carrier's own equality decides (its kinds are JSON's: a number's
                // text, a string, a boolean; the lane the spelling carrier's list met it on)
                return SqlExpr.Call.of(SqlFn.EQUAL, la != null ? TaggedLists.asVariantList(la) : a,
                        lb != null ? TaggedLists.asVariantList(lb) : b);
            }
            throw new com.legend.error.NotImplementedException("a mixed list compared with a list whose"
                    + " elements' kind is not static and that is not on the variant carrier: not lowered");
        }
        return null;
    }

    /** Two mixed lists are the same list. Two lists WRITTEN IN THE QUERY with every element present compare position
     *  by position, no list in the SQL ({@link TaggedLists#sameWrittenLists}); two lists in their own order whose
     *  families are each one array compare array by array (no lambda: every database); any other pair element by
     *  element. */
    private static SqlExpr sameTaggedLists(TypedSpec s0, SqlExpr.TaggedList la, TypedSpec s1, SqlExpr.TaggedList lb,
            KindFamilies families) {
        if (everyElementWritten(s0) && everyElementWritten(s1)) {
            SqlExpr written = TaggedLists.sameWrittenLists(la, lb, families);
            if (written != null) {
                return written;
            }
        }
        return la.identityPositions() && lb.identityPositions() && TaggedLists.oneChannelPerFamily(families, la, lb)
                ? TaggedLists.sameListByKinds(la, lb) : EqTagged.sameLists(la, lb, families);
    }

    /** Whether the SQL carries {@code e} as a list of plain typed values: an array whose elements are a scalar type
     *  that is the value itself (no JSON, no Decimal or date written as its text). */
    private static boolean plainList(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof SqlType.Array a
                && (a.element() instanceof SqlType.Decimal || a.element() instanceof SqlType.Scalar s
                        && s != SqlType.Scalar.JSON && s != SqlType.Scalar.DECIMAL_TEXT
                        && s != SqlType.Scalar.TEMPORAL_TEXT);
    }

    /** The type of {@code side}'s VALUES: its own; or, where it is ROWS READ AS VALUES, their one column's. A store's
     *  rows mapped to one value each ({@code p::Party.all()->map(p | $p.name)}) reach the lowering, once the store
     *  is resolved, as a relation of one column and many rows: a list of that column's values, no table (the
     *  planner's reading, {@code RootComparison.valueType}). */
    static Type valueType(TypedSpec side) {
        Type t = side.info().type();
        return side.info().multiplicity().isMany() && Type.schemaView(t) instanceof Type.RelationType rows
                && rows.columns().size() == 1 ? rows.columns().get(0).type() : t;
    }

    /** Whether the lowering states no SQL type for {@code e} (a sub-query's value). */
    private static boolean unstated(SqlExpr e) {
        return !(e.type() instanceof com.legend.sql.TypeFact.Typed);
    }

    /** Whether the SQL carries {@code e} as a list: its type says an array. */
    static boolean aList(SqlExpr e) {
        return e.type() instanceof com.legend.sql.TypeFact.Typed t && t.type() instanceof SqlType.Array;
    }

    /** A collection written in the query whose every element is exactly one value: its length is its element count
     *  (an element that may be empty, {@code [$optional, 'a']}, leaves the length to the run). */
    private static boolean everyElementWritten(TypedSpec list) {
        return list instanceof TypedCollection c && !c.elements().isEmpty()
                && c.elements().stream().allMatch(Scalars::isToOne);
    }

    /** A list on the variant carrier: typed JSON or an array of JSON, or a literal array of variant-wrapped
     *  elements (a row's cells as the Typer synthesizes them). */
    static boolean variantList(SqlExpr e) {
        if (e.type() instanceof com.legend.sql.TypeFact.Typed t
                && (t.type() == SqlType.Scalar.JSON
                        || (t.type() instanceof SqlType.Array a && a.element() == SqlType.Scalar.JSON))) {
            return true;
        }
        return e instanceof SqlExpr.ArrayLit al && !al.elements().isEmpty()
                && al.elements().stream().allMatch(MixedEncoding::variantWrapped);
    }

    /** Engine isEqualsFromFilter (dbExtension.pure:926-930): equality
     * of two NULLABLE COLUMNS is NULL-SAFE — pure empty==empty is TRUE
     * ({@code a = b OR (a is null AND b is null)}, the
     * testConsistencyWithNulls col-to-col golden). Approximated by
     * operand shape (both plain columns, both optional operands) — the
     * engine's callingFromFilter flag has no analog at this layer; the
     * corpus goldens referee. Anything else stays the bare EQUAL. */
    static SqlExpr nullArms(
            com.legend.compiler.spec.typed.TypedNativeCall n,
            java.util.List<SqlExpr> ops) {
        // POSITION-BLIND (engine nullSafeEqualsOperation case 5: both
        // lower bounds 0 → nullSafeEqual, no position gate — witness
        // testProjectEqualityOnNullableColumns, where the equality sits
        // in a PROJECT column); the operands' own multiplicities decide.
        // A verbatim context (the mapping's own definition) rewrites the
        // result to plain '=' at the Lowerer ({@link NullSemantics#verbatim}).
        // A NULL-literal operand (an empty value, as a NULL constant's
        // column reads once inlined): pure x == [] IS the absence test, and
        // [] == [] is TRUE -- a bare '=' with a NULL is never TRUE (#SQL's
        // SELECT NULL INTERSECT SELECT NULL, two NULLs equal, answered no
        // row). Null-safe, so that a verbatim context and the legacy
        // null-unsafe mode still write the engine's '='.
        if (ops.size() == 2
                && (ops.get(0) instanceof SqlExpr.NullLit || ops.get(1) instanceof SqlExpr.NullLit)) {
            return new SqlExpr.Call(SqlFn.NULL_SAFE_EQUAL, ops);
        }
        if (n.args().size() == 2) {
            // two whole Variants, or a Variant and an Any the plan cannot see, or a Variant among other values: only
            // identity decides (register S401), refused by name (VariantEquality.between; its DISJOINT pairs the
            // Lowerer folds before this, InstanceEquality.disjointAnswer)
            com.legend.compiler.spec.typed.VariantEquality.between(n.args().get(0), n.args().get(1));
        }
        if (ops.size() == 2
                && ops.get(0) instanceof SqlExpr.Column
                && ops.get(1) instanceof SqlExpr.Column
                && NullSemantics.isOptional(n.args().get(0).info().multiplicity())
                && NullSemantics.isOptional(n.args().get(1).info().multiplicity())) {
            return new SqlExpr.Call(SqlFn.NULL_SAFE_EQUAL, ops);
        }
        // an OPTIONAL parameter's equality is null-safe: its absence equals
        // an empty side (the engine's optionalVarPlaceHolderOperationSelector,
        // `col is null` when the value is absent, `col = value` when present;
        // the legacy printer writes the same `is not distinct from`) -- unless an
        // enumeration is compared: that routes the engine's enum machinery and
        // never becomes nullSafeEqual (enumInvolved below)
        if (ops.size() == 2 && !NullSemantics.enumInvolved(n)
                && ops.stream().anyMatch(o -> o instanceof SqlExpr.PlanParam p && p.optional())) {
            return new SqlExpr.Call(SqlFn.NULL_SAFE_EQUAL, ops);
        }
        return new SqlExpr.Call(SqlFn.EQUAL, ops);
    }
}
