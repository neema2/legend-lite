// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.builtin.Comparisons;
import com.legend.builtin.Pure;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlType;
import java.util.List;
import java.util.Map;

/**
 * THE RULES OF THE COMPATIBILITY DOORS' COMPARISON FUNCTIONS, ALL OF THEM AND NOTHING ELSE (step 6B, slice 7,
 * 2026-11-28; the user: "Why does scalars have any compatibility code in it at all? Feels like we don't have the
 * proper guards and we don't have the right design/architecture layering?"). A comparison in legend-pure's or
 * legend-engine's code is a function of its own in lite's catalogue ({@code Pure.Lite.EQUAL_AS_WRITTEN} and its
 * siblings; {@code builtin.Comparisons.doors}), which the type-checker calls where it types that code. Each has its
 * rule here: an Integer, a Float and a Decimal THREE TYPES -- never equal inside a mixed list ({@code [3,
 * 'a']->contains(3D)} is false, {@code [3, 3D]->removeDuplicates()} keeps both) and, where their types are known
 * only when the query runs, compared by the database with nothing refused -- and a built date's WRITTEN PRECISION
 * part of its value (one built to the hour or the minute is never equal to a full date-time: run upstream
 * 2026-11-27; lite's own rule compares the two by their instant, register S399).
 *
 * <p>THE LAYERING, which {@code ComparisonDoorReadsRatchetTest} holds: lite's own rules ({@link Equalities},
 * {@link Scalars}) hold no step for a door and name none of this; a door's rule is whole here and calls the steps of
 * lite's rule that it shares, by name. No rule is handed "which door": the function is the rule. What is passed is
 * the one relation the mixed-list code needs, which kinds can be equal ({@link KindFamilies}). The two memberships
 * over a table's rows ({@code tdsContains}, {@code relation::in}) have no rule at any door: the store resolver, or
 * the relation quantifiers' lowering, writes them.
 *
 * <p>ALSO HERE, the rules of the editions' functions for where equal numbers of different types land in a sort and
 * in {@code max}, {@code min}, {@code greatest} and {@code least} ({@link #sortKeepingTies}, the extremes that keep a
 * tie's own element, {@link #extremeOfTwoInTheDatabasesType}), each a function of lite's catalogue the type-checker
 * writes where its edition means it, as it writes the comparisons (a sort's since P5, the rest since L4 of the
 * one-edition program, 2026-12-02: until then each door's table chose them, a row per function).
 */
final class AsWritten {

    private AsWritten() {
    }

    /** Each door's function to its rule, into the scalar lowering's table. A function of a family with no rule here
     *  is refused: a new door's function names its rule in this method. */
    static void register(Map<FunctionId, Scalars.Rule> rules) {
        for (FunctionId doors : Comparisons.doors()) {
            FunctionId lites = Comparisons.lites(doors);
            if (Comparisons.TDS_CONTAINS.contains(doors) || Comparisons.IN_RELATION.contains(doors)) {
                continue;
            }
            if (Comparisons.EQUAL.contains(doors) || Comparisons.EQ.contains(doors)) {
                rules.put(doors, AsWritten::equal);
            } else if (Comparisons.LESS_THAN.contains(doors) || Comparisons.LESS_THAN_EQUAL.contains(doors)
                    || Comparisons.GREATER_THAN.contains(doors) || Comparisons.GREATER_THAN_EQUAL.contains(doors)) {
                // an ordering as written is the ordering lite's own overload beside it writes (the rule is read when
                // the call is lowered: lite's is registered by then, whatever the order of registration)
                rules.put(doors, (n, args) -> Scalars.ruleOf(lites).apply(n, args));
            } else if (Comparisons.CONTAINS.contains(doors)) {
                rules.put(doors, AsWritten::contains);
            } else if (Comparisons.IN.contains(doors)) {
                rules.put(doors, lites.equals(FunctionId.of(Pure.IN__ANY_0_1__ANY_MANY))
                        ? Scalars.inOfOptionalRule(AsWritten::in) : AsWritten::in);
            } else if (Comparisons.INDEX_OF.contains(doors)) {
                rules.put(doors, AsWritten::indexOf);
            } else if (Comparisons.REMOVE_DUPLICATES.contains(doors)) {
                rules.put(doors, Scalars.removeDuplicatesRule(KindFamilies.EACH_TYPE));
            } else {
                throw new IllegalStateException("no rule for the door's function " + doors + ": name one here");
            }
        }
        // L4 (2026-12-02): the extremes that keep a tie's own element as upstream's own Pure body does, and
        // legend-engine's max and min of two numbers as the database's CASE (the editions' functions; two rows of
        // the doors' tables until then)
        for (FunctionId f : Pure.AT_LEGEND_LITE_MAX_KEEPING_TIES) {
            rules.put(f, (n, args) -> Scalars.greatestOf(n, args, GREATEST));
        }
        for (FunctionId f : Pure.AT_LEGEND_LITE_MIN_AS_AFOLD) {
            rules.put(f, (n, args) -> Scalars.leastOf(n, args, LEAST_OF_A_FOLD));
        }
        for (FunctionId f : Pure.AT_LEGEND_LITE_MIN_AS_ASORT) {
            rules.put(f, (n, args) -> Scalars.leastOf(n, args, LEAST_OF_A_SORT));
        }
        for (FunctionId f : Pure.AT_LEGEND_LITE_GREATEST_KEEPING_TIES) {
            rules.put(f, (n, args) -> Scalars.greatestElement(n, args, GREATEST));
        }
        for (FunctionId f : Pure.AT_LEGEND_LITE_LEAST_KEEPING_TIES) {
            rules.put(f, (n, args) -> Scalars.leastElement(n, args, LEAST_OF_A_SORT));
        }
        for (FunctionId f : FunctionId.all(Pure.AT_LEGEND_LITE_MAX_OF_TWO_AS_THE_DATABASE,
                Pure.AT_LEGEND_LITE_MIN_OF_TWO_AS_THE_DATABASE)) {
            rules.put(f, AsWritten::extremeOfTwoInTheDatabasesType);
        }
        // L4's flags (2026-12-03): legend-engine's equality inside a store query as its LEGACY_SQL_NULL_UNSAFE_EQUALS
        // flag writes it, the database's plain '=' where its own equality writes the null-safe one; the planner
        // settles a flagged statement's in-place equality into it (compiler.spec.edition.OfTheDatabase), so no flag
        // reaches the lowering
        for (FunctionId f : Pure.AT_LEGEND_LITE_EQUAL_OF_THE_DATABASE) {
            rules.put(f, (n, args) -> EqNot.verbatim(true, equal(n, args)));
        }
    }

    /** A door's equality ({@code equalAsWritten}, {@code equalAsWrittenInPlace}, {@code eqAsWritten}), WHOLE: a
     *  built date's written precision first ({@link #builtToTheHourOrMinute}), then the shared steps of lite's own
     *  ({@link Equalities#equal}) in their order with three number types inside a mixed list -- and none of what is
     *  lite's alone: {@code []} read as a type, a list typed Nil, a computed list's emptiness by its length, a
     *  written year against a list of years, lists of dates as instants, two types held apart at run time. (Where
     *  legend-engine's is answered for an empty side is the {@code Lowerer}'s, by the planner's stamp.) */
    static SqlExpr equal(TypedNativeCall n, List<SqlExpr> args) {
        // upstream's equality of two dates reads a date's WRITTEN PRECISION as part of its value: a date built to
        // the hour or the minute is never equal to a full date-time (run 2026-11-27 on interpreted and compiled
        // legend-pure and legend-engine's own Java, all three false:
        // docs/records/edition-homework/upstream-step6/answers-request-3-2026-11-27.md, group D)
        SqlExpr byPrecision = builtToTheHourOrMinute(n, args);
        if (byPrecision != null) {
            return byPrecision;
        }
        TypedSpec l = n.args().get(0);
        TypedSpec r = n.args().get(1);
        boolean le = l instanceof TypedCollection lc && lc.elements().isEmpty();
        boolean re = r instanceof TypedCollection rc && rc.elements().isEmpty();
        if (le || re) {
            // equal to the written [] where it holds nothing: a list by its emptiness, any other value by its absence
            SqlExpr other = args.get(le ? 1 : 0);
            return le && re ? new SqlExpr.BoolLit(true) : other instanceof SqlExpr.TaggedList || Equalities.aList(other)
                    ? Scalars.emptiness(le ? r : l, other) : SqlExpr.Call.of(SqlFn.IS_NULL, other);
        }
        SqlExpr tagged = Equalities.taggedEquality(l, args.get(0), r, args.get(1), KindFamilies.EACH_TYPE);
        if (tagged != null) {
            return tagged;
        }
        SqlExpr partial = Equalities.partialDates(n, args);
        if (partial != null) {
            return partial;
        }
        List<SqlExpr> instants = Equalities.textAgainstHeld(args);
        List<SqlExpr> sides = Equalities.wired(n, instants == null ? args : instants);
        SqlExpr inv = EqEnum.decodeInvert(l, r, sides.get(0), sides.get(1));
        return inv != null ? inv : Equalities.nullArms(n, Equalities.oneValueAsItsList(n, sides));
    }

    /** A door's {@code contains}: the family's first and last steps, the list and the value as given between them
     *  (the database's own membership). */
    static SqlExpr contains(TypedNativeCall n, List<SqlExpr> args) {
        EqMember.Sides sides = EqMember.containsHead(n, args, KindFamilies.EACH_TYPE);
        return sides.answer() != null ? sides.answer() : EqMember.containsTail(n, sides.args());
    }

    /** A door's {@code in}: the family's steps, the value as given (the database's own membership). */
    static SqlExpr in(TypedNativeCall n, List<SqlExpr> args) {
        SqlExpr early = EqMember.inEarly(n, args);
        if (early != null) {
            return early;
        }
        SqlExpr raw = EqMember.inSought(n, args);
        SqlExpr mixed = EqMember.inMixed(n, args, raw, KindFamilies.EACH_TYPE);
        return mixed != null ? mixed : EqMember.inTail(n, args, raw);
    }

    /** A door's {@code indexOf}: the database's own position in the list, or a String's search. */
    static SqlExpr indexOf(TypedNativeCall n, List<SqlExpr> args) {
        if (!EqMember.indexOfAList(n)) {
            return Scalars.indexOfText(args);
        }
        return EqMember.indexOfNothing(n) ? new SqlExpr.IntLit(-1)
                : EqMember.positionIn(EqMember.indexOfsList(n, args), args.get(1));
    }

    /**
     * UPSTREAM'S equality of a date-time BUILT TO THE HOUR OR THE MINUTE ({@code date(y, m, d, h)},
     * {@code date(y, m, d, h, mi)}) against a date-time the database holds: a date's WRITTEN PRECISION is part of
     * its value there (run 2026-11-27, {@code upstream-step6/answers-request-3}, group D:
     * {@code date(2015, 4, 16, 14) == %2015-04-16T14:00:00} false, {@code == %2015-04-16T14} true). So against a
     * date WRITTEN in the query at the same precision the two are the same where their texts are (the literal's own
     * text: the database holds a literal as a full timestamp, its precision gone); against a date written at another
     * precision, or any other date-time, never -- both sides still evaluated.
     *
     * <p>Read from what is WRITTEN where the comparison stands: the constructor's four or five parts. Null for
     * everything else, which the shared equality answers by the instant: a date-time carried as text for another
     * reason (one built with a fraction of a second, a literal past the database's precision, the latest-date
     * sentinel) is a full date-time (the code audit of the closing batch, B2: read by its carrier, it had been
     * answered "never equal" to a literal of its own precision). The product compares the two by their instant
     * (register S399).
     */
    private static @com.legend.base.Nullable SqlExpr builtToTheHourOrMinute(TypedNativeCall n, List<SqlExpr> args) {
        if (args.size() != 2 || n.args().size() != 2) {
            return null;
        }
        int built = partsWritten(n.args().get(0)) > 0 ? 0 : partsWritten(n.args().get(1)) > 0 ? 1 : -1;
        if (built < 0 || !Equalities.carriedAs(args.get(built), SqlType.Scalar.TEMPORAL_TEXT)
                || !Equalities.carriedAs(args.get(1 - built), SqlType.Scalar.TIMESTAMP)) {
            return null;
        }
        com.legend.values.PureDateLiteral.Precision precision = partsWritten(n.args().get(built)) == 4
                ? com.legend.values.PureDateLiteral.Precision.HOUR : com.legend.values.PureDateLiteral.Precision.MINUTE;
        if (n.args().get(1 - built) instanceof com.legend.compiler.spec.typed.TypedCDate written
                && written.value().precision() == precision) {
            return SqlExpr.Call.of(SqlFn.EQUAL, args.get(built), new SqlExpr.StringLit(written.value().canonicalText()));
        }
        return Equalities.neverEqualButEvaluated(args.get(0), args.get(1));
    }

    /** 4 or 5 where {@code side} is a date built to the hour or the minute where it stands; else 0. */
    private static int partsWritten(TypedSpec side) {
        return side instanceof TypedNativeCall c && com.legend.builtin.Pure.AT_DATE_DATE.contains(c.callee().id())
                && (c.args().size() == 4 || c.args().size() == 5) ? c.args().size() : 0;
    }

    // ---- where equal numbers of different types land (the editions' functions that keep a tie) ---------------------

    /** A list's {@code min} as upstream writes it for a Number or a date list, a fold: the LAST written of a tie;
     *  of several arguments the first. */
    private static final Scalars.TieRule LEAST_OF_A_FOLD = new Scalars.TieRule(MixedEncoding.TiePick.LAST_WRITTEN,
            TaggedLists.Ties.LAST_WRITTEN_FIRST, MixedEncoding.TiePick.FIRST_WRITTEN);
    /** The generic {@code min} and {@code least}, the first of a stable sort: the FIRST written of a tie. */
    private static final Scalars.TieRule LEAST_OF_A_SORT = new Scalars.TieRule(MixedEncoding.TiePick.FIRST_WRITTEN,
            TaggedLists.Ties.AS_WRITTEN, MixedEncoding.TiePick.FIRST_WRITTEN);
    /** {@code max} and {@code greatest}, a fold or the last of a stable sort: the LAST written of a tie; of several
     *  arguments the first. */
    private static final Scalars.TieRule GREATEST = new Scalars.TieRule(MixedEncoding.TiePick.LAST_WRITTEN,
            TaggedLists.Ties.AS_WRITTEN, MixedEncoding.TiePick.FIRST_WRITTEN);

    /** P5 (2026-12-02): {@code sortKeepingTies}, legend-pure's and legend-engine's plain sort: a mixed list with
     *  equal numbers of different types in the written order; any other list by the plain sort's own rule. */
    static SqlExpr sortKeepingTies(TypedNativeCall n, List<SqlExpr> args) {
        if (!Stamps.atMostOne(n.args().get(0))) {
            SqlExpr.TaggedList mixed = Scalars.asTaggedList(n.args().get(0), args.get(0));
            if (mixed != null) {
                return TaggedLists.sort(mixed, "_tls", TaggedLists.Ties.AS_WRITTEN);
            }
        }
        return Scalars.ruleOf(Pure.AT_COLLECTION_SORT.get(0)).apply(n, args);
    }

    /** Upstream writes a Number list's {@code min} as a FOLD ({@code fold({n, m | min($n, $m)}, at(0))}, the LATER
     *  element of a tie) and the generic one as {@code sort()->first()} (the FIRST written, the sort being stable):
     *  read in the pinned sources and run on all three upstream runtimes, 2026-11-26 ({@code [3, 3.0]->min()} is the
     *  Float, {@code [3, 3.0]->least()} and {@code [3, 3.0, 'a']->min()} the Integer;
     *  docs/records/edition-homework/upstream-step6/answers.md, group E). The editions' functions that keep a tie so
     *  ({@code maxKeepingTies}, {@code minAsAFold}, {@code minAsASort}, {@code greatestKeepingTies},
     *  {@code leastKeepingTies}) are written by the type-checker for a call whose value can hold a tie (L4 of the
     *  one-edition program, 2026-12-02: until then a row of both doors' tables, NamedRule.EXTREME_KEEPS_THE_FOLDS_TIE,
     *  which dispatched here by the call's id). */

    /** legend-engine's {@code maxOfTwoAsTheDatabase} and {@code minOfTwoAsTheDatabase}: {@code max} or {@code min}
     *  of an Integer and a Float as legend-engine's own CASE over the two, the Integer converted to a Float -- a Float
     *  whichever wins, the type the database gives that CASE over two columns ({@code max} of the columns (3, 3.0) is
     *  {@code 3.0}, {@code min} of (2, 2.5) is {@code 2.0}; run 2026-11-26, answers.md rows S9b and K5). Any other
     *  pair, and two written values (legend-engine's database answers the winner in its own type there: run
     *  2026-11-27): the extreme that keeps a tie's own element, the first of two arguments ({@link #ofTwoKeepingTies};
     *  an Integer against a Decimal inside a store query was not run upstream, so it is not guessed). The user,
     *  2026-11-27: "great to match engine but only if not too complex and costly". */
    static SqlExpr extremeOfTwoInTheDatabasesType(TypedNativeCall n, List<SqlExpr> args) {
        if (args.size() != 2 || n.args().size() != 2) {
            return ofTwoKeepingTies(n, args);
        }
        com.legend.compiler.element.type.Type left = SideEqualities.typedClass(n.args().get(0).info().type());
        com.legend.compiler.element.type.Type right = SideEqualities.typedClass(n.args().get(1).info().type());
        boolean wholeFirst = left == com.legend.compiler.element.type.Type.Primitive.INTEGER
                && right == com.legend.compiler.element.type.Type.Primitive.FLOAT;
        boolean wholeSecond = left == com.legend.compiler.element.type.Type.Primitive.FLOAT
                && right == com.legend.compiler.element.type.Type.Primitive.INTEGER;
        if (!wholeFirst && !wholeSecond) {
            return ofTwoKeepingTies(n, args);
        }
        if (writtenNumber(n.args().get(0)) && writtenNumber(n.args().get(1))) {
            // two WRITTEN values: legend-engine's CASE over two literals answers the winner in its own type inside a
            // store query too (run on legend-engine's H2 2026-11-27: max(3, 3.0) there is 3, max(3.0, 3) is 3.0,
            // min(2, 2.5) is 2 -- the database folds the CASE to the literal it picks), which is the other rule's answer
            return ofTwoKeepingTies(n, args);
        }
        SqlExpr first = wholeFirst ? new SqlExpr.Cast(args.get(0), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)
                : args.get(0);
        SqlExpr second = wholeSecond ? new SqlExpr.Cast(args.get(1), SqlType.Scalar.DOUBLE, SqlExpr.Reason.OPERATOR)
                : args.get(1);
        // the CASE legend-engine writes (max: case when l < r then r else l end; min: case when r < l then r else l
        // end), so a NULL argument answers on every database what legend-engine's own statement answers there -- a
        // database's GREATEST and LEAST do not agree on one (the third review of 2026-11-27, L6: NULL on MySQL,
        // MariaDB and Snowflake, the other argument on DuckDB and Postgres)
        SqlExpr picksSecond = isMax(n)
                ? SqlExpr.Call.of(SqlFn.LESS, first, second) : SqlExpr.Call.of(SqlFn.LESS, second, first);
        return new SqlExpr.Case(List.of(new SqlExpr.Case.When(picksSecond, second)), first, SqlExpr.Reason.OPERATOR);
    }

    private static boolean isMax(TypedNativeCall n) {
        return Pure.AT_LEGEND_LITE_MAX_OF_TWO_AS_THE_DATABASE.contains(n.callee().id());
    }

    /** {@code max} or {@code min} of two keeping a tie's own element, the first of the two: as legend-engine's own Java
     *  answers outside a store query ({@code maxKeepingTies}, {@code minAsAFold}). */
    private static SqlExpr ofTwoKeepingTies(TypedNativeCall n, List<SqlExpr> args) {
        return isMax(n) ? Scalars.greatestOf(n, args, GREATEST) : Scalars.leastOf(n, args, LEAST_OF_A_FOLD);
    }

    private static boolean writtenNumber(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCInteger
                || side instanceof com.legend.compiler.spec.typed.TypedCFloat;
    }
}
