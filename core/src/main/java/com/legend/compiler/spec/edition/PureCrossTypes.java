// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * LEGEND-PURE'S COMPARISONS ACROSS TYPES, the {@link Edition#PURE} edition's answer to the comparison row of
 * {@link EditionRules#crossTypes} (B3 step 5, the one equality; the user's ruling of 2026-11-24, "Love it": strict typing
 * is lite's alone; the door's setting since the edition program's step 2b, 2026-11-26, moved here from the edge's
 * {@code PureComparisons} by the one-edition program's E-2, 2026-12-01). In legend-pure two values of different types are
 * never equal ({@code 1 == 1.0} is false, as an enumeration is never its name), so in this edition an equality across
 * types is {@code false}, a membership across types finds nothing ({@code in} and {@code contains} false, {@code indexOf}
 * -1), and an ordering across types is the database's comparison (legend-pure orders numbers by value, as the database
 * does; a day against a date-time at one instant is the recorded exception: legend-pure orders the day first, the
 * database ties them). The types decide it: nothing is computed from a value. A side answered by its types alone is not
 * evaluated (legend-pure evaluates it, so a side that raises raises there).
 *
 * <p>In a body the query reaches it is legend-pure's answer too (the edition program's step 6; the user, 2026-11-27,
 * "yes we should measure and hopefully fix": until then the database's comparison, so
 * {@code same(a: Number, b: Number) {$a == $b}} answered true for {@code same(1, 1.0)} where both legend-pure runtimes
 * answer false, run 2026-11-26, {@code upstream-step6/answers.md} group D): a comparison of two declared types where the
 * body is typed, and one whose sides' types its caller gives once the functions the query reaches stand in it
 * ({@link #atTheCall}). A written literal is NOT read as the other side's type here: {@code amongWholes(1.0)} over
 * {@code $a->in([0, 1])} is false in legend-pure. One case keeps the database's comparison in a body: an equality both of
 * whose sides may be empty, which the query's form leaves as its marker (refused by name by legend-pure's door,
 * {@code edge.PureComparisons.asPures}) and a body cannot.
 */
final class PureCrossTypes implements CrossTypeRule {

    /** legend-pure's setting. */
    static final PureCrossTypes RULE = new PureCrossTypes();

    private PureCrossTypes() {
    }

    @Override
    public TypedSpec inQuery(TypedCrossTypeComparison crossing) {
        return answer(crossing);
    }

    @Override
    public boolean readsBodies() {
        return true;
    }

    @Override
    public TypedSpec inBody(TypedCrossTypeComparison crossing) {
        return inABody(crossing);
    }

    /** Kept for its call: the types its sides have there decide it ({@link #atTheCall}). */
    @Override
    public TypedSpec atRunTime(com.legend.compiler.spec.typed.TypedRunTimeComparison comparison) {
        return comparison;
    }

    @Override
    public TypedSpec atTheCall(com.legend.compiler.spec.typed.TypedRunTimeComparison marked,
            com.legend.compiler.element.ModelContext ctx) {
        if (!(marked.comparison() instanceof com.legend.compiler.spec.typed.TypedNativeCall call)) {
            return marked.comparison();
        }
        return com.legend.compiler.spec.EqualityClasses.heldCrossing(call.callee(), call.args(), ctx)
                .map(c -> inABody(new TypedCrossTypeComparison(call, c.kind(), c.operator(), c.left(), c.right(),
                        call.pos()))).orElse(call);
    }

    /** legend-pure's answer for a comparison across types in a body: the query's ({@link #answer}), but an equality
     *  both of whose sides may be empty stays the call (a body's marker would be refused in lite's words). */
    private static TypedSpec inABody(TypedCrossTypeComparison c) {
        TypedSpec answered = answer(c);
        return answered == c ? c.comparison() : answered;
    }

    private static boolean insideAContainer(TypedCrossTypeComparison c) {
        if (!(c.comparison() instanceof com.legend.compiler.spec.typed.TypedNativeCall call)
                || call.args().size() < 2) {
            return false;
        }
        return container(call.args().get(0).info().type()) || container(call.args().get(1).info().type());
    }

    private static boolean container(com.legend.compiler.element.type.Type t) {
        return com.legend.compiler.element.type.PlatformTypes.isPairCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isListCarrier(t)
                || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(t);
    }

    private static TypedSpec answer(TypedCrossTypeComparison c) {
        if (insideAContainer(c)) {
            // two pairs, lists or maps whose types differ only inside them (pair(1, 'a') == pair(1D, 'a')): what
            // legend-pure answers for these was not read, so the comparison stays the database's, as it was at this
            // door (the outside audit of 2026-11-27; lite's own rule reads inside a container, this door's does not)
            return c.comparison();
        }
        return switch (c.kind()) {
            // equal([], []) is true in legend-pure: only a side that is never empty makes the answer the types' alone
            case EQUALITY -> neverEmpty(c) ? falseOf(c) : c;
            case MEMBERSHIP -> falseOf(c);
            case INDEX -> new TypedCInteger(-1L, c.info());
            // the database's comparison, as before the one equality (B3 step 5a's review, M3, measured 2026-11-25:
            // refusing the orderings of two non-numbers failed four PCT tests the database's comparison passes --
            // testCompareMixedTypes, testDateCompare, testMax_Date, testMin_Date); recorded where it is not Pure's: a
            // day against a date-time at one instant, which legend-pure orders the day first and the database ties
            case ORDERING -> c.comparison();
            // an assert is judged as it was at this door (the user's ruling of 2026-11-26: the compile error is
            // lite's own door's; the compatibility doors are unaffected)
            case ASSERT -> c.comparison();
        };
    }

    private static boolean neverEmpty(TypedCrossTypeComparison c) {
        for (TypedSpec side : c.comparison().children()) {
            if (side.info().multiplicity() instanceof Multiplicity.Bounded b && b.lower() >= 1) {
                return true;
            }
        }
        return false;
    }

    private static TypedSpec falseOf(TypedCrossTypeComparison c) {
        return new TypedCBoolean(false, c.info());
    }
}
