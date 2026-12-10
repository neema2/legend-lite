// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.builtin.Pure;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.model.FunctionId;

import java.util.List;
import java.util.Map;

/**
 * WHERE EQUAL NUMBERS OF DIFFERENT TYPES LAND, AS LEGEND-PURE AND LEGEND-ENGINE ANSWER IT (the edition program's step
 * 6, slice 6.2; the user's rulings of 2026-11-26 ~23:10: lite's rule in lite's mode, upstream's in the other two): the
 * rows both compatibility editions name ({@link PureEditionRows}, {@link EngineEditionRows}), kept in this one place.
 *
 * <p>Lite's own rule places equal numbers by their type (Integer, Float, Decimal). Upstream's is the order they were
 * written in, run on interpreted legend-pure, compiled legend-pure and legend-engine's own Java the same day, all three
 * agreeing on every case (docs/records/edition-homework/upstream-step6/answers.md, groups B and E):
 * <ul>
 *   <li>a sort is stable and compares {@code 3} and {@code 3.0} as equal, so they keep the written order:
 *       {@code [3.0, 3, 1]->sort()} is {@code [1, 3.0, 3]} (the core's {@code sortKeepingTies}, since P5);</li>
 *   <li>{@code max}, {@code min}, {@code greatest} and {@code least} keep the element the function's own Pure body
 *       keeps (the core's {@code maxKeepingTies}, {@code minAsAFold}, {@code minAsASort},
 *       {@code greatestKeepingTies} and {@code leastKeepingTies}, since L4). A number list's {@code max} and {@code min} are a
 *       left fold: the last written of a tie ({@code [3, 3.0]->max()} is the Float), of several arguments the first
 *       ({@code max(3, 3.0)} is the Integer). {@code greatest}, {@code least} and the generic {@code max} and
 *       {@code min} are an end of that stable sort: the greatest the last written of a tie, the least the first
 *       ({@code [3, 3.0]->least()} is the Integer).</li>
 * </ul>
 * These rows are not "the database's own function": the answer is the same on every database, and the same for a call
 * inside a store query and outside one, and no row here is ever refused.
 *
 * <p>Each function writes something else only for a list that mixes number types; the type-checker writes it only for
 * a call whose value can hold such a tie, and every other call keeps its own function.
 */
final class UpstreamTies {

    private UpstreamTies() {
    }

    /** Each function to the core's function it is in legend-pure's and legend-engine's editions where its value can
     *  hold a tie of value ({@link EditionRows.Fact#A_TIE_CAN_STAND}, a fact of the call's type, decided where the call
     *  is typed): the plain sort that keeps the order written (P5), and the extreme that keeps the element its own Pure
     *  body keeps (L4 of the one-edition program, 2026-12-02: until then a row of both doors' tables naming the rule
     *  EXTREME_KEEPS_THE_FOLDS_TIE, which the lowering asked for every call of these functions). A list of one type
     *  keeps the call's own function, whose SQL is the same there. Both editions' rows name these.
     *
     *  <p>The date max and min are NOT rows: upstream has no tie among dates to keep (a day is smaller than its own
     *  midnight date-time, answers.md group E), and lite refuses that one pair by name at every door. Nor are the
     *  Float's and the Integer's own overloads: a list of one type holds no tie. */
    static final Map<FunctionId, List<EditionRows.WhenTyped>> TYPED = typed();

    private static Map<FunctionId, List<EditionRows.WhenTyped>> typed() {
        Map<FunctionId, List<EditionRows.WhenTyped>> m = new java.util.LinkedHashMap<>();
        tie(m, Pure.SORT__T_m, Pure.AT_LEGEND_LITE_SORT_KEEPING_TIES.get(0));
        // max: the greatest, the last written of a tie of a list ({@code [3, 3.0]->max()} is the Float), the first of
        // two arguments ({@code max(3, 3.0)} is the Integer)
        tie(m, Pure.MAX__NUMBER_1__NUMBER_1, FunctionId.of(Pure.MAX_KEEPING_TIES__T_1__T_1));
        tie(m, Pure.MAX__NUMBER_MANY, FunctionId.of(Pure.MAX_KEEPING_TIES__T_MANY));
        tie(m, Pure.MAX__NUMBER_1_MANY, FunctionId.of(Pure.MAX_KEEPING_TIES__T_1_MANY));
        tie(m, Pure.MAX_GENERIC__X_MANY, FunctionId.of(Pure.MAX_KEEPING_TIES__T_MANY));
        tie(m, Pure.MAX_GENERIC__X_1_MANY, FunctionId.of(Pure.MAX_KEEPING_TIES__T_1_MANY));
        tie(m, Pure.MAX_CMP__T_1_MANY, FunctionId.of(Pure.MAX_KEEPING_TIES__T_1_MANY__FUNCTION_1));
        // a number's min: a left fold, the last written of a tie of a list, the first of two arguments
        tie(m, Pure.MIN__NUMBER_1__NUMBER_1, FunctionId.of(Pure.MIN_AS_A_FOLD__T_1__T_1));
        tie(m, Pure.MIN__NUMBER_MANY, FunctionId.of(Pure.MIN_AS_A_FOLD__T_MANY));
        tie(m, Pure.MIN__NUMBER_1_MANY, FunctionId.of(Pure.MIN_AS_A_FOLD__T_1_MANY));
        // the generic min: an end of the stable sort, the first written of a tie
        tie(m, Pure.MIN_GENERIC__X_MANY, FunctionId.of(Pure.MIN_AS_A_SORT__T_MANY));
        tie(m, Pure.MIN_GENERIC__X_1_MANY, FunctionId.of(Pure.MIN_AS_A_SORT__T_1_MANY));
        tie(m, Pure.MIN_CMP__T_1_MANY, FunctionId.of(Pure.MIN_AS_A_SORT__T_1_MANY__FUNCTION_1));
        // greatest and least: the ends of the stable sort
        tie(m, Pure.GREATEST__X_MANY, FunctionId.of(Pure.GREATEST_KEEPING_TIES__T_MANY));
        tie(m, Pure.GREATEST__X_1_MANY, FunctionId.of(Pure.GREATEST_KEEPING_TIES__T_1_MANY));
        tie(m, Pure.LEAST__X_MANY, FunctionId.of(Pure.LEAST_KEEPING_TIES__T_MANY));
        tie(m, Pure.LEAST__X_1_MANY, FunctionId.of(Pure.LEAST_KEEPING_TIES__T_1_MANY));
        return java.util.Collections.unmodifiableMap(m);
    }

    private static void tie(Map<FunctionId, List<EditionRows.WhenTyped>> m,
            com.legend.model.NativeFunctionDefinition from, FunctionId to) {
        tie(m, FunctionId.of(from), to);
    }

    private static void tie(Map<FunctionId, List<EditionRows.WhenTyped>> m, FunctionId from, FunctionId to) {
        m.put(from, List.of(new EditionRows.WhenTyped(EditionRows.Fact.A_TIE_CAN_STAND, to)));
    }
}
