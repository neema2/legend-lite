// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import com.legend.base.Nullable;

import java.util.Objects;

/**
 * HOW THE DATABASE JUDGE'S FAILURE IS WORDED: an assert's {@link Report}, which of the host judge's builders records its
 * failure from the values the product answered ({@code HostJudgment.Answered}). The root loop this class held -- a
 * segment's statement-root asserts over the database judge's verdict rows, judged once the segment's last group ran
 * (docs/PLAN_AS_DATA_2026_11_07.md, the design's step 5, 2026-11-08) -- is deleted with the verdict rows (the
 * assert-as-product spike, 2026-12-07): each assert's verdict is its own step's, judged at its turn.
 */
public final class RootLoop {

    private RootLoop() {
    }

    /**
     * How a TYPED verdict row's failure is recorded (item 3's S4, 2026-11-21, the user's Q-A: the database decides over
     * typed values): the row is its verdict and the typed values its family reads -- {@code [verdict, expected values,
     * actual values]}, each side a list in its own order, the values written only where the verdict fails -- and the
     * run builds the failure's record from them with the host judge's own builders, so both judges word one failure
     * one way. Every row carries its report (S4 step 4: the seven-column row deleted).
     *
     * @param family the assert's family: which builder records its failure
     * @param want   the assert's polarity (equal, not equal)
     * @param e      the expected side's static facts (its class, its declared kind), or null
     * @param a      the actual side's
     * @param fixed  the failure's record where planning fixes it (a caller's literal message), else null
     * @param index  an unrolled quantifier's element the failure is framed at ({@code FrameKind.AT_INDEX}), else -1
     * @param keys   the keyed-class facts the two sides' record restricts its instances by, as the host judge's own
     *               record does ({@code HostJudgments.asEqualSees}: a keyed instance listed by its class and keys), or
     *               null where the sides hold no instance the row writes whole
     */
    public record Report(Family family, boolean want, HostJudgment.@Nullable SideFacts e,
            HostJudgment.@Nullable SideFacts a, com.legend.error.@Nullable ErrorRecord fixed, int index,
            HostJudgment.@Nullable Keys keys) {
        public Report {
            Objects.requireNonNull(family, "family");
            if (fixed != null && !(fixed.code() instanceof com.legend.error.AssertKind)) {
                throw new IllegalArgumentException("a typed row's fixed failure is an assert's record: " + fixed.code());
            }
            if (index < -1) {
                throw new IllegalArgumentException("an element index is -1 or more: " + index);
            }
        }

        /** A report whose record restricts no instance. */
        public Report(Family family, boolean want, HostJudgment.@Nullable SideFacts e,
                HostJudgment.@Nullable SideFacts a, com.legend.error.@Nullable ErrorRecord fixed, int index) {
            this(family, want, e, a, fixed, index, null);
        }

    }

    /** A typed row's family: which of the host judge's builders records its failure. */
    public enum Family {
        /** {@code assertEquals} / {@code assertNotEquals} in order: {@code [verdict, expected, actual]}. */
        EQUALS,
        /** {@code assertSameElements}: {@code [verdict, expected, actual]}, each in its order (the incidental equals gone
         *  2026-11-24, B3 step 4). */
        SAME_ELEMENTS,
        /** {@code assertIsNot} over values its equality decides: {@code [verdict, expected, actual]}. */
        IS_NOT,
        /** {@code assertNotEq} over values its eq decides: {@code [verdict, expected, actual]} (the assert-as-product
         *  spike, 2026-12-07). */
        NOT_EQ,
        /** {@code assertEq} / {@code assertIs} over instances: {@code [verdict, expected, actual]}, each a one-value list,
         *  recorded as the host's identity assert names its values -- an instance its class and its identity (item 3's
         *  S4, instances, 2026-11-22). */
        EQ,
        /** {@code assert} / {@code assertFalse} (and a condition of the planner's making): {@code [verdict]}, its record
         *  fixed at planning, or the polarity's. */
        CONDITION,
        /** {@code assertSize} / {@code assertNotSize}: {@code [verdict, size, count]}. */
        SIZE,
        /** {@code assertEmpty} / {@code assertNotEmpty}: {@code [verdict, values]}. */
        EMPTY,
        /** {@code assertContains} / {@code assertNotContains}: {@code [verdict, collection, value]}. */
        CONTAINS,
        /** {@code assertEqWithinTolerance}: {@code [verdict, expected, actual, delta]}. */
        TOLERANCE,
        /** A quantified equality element by element: {@code [verdict, expected, actual, index]}, the first failing
         *  element's operands and its zero-based index. */
        PER_ELEMENT,
        /** {@code assertTdsEquivalent}: {@code [verdict, expected rows, actual rows, delta]}, each grid's rows a list of
         *  row structs in its order (item 3's S4, tables). */
        TDS_EQUIVALENT,
        /** {@code assertEquals} or {@code assertNotEquals} over two grids: {@code [verdict, expected rows, actual
         *  rows]}, each grid's rows a list of row structs in its order (item 3's S4, tables). */
        GRIDS,
        /** {@code assertInstanceOf} where the value's static type decided it: {@code [verdict, value, type]}, the value a
         *  list (item 3's S4). */
        INSTANCE_OF,
        /** {@link #EQUALS} over tagged values: each side a list of {@code {k, v0, ...}} structs, its value the column
         *  {@code k} names (item 3's S4). */
        EQUALS_TAGGED,
        /** {@link #SAME_ELEMENTS} over tagged values, as {@link #EQUALS_TAGGED}. */
        SAME_ELEMENTS_TAGGED,
        /** {@link #IS_NOT} over tagged values, as {@link #EQUALS_TAGGED}. */
        IS_NOT_TAGGED,
        /** {@link #INSTANCE_OF} over a tagged value (a Number the database decides among candidates): its value one
         *  {@code {k, v0, ...}} struct, as {@link #EQUALS_TAGGED}'s (item 3's S4, the last families). */
        INSTANCE_OF_TAGGED,
        /** {@code assertJsonStringsEqual}: {@code [verdict, golden text, document text]}, the document's text a list of
         *  its one value (item 3's S4, the last families). */
        JSON,
        /** {@link #JSON} where the document's root has no defined order: its root's elements compared as a multiset. */
        JSON_UNORDERED_ROOT,
        /** {@link #EMPTY} over a graph side: {@code [verdict, documents]}, each document's root objects the side's values,
         *  as the host reads a graph side (item 3's S4, the last families). */
        EMPTY_GRAPH,
        /** {@link #EQUALS} over documents (instances carried as JSON text, a graph's array): each side a list of
         *  documents, each document's root objects the side's values, as the host reads a graph side. */
        EQUALS_DOCUMENTS,
        /** {@link #IS_NOT} over documents, as {@link #EQUALS_DOCUMENTS}. */
        IS_NOT_DOCUMENTS,
        /** {@link #CONTAINS} over tagged values (a mixed list, an Any), each side a list of {@code {k, v0, ...}} structs,
         *  as {@link #EQUALS_TAGGED}'s. */
        CONTAINS_TAGGED,
        /** {@link #EMPTY} over tagged values, as {@link #EQUALS_TAGGED}'s. */
        EMPTY_TAGGED;

        /** The equality family: in any order or in order, over tagged values or typed ones. */
        public static Family equality(boolean multiset, boolean tagged) {
            return tagged ? multiset ? SAME_ELEMENTS_TAGGED : EQUALS_TAGGED : multiset ? SAME_ELEMENTS : EQUALS;
        }
    }
}
