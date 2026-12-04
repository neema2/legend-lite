// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.testexecutionplan.TypedSide;

/**
 * THE RUN RECORD of one body's run (the plan-as-data design's hole 6, 2026-11-09): what the run's judges share while
 * the plan runs -- the run's hearing of the compatibility edge, the program's reader and the body's equality (the
 * listener that kept reports back while an appeal was held, and whether the assert being judged carried a caller's
 * message: deleted with the hold, the one-seam program's build 1, 2026-12-04). Made by {@link TestRunner#run} and handed to each judge
 * that needs it, explicitly: until hole 6 three thread-locals carried it ({@code Appeals.OPEN},
 * {@code CallerMessage.DEPTH}, {@code RunReader.CURRENT}), state no signature showed. The run's output, never planned
 * and never read back into a run.
 */
final class BodyRun {

    /** The run's hearing of the compatibility appeals (the edge's, or the product's refusal: {@link EdgeRun}). */
    private final EdgeHearing hearing;
    /** The program's reader while it runs, as its sink holds it (an unrolled element's caller's message read through
     *  it where that element fails: item 3's S4 step 3); a final view of the sink's own field, never a second copy (the
     *  code-shape guard's explicit mutable state). */
    private final java.util.function.Supplier<@Nullable SideReader> reader;

    /** The equality function the body's code compares by, named by its plan (P7, reworked in L3, 2026-12-02). */
    private final HostEquality equality;

    BodyRun(EdgeHearing hearing, java.util.function.Supplier<@Nullable SideReader> reader, HostEquality equality) {
        this.hearing = hearing;
        this.reader = reader;
        this.equality = equality;
    }

    /** The rules the host judge judges this body's verdicts by: the body's own equality. */
    HostRules rules() {
        return new HostRules(equality);
    }

    /** A PRINTED side's answer (the print rule): the hearing prints {@code operand}'s typed rows once, and its typed
     *  answer is taken back as the side's value, refused by name where it is not the answer the plan states
     *  ({@code PrintedAnswer.stated}). Asked here, as the word ({@link #caughtMessage}) and the judgment
     *  ({@link #judged}) are: the run's three asks of the harness at an assert, its hearing held by this record alone
     *  (the one-seam program's last calls, 2026-12-04: until then the run reached round the record through a getter). */
    com.legend.testexecutionplan.PrintedAnswer printed(com.legend.testexecutionplan.TestPlan.Side.Printed side,
            Rows operand) {
        return com.legend.testexecutionplan.PrintedAnswer.stated(side.answers(), hearing.printed(side.print(),
                side.answers(), side.oneValue(), operand.columns(), operand.rows()));
    }

    /** THE MESSAGE an assertError matches a caught error by (K10b of the edge audit, the orchestrator's ruling (A) of
     *  2026-11-17): under lite's own rules its own message; under the compatibility rules (the run hook's words), a raise of a
     *  planned site is legend-pure's words of that site, worded from its record after the run (stage B's B1,
     *  2026-11-20); any other error its own message. The hearing's words of an error are asked here alone, and this
     *  from one place, the assertError judge's verdict ({@code AssertErrorRuns}; the one-seam program's build C,
     *  2026-12-04: until then from each of its three catches, and for the database judge's binding). */
    String caughtMessage(RuntimeException e) {
        // whose words: the run hook's (census J29, 2026-11-18), never a branch of the judge's
        return hearing.caught(e);
    }

    /** An unrolled element's caller's message (item 3's S4 step 3, the user's decision 4): {@code side} read through
     *  the program's reader and shaped only when the judge asks, its element having failed; null where it has none. */
    java.util.function.@Nullable Supplier<TypedSide> message(
            com.legend.testexecutionplan.TestPlan.@Nullable Side side,
            com.legend.testexecutionplan.@Nullable SideShape shape) {
        return side == null || shape == null ? null : () -> SideShapes.shape(shape, read(side));
    }

    /** {@code side} read now, through the program's reader: a part's caller's message, its element having failed. */
    Rows read(com.legend.testexecutionplan.TestPlan.Side side) {
        SideReader r = java.util.Objects.requireNonNull(reader.get(), "a side read on demand with no program running");
        try {
            return r.read(side);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** An edge-judged comparison at its verdict step ({@link EdgeHearing#judged}). */
    TypedSide judged(com.legend.testexecutionplan.HostJudgment.EdgeJudged e, java.util.List<TypedSide> sides) {
        return hearing.judged(e, sides);
    }
}
