// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.executionplan.ExecutionPlan;

import java.io.IOException;
import java.util.List;

/**
 * Where a plan's TYPED RESULT goes (docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md R8, ruled 2026-10-26): a stream of
 * batches of typed rows. The runner hands the columns once, with their three type facts, then each batch in the
 * result's order, then the end; a writer at the edge spells what it receives in its consumer's layout and computes
 * nothing (R3). A sink is called on one thread, in that order, and never after {@link #end}; a failure is the
 * runner's exception, after which nothing more is called.
 */
public interface ResultSink {

    /** What the answer is, before its columns ({@link Answer}): its shape, the run it is the answer of, and what its
     *  plan states of it. Told once, by the one place a writer is made ({@link Output#writerFor}): to a caller's own
     *  receiver ({@link Output.Rows}) as data, where the caller's factory was handed the plan until 2026-11-09. A writer
     *  the result library makes knows the shape already. (The execution's id and the whole plan were two hooks of their
     *  own until 2026-12-03, {@code execution} and {@code planned}, read by the compatibility edge's writers alone: the
     *  one-edition program's L7, census C35, the user's "Yes on run id" -- the id a fact of every answer, and no writer
     *  handed the plan.) */
    default void answers(Answer answer) {
    }

    // (needsAPlan, whether this receiver writes only an answer a plan states, which a test body's run refused before
    // anything ran: deleted 2026-12-03, the one-edition program's L7, census C35 -- the receivers that need a plan are the
    // compatibility edge's, which no test body's run makes, SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer)

    /** The result's columns, in order, before any batch. */
    void columns(List<ExecutionPlan.Column> columns) throws IOException;

    /** The next rows of the result, in its order; a batch holds at least one row. */
    void batch(Batch batch) throws IOException;

    /** The result is whole: no batch follows. */
    void end() throws IOException;
}
