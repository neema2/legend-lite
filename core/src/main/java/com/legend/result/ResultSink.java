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

    /** The answer's shape, before its columns: told to a caller's own receiver ({@link Output.Rows}) as data, where
     *  the caller's factory was handed the plan until 2026-11-09. A writer the result library makes knows it already. */
    default void answers(com.legend.executionplan.ExecutionPlan.TdsResult.Shape shape) {
    }

    /** The execution's id, before its columns: one per execution exec runs, the id its statements' stamps bind (C1's
     *  second half, 2026-11-12: base.RunScope#execution) -- what an activity a writer reports names, as upstream's activity's
     *  comment names its {@code execID}. A writer that reports none ignores it. */
    default void execution(java.util.UUID id) {
    }

    /** The plan's stated answer, as data, before any statement runs (W8 of docs/records/d-plan-2026-11-16.md,
     *  2026-11-16): a caller's receiver ({@link Output.Rows}) that writes an upstream form reads its statement and
     *  columns here -- the compatibility edge's legend-engine answers -- and refuses an answer it has no form for before
     *  anything is sent. Told after {@link #answers} and {@link #execution}; not told where no plan states the answer
     *  (a test body's last statement). */
    default void planned(ExecutionPlan plan) {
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
