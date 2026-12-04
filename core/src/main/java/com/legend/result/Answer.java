// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * WHAT AN ANSWER IS, told to its writer once, before its columns ({@link ResultSink#answers}; the one-edition program's
 * L7, census C35, the user's ruling of 2026-12-03, "Yes on run id"): its shape; the run it is the answer of, by the id
 * the run's door minted -- the id each of the run's statements binds ({@code base.RunScope#execution}, register S304),
 * so a caller finds its run in the database's own log, and lite's server answers it beside the rows
 * ({@code server.LiteV1Planning#EXECUTION_HEADER}); and, where a plan states the answer before any statement runs, what
 * it states ({@link Stated}). A writer reads what it needs of it and computes nothing from it. Until 2026-12-03 a writer
 * was told the shape, then the id ({@code ResultSink.execution}), then handed the whole plan ({@code ResultSink.planned}):
 * two hooks only the compatibility edge's writers read.
 *
 * @param shape     the answer's shape
 * @param execution the id of the run this is the answer of, its door's
 * @param stated    what the plan states of the answer before it runs; null where no plan states it (a test body's last
 *                  statement, a host side's rows)
 */
public record Answer(ExecutionPlan.TdsResult.Shape shape, UUID execution, @Nullable Stated stated) {

    public Answer {
        Objects.requireNonNull(shape, "the answer's shape");
        Objects.requireNonNull(execution, "the answer's execution: every answer is one run's, by the id its door minted");
    }

    /**
     * What a plan states of its answer before any statement runs.
     *
     * @param statement the statement whose rows are the answer; null where the plan wrote the value and sends none
     *                  (a folded constant, register S199)
     * @param columns   the answer's columns; null where its keys name them when it runs (a dynamic pivot's)
     * @param writes    whether the run changes a store (a program that writes)
     */
    public record Stated(@Nullable String statement, @Nullable List<ExecutionPlan.Column> columns, boolean writes) {
        public Stated {
            columns = columns == null ? null : List.copyOf(columns);
        }

        /** Whether a statement's rows are the answer, not a value the plan wrote. */
        public boolean sendsTheAnswer() {
            return statement != null;
        }
    }

    /** {@code plan}'s answer for the run {@code execution}: its shape, and what the plan states of it. */
    public static Answer of(ExecutionPlan plan, UUID execution) {
        return new Answer(plan.answerShape(), execution, new Stated(
                plan.sendsTheAnswer() ? plan.answerSql().statement() : null, plan.answerColumns(), plan.writes()));
    }

    /** An answer of {@code shape} that no plan states, for the run {@code execution}. */
    public static Answer unstated(ExecutionPlan.TdsResult.Shape shape, UUID execution) {
        return new Answer(shape, execution, null);
    }
}
