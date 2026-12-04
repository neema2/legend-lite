// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.result.Batch;
import com.legend.result.ResultSink;

import com.legend.executionplan.ExecutionPlan;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A result collected whole into memory (docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md R8): a writer like any other, for
 * the judges, the test harnesses and the tests -- never a production route's answer, which streams to its writer.
 * The test runner's since step 9's S11, 2026-11-30 (the user: "Option A for Collector - yes"): {@code result/Collector}
 * in the core until then, which exec's walker used to hand a read step's rows to the judges; exec streams them to the
 * writer the caller hands it now, and the core holds no whole answer. The core's own tests have their own
 * ({@code com.legend.testing.Collector}, test code).
 */
public final class Collector implements ResultSink {

    private @com.legend.base.Nullable List<ExecutionPlan.Column> columns;
    private final List<List<Object>> rows = new ArrayList<>();
    private boolean ended;
    private java.util.@com.legend.base.Nullable UUID execution;

    /** {@inheritDoc} Its execution kept: a result collected is written again later, by a writer whose activity names
     *  the execution that ran its SQL ({@link #execution()}). */
    @Override
    public void answers(com.legend.result.Answer answer) {
        execution = answer.execution();
    }

    /** The id of the execution the answer is of; null where it was told no answer (a read step's rows, collected
     *  inside a program's run). */
    public java.util.@com.legend.base.Nullable UUID execution() {
        return execution;
    }

    @Override
    public void columns(List<ExecutionPlan.Column> columns) {
        if (this.columns != null) {
            throw new IllegalStateException("a result's columns come once");
        }
        this.columns = List.copyOf(columns);
    }

    @Override
    public void batch(Batch batch) {
        if (columns == null || ended) {
            throw new IllegalStateException(ended ? "a batch after the end" : "a batch before the columns");
        }
        for (int r = 0; r < batch.size(); r++) {
            rows.add(batch.row(r));
        }
    }

    @Override
    public void end() {
        if (columns == null || ended) {
            throw new IllegalStateException(ended ? "a result ends once" : "an end before the columns");
        }
        ended = true;
    }

    /** The whole result, once it has ended. */
    public Collected collected() {
        if (!ended || columns == null) {
            throw new IllegalStateException("the result has not ended");
        }
        return new Collected(columns, Collections.unmodifiableList(rows));
    }

    /** A whole result: the columns with their three facts, and each row's cells in column order. */
    public record Collected(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        public Collected {
            columns = List.copyOf(columns);
        }
    }
}
