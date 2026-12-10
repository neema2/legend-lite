// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.exec.PlanParameters;
import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.exec.ProgramRunner;
import com.legend.exec.StatementOrigin;
import com.legend.executionplan.ExecutionPlan;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * A plan's typed rows held whole: the columns, with their three type facts, and each row's cells decoded by them --
 * what a judge compares. The test runner's (step 9's S11, 2026-11-30, the user: "Option A for Collector - yes"):
 * {@code exec.PlanRunner.Rows} until then, with {@code PlanRunner.rows} and the walker's read returning one; exec now
 * streams every answer to the writer its caller hands it, and the test runner collects ({@link Collector}).
 */
public record Rows(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {

    public Rows {
        columns = List.copyOf(columns);
        rows = List.copyOf(rows);
    }

    /** {@code read}'s rows inside the open program, collected whole ({@link ProgramRunner.OpenProgram#read}). */
    public static Rows read(ProgramRunner.OpenProgram open, ExecutionPlan.Node read, @Nullable StatementOrigin origin,
            Map<String, PlanParameters.Checked> bindings) throws IOException {
        Collector collector = new Collector();
        open.read(read, origin, bindings, collector);
        return of(collector);
    }

    /** {@code plan}'s answer, run with {@code values} on a session of {@code sessions} and collected whole: each row's
     *  cells read by the session's typed method, as {@link PlanRunner#stream} writes them to any writer. */
    public static Rows of(ExecutionPlan plan, Map<String, ?> values, PlanSessions.Source sessions,
            java.util.UUID execution) throws IOException {
        Collector collector = new Collector();
        PlanRunner.stream(plan, values, sessions, collector, com.legend.result.Batcher.DEFAULT_CAPACITY, execution);
        return of(collector);
    }

    private static Rows of(Collector collector) {
        Collector.Collected c = collector.collected();
        return new Rows(c.columns(), c.rows());
    }
}
