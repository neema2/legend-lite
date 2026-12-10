// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testing;

import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.exec.StatementOrigin;
import com.legend.executionplan.ExecutionPlan;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * A plan's typed rows held whole, for the core's own tests (PlanRows: the testing library's Rows is its row helpers) (step 9's S11, 2026-11-30): {@code exec.PlanRunner.Rows} and
 * {@code PlanRunner.rows} until then, which left exec with the collector -- exec streams every answer to the writer its
 * caller hands it. The test runner has its own ({@code testexec.Rows}).
 */
public record PlanRows(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {

    public PlanRows {
        columns = List.copyOf(columns);
        rows = List.copyOf(rows);
    }

    /** {@code read}'s rows inside the open program, collected whole (the walker streams them to the writer it is
     *  handed, {@code ProgramRunner.OpenProgram#read}). */
    public static PlanRows read(com.legend.exec.ProgramRunner.OpenProgram open, ExecutionPlan.Node read,
            @com.legend.base.Nullable StatementOrigin origin,
            Map<String, com.legend.exec.PlanParameters.Checked> bindings) throws IOException {
        Collector collector = new Collector();
        open.read(read, origin, bindings, collector);
        Collector.Collected c = collector.collected();
        return new PlanRows(c.columns(), c.rows());
    }

    /** {@code plan}'s answer, run with {@code values} on a session of {@code sessions} and collected whole. */
    public static PlanRows of(ExecutionPlan plan, Map<String, ?> values, PlanSessions.Source sessions,
            java.util.UUID execution) throws IOException {
        Collector collector = new Collector();
        PlanRunner.stream(plan, values, sessions, collector, com.legend.result.Batcher.DEFAULT_CAPACITY, execution);
        Collector.Collected c = collector.collected();
        return new PlanRows(c.columns(), c.rows());
    }
}
