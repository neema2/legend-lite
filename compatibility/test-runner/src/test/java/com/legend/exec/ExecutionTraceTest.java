// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.database.Databases;
import com.legend.executionplan.ExecutionPlan;
import com.legend.result.Batch;
import com.legend.edge.PureV1Writer;
import com.legend.result.ResultSink;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AN EXECUTION'S TRACE (C1's second half, the user's ruling of 2026-11-10, "Agree with all"; built 2026-11-12 by the C
 * checkpoint's code audit, SHOULD-FIX 4): each execution has one id, as upstream's {@code ExecutionState} has its
 * {@code execID}; it is a fact of the answer, told its writer before its columns ({@code result.Answer}, the
 * one-edition program's L7, census C35, 2026-12-03: until then the run told its listener the id, a hook of its own), the
 * id its statements' stamps bind, and the id the answer's activity reports. The id is its DOOR's (the user's ruling of 2026-11-12, "Do the exec id as
 * part of C"): minted where the run starts ({@code Execution}, {@code TestExecution}) and passed into exec, which makes
 * none; here the test is the door, and passes the id it chooses.
 */
class ExecutionTraceTest {

    /** A plan whose one statement reads its own stamp: the execution-trace comment, bound when the plan runs. */
    private static ExecutionPlan stampReader() {
        ExecutionPlan.Target target = new ExecutionPlan.Target(new ExecutionPlan.Database.Platform(
                com.legend.planner.ConnectionPlans.type(Databases.PLATFORM), null), List.of(), List.of(), null, null, null);
        ExecutionPlan.Sql sql = new ExecutionPlan.Sql("SELECT CAST(? AS VARCHAR)", List.of(new ExecutionPlan.Slot(
                "#stamp0", new ExecutionPlan.Binding.One("VARCHAR", null))), target, null).stamped("#stamp0");
        return ExecutionPlan.reading(List.of(), PlanRunnerTest.cell(sql));
    }

    /** What a sink was told, in order: the answer's execution's id, then "columns", each cell, then "end". */
    private static final class Told implements ResultSink {
        final List<Object> told = new ArrayList<>();

        @Override
        public void answers(com.legend.result.Answer answer) {
            told.add(answer.execution());
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) {
            told.add("columns");
        }

        @Override
        public void batch(Batch batch) {
            for (int r = 0; r < batch.size(); r++) {
                told.add(batch.get(r, 0));
            }
        }

        @Override
        public void end() {
            told.add("end");
        }
    }

    private static final UUID ONE = UUID.fromString("00000000-0000-4000-8000-000000000001");
    private static final UUID TWO = UUID.fromString("00000000-0000-4000-8000-000000000002");

    /** The answer's writer, made as a door makes it, for the run {@code execution}, then the plan run into it. */
    private static void run(ResultSink receiver, UUID execution) throws IOException {
        ExecutionPlan plan = stampReader();
        PlanRunner.stream(plan, Map.of(), PlanSessions.shared(),
                new com.legend.result.Output.Rows(receiver).writerFor(plan, execution), execution);
    }

    @Test
    void anAnswerNamesItsDoorsIdFirst_andItsStampBindsThatId() throws IOException {
        Told first = new Told();
        run(first, ONE);
        assertEquals(List.of(ONE, "columns", ONE.toString(), "end"), first.told,
                "the door's id, before the columns, and the statement's stamp bound to it (the id itself: legend-engine's comment is the edge's, D1.4)");
        Told second = new Told();
        run(second, TWO);
        assertEquals(List.of(TWO, "columns", TWO.toString(), "end"), second.told,
                "another execution, the id its door passed");
    }

    /** A door that passes a fixed id gets the same activity report, byte for byte: exec adds no value of its own. */
    @Test
    void aFixedIdWritesADeterministicActivityReport() throws IOException {
        List<String> reports = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            StringWriter out = new StringWriter();
            PureV1Writer writer = PureV1Writer.relation(out, columns -> new PureV1Writer.Envelope(
                    "{\"_type\":\"tdsBuilder\",\"columns\":[]}", "SELECT 1", List.of("n")), ONE);
            PlanRunner.stream(stampReader(), Map.of(), PlanSessions.shared(), writer, ONE);
            reports.add(out.toString());
        }
        assertEquals(reports.get(0), reports.get(1), "one id, one report");
        assertTrue(reports.get(0).contains(ONE.toString()), reports.get(0));
    }

    /** The run's scope carries the id its door passed and mints none: a run of one statement, which reads none, has
     *  none. */
    @Test
    void theRunsScopeCarriesTheDoorsIdAndMintsNone() {
        try (var run = com.legend.base.RunScope.enter(ONE)) {
            assertEquals(ONE, com.legend.base.RunScope.execution());
        }
        try (var run = com.legend.base.RunScope.enter()) {
            assertEquals(null, com.legend.base.RunScope.currentExecution());
            assertThrows(IllegalStateException.class, com.legend.base.RunScope::execution);
        }
        assertThrows(NullPointerException.class, () -> com.legend.base.RunScope.enter((java.util.UUID) null));
    }

    @Test
    void theAnswersActivityReportsTheExecutionThatRanItsSql() throws IOException {
        StringWriter out = new StringWriter();
        UUID[] told = {null};
        PureV1Writer writer = PureV1Writer.relation(out, columns -> new PureV1Writer.Envelope(
                "{\"_type\":\"tdsBuilder\",\"columns\":[]}", "SELECT 1", List.of("n")), ONE);
        // the writer, the id it is told recorded on the way
        ResultSink recording = new ResultSink() {
            @Override
            public void answers(com.legend.result.Answer answer) {
                told[0] = answer.execution();
                writer.answers(answer);
            }

            @Override
            public void columns(List<ExecutionPlan.Column> columns) throws IOException {
                writer.columns(columns);
            }

            @Override
            public void batch(Batch batch) throws IOException {
                writer.batch(batch);
            }

            @Override
            public void end() throws IOException {
                writer.end();
            }
        };
        run(recording, ONE);
        assertTrue(out.toString().contains("\"comment\":\"-- \\\"executionTraceID\\\" : \\\"" + told[0] + "\\\"\""),
                "the activity's comment names the run's execution: " + out);
    }

    /** A writer of the engine's answer is made for an execution, its door's id: made for none, it is refused by name,
     *  where it is made -- before the run, or after it (PCT's route, a host's answer) -- so no writer reports none. */
    @Test
    void aWriterMadeForNoExecutionIsRefusedByName() {
        IllegalStateException refused = assertThrows(IllegalStateException.class, () -> PureV1Writer.relation(
                new StringWriter(), columns -> new PureV1Writer.Envelope("{}", "SELECT 1", List.of("n")), null));
        assertTrue(refused.getMessage().contains("the run named no execution"), refused.getMessage());
        ExecutionPlan relation = ExecutionPlan.reading(List.of(), new ExecutionPlan.TdsResult(
                ExecutionPlan.TdsResult.Shape.RELATION, List.of(), stampReader().answerSql()));
        // an answer is a run's: told for none, refused by name where the writer is made (result.Answer)
        NullPointerException arrow = assertThrows(NullPointerException.class, () -> new com.legend.result.Output.Rows(
                com.legend.edge.EngineAnswers.arrow(new java.io.ByteArrayOutputStream(), null)).writerFor(relation, null));
        assertTrue(arrow.getMessage().contains("every answer is one run's"), arrow.getMessage());
    }

    /** One answer is one execution's: a writer made for one, told an answer of another, refuses by name. */
    @Test
    void aWriterToldAnotherExecutionRefusesByName() {
        PureV1Writer writer = PureV1Writer.relation(new StringWriter(), columns -> new PureV1Writer.Envelope(
                "{}", "SELECT 1", List.of("n")), ONE);
        writer.answers(com.legend.result.Answer.unstated(ExecutionPlan.TdsResult.Shape.RELATION, ONE));
        IllegalStateException refused = assertThrows(IllegalStateException.class, () -> writer.answers(
                com.legend.result.Answer.unstated(ExecutionPlan.TdsResult.Shape.RELATION, TWO)));
        assertTrue(refused.getMessage().contains("one answer is one execution's"), refused.getMessage());
    }

    /** A stamp any statement of the plan reads is bound at the run's start (the re-audit's note 3, 2026-11-12: until
     *  then a query or a check bound its own as it was sent, and a write reading one -- an activity row's insert --
     *  found it unbound at run). Reverted, the insert's slot is refused as unbound. */
    @Test
    void aStampAWriteReadsIsBoundAtTheRunsStart() throws IOException {
        ExecutionPlan.Target target = stampReader().answerSql().target();
        ExecutionPlan.Sql insert = new ExecutionPlan.Sql("INSERT INTO exec_trace_activity VALUES (CAST(? AS VARCHAR))",
                List.of(new ExecutionPlan.Slot("#stamp0", new ExecutionPlan.Binding.One("VARCHAR", null))), target,
                null);
        ExecutionPlan plan = ExecutionPlan.reading(List.of(), new ExecutionPlan.Sequence(List.of(
                new ExecutionPlan.Update(ExecutionPlan.Sql.of("CREATE OR REPLACE TEMP TABLE exec_trace_activity"
                        + " (c VARCHAR)", target), null),
                new ExecutionPlan.Update(insert, null),
                PlanRunnerTest.cell(ExecutionPlan.Sql.of("SELECT c FROM exec_trace_activity", target)))));
        Told told = new Told();
        // the writer made as a door makes it, which tells it the run's id (census C35, 2026-12-03: until then the runner
        // told a bare sink the id itself, ResultSink.execution)
        PlanRunner.stream(plan, Map.of(), PlanSessions.shared(),
                new com.legend.result.Output.Rows(told).writerFor(plan, ONE), ONE);
        assertEquals(List.of(ONE, "columns", ONE.toString(), "end"), told.told);
    }

    // (aRunReadingNoStampBindsNothing_itsValuesNotCopied, of exec's package-private PlanRunner.executionsBound: moved to
    // the core's own exec tests, PlanRunnerTest, by step 9's S11, 2026-11-30 -- this test, compatibility's, reached it by
    // sharing exec's package)

    @Test
    void noIdIsReadOutsideARun() {
        assertThrows(IllegalStateException.class, com.legend.base.RunScope::execution);
        assertEquals(null, com.legend.base.RunScope.currentExecution());
    }
}
