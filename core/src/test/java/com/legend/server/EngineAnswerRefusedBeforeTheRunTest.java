// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.exec.PlanSessions;
import com.legend.exec.ProductRun;
import com.legend.exec.SessionSource;
import com.legend.executionplan.ExecutionPlan;
import com.legend.result.Output;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AN ENGINE ANSWER THE EDGE HAS NO FORM FOR IS REFUSED BEFORE THE FIRST STATEMENT (the P2 checkpoint audit's S8,
 * 2026-11-16): JSON or Arrow is the caller's choice of output at run time, which the plan cannot know, so the edge's
 * receiver refuses an answer it cannot write (a value under pure/v1's Arrow; under its JSON, a value whose type the
 * engine's builder has no spelling of) when the run makes its writer from the plan and the output -- before any session
 * opens or any statement is sent. Every session here refuses to open: the answer is the receiver's refusal, never a
 * session's. Since step 8's part B (item 8, 2026-11-30) the JSON answers a value it has a spelling of: its receiver
 * refuses nothing, and the run goes on to its session.
 */
class EngineAnswerRefusedBeforeTheRunTest {

    private static final String NO_SESSION = "refused before the first statement: no session is opened";

    private static ExecutionPlan valuePlan() {
        String model = """
                ###Relational
                Database s::DB ( Table T ( ID INTEGER PRIMARY KEY ) )
                ###Connection
                RelationalDatabaseConnection s::Conn
                {
                    store: s::DB;
                    type: DuckDB;
                    specification: LocalH2 { testDataSetupCSV: 'default\\nT\\nID\\n1\\n'; };
                    auth: DefaultH2;
                }
                ###Runtime
                Runtime s::RT { mappings: []; connections: [ s::DB: [ c1: s::Conn ] ]; }
                """;
        return com.legend.Compiler.query(com.legend.Compiler.compileModel(model),
                "|#>{s::DB.T}#->map(r|$r.ID)->toOne()").executionPlan("s::RT");
    }

    private static com.legend.edge.PureV1Writer.Facts facts(com.legend.edge.PureV1Writer.ValueAnswer value) {
        return new com.legend.edge.PureV1Writer.Facts(Map.of(), Map.of(), "__|__", value);
    }

    /** The facts of a value whose type the engine's builder has no spelling of. */
    private static final com.legend.edge.PureV1Writer.Facts REFUSED = facts(new com.legend.edge.PureV1Writer.ValueAnswer(
            "SCALAR", null, "a value's answer: refused by this test's facts"));

    /** The facts of a value the engine's builder spells (an Integer's). */
    private static final com.legend.edge.PureV1Writer.Facts SPELLED = facts(new com.legend.edge.PureV1Writer.ValueAnswer(
            "SCALAR", "Integer", null));

    private static RuntimeException ran(ExecutionPlan plan, Output output) {
        return assertThrows(RuntimeException.class, () -> ProductRun.run(plan, new SessionSource.None(NO_SESSION),
                PlanSessions.refusing(NO_SESSION), ProductRun.Establish.AS_GIVEN, output, 100,
                java.util.UUID.randomUUID()));
    }

    @Test
    void aValueTheEngineHasNoFormForIsRefusedBeforeAnySessionOpens() {
        ExecutionPlan plan = valuePlan();
        assertEquals(ExecutionPlan.TdsResult.Shape.VALUE, plan.answerShape());
        // the JSON, of a value whose type its builder has no spelling of: the facts' refusal
        RuntimeException json = ran(plan, new Output.Rows(com.legend.edge.EngineAnswers.engine(
                new java.io.StringWriter(), REFUSED)));
        assertTrue(json instanceof com.legend.error.NotImplementedException
                && json.getMessage().contains("refused by this test's facts"), String.valueOf(json));
        // Arrow, of any value, spelled or not: what legend-engine answers there is unasked
        for (com.legend.edge.PureV1Writer.Facts facts : java.util.List.of(REFUSED, SPELLED)) {
            RuntimeException arrow = ran(plan, new Output.Rows(com.legend.edge.EngineAnswers.arrow(
                    new java.io.ByteArrayOutputStream(), facts)));
            assertTrue(arrow instanceof com.legend.error.NotImplementedException
                    && arrow.getMessage().contains("ARROW_IPC serialization is unprobed"), String.valueOf(arrow));
        }
    }

    /** The JSON of a value whose type its builder spells is no refusal (step 8's part B, item 8, 2026-11-30): the
     *  receiver takes the plan, and the run goes on to its session -- here the one that refuses to open. */
    @Test
    void aSpelledValueUnderTheEnginesJsonGoesOnToItsSession() {
        RuntimeException refused = ran(valuePlan(), new Output.Rows(com.legend.edge.EngineAnswers.engine(
                new java.io.StringWriter(), SPELLED)));
        assertTrue(String.valueOf(refused.getMessage()).contains(NO_SESSION), String.valueOf(refused));
    }
}
