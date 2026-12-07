// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.TestSessions;
import java.io.StringWriter;
import java.sql.Connection;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A PROGRAM ENDING ON A BARE {@code execute(...)} ANSWERS PURE'S WHOLE RESULT (piece 2(b), the user's decision 2 of
 * 2026-12-06, "Yes whole result"), the same on every road: the query's rows ({@code values}) and its one activity, the
 * SQL lite runs for the query and its comment, the answering statement's trace stamp -- no timing (register row
 * S486). On the product's query road the plan's answer is one object, built by the database
 * ({@code ProductStatements.wholeResult}, {@code lowering.JsonEmission.resultValue}); the JSON writer writes its
 * structure, and CSV, which cannot hold an object holding a table, refuses it by name. Until this ruling the product's
 * lowering failed on it ("no scalar lowering registered for resolved overload 'meta::pure::router::execute'") and a test
 * body answered its rows alone.
 */
class WholeResultTest {

    private static final String MODEL = """
            ###Pure
            Class m::P { name: String[1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(20) ) )
            ###Mapping
            Mapping m::M ( m::P: Relational { ~mainTable [s::DB] T name: T.NAME } )
            ###Connection
            RelationalDatabaseConnection s::Conn
            {
                store: s::DB;
                type: DuckDB;
                specification: LocalH2 { testDataSetupSqls: ['CREATE TABLE T (ID INTEGER PRIMARY KEY, NAME VARCHAR(20))',
                    'INSERT INTO T VALUES (1, \\'Acme\\')', 'INSERT INTO T VALUES (2, \\'Beta\\')']; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime s::RT { mappings: [m::M]; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """;

    private static final String QUERY = "|meta::pure::router::execute(|m::P.all()->filter(p|$p.name == 'Acme')"
            + "->project([p|$p.name], ['name']), m::M, s::RT.runtimeValue, [])";

    private static String run(com.legend.result.Output.JsonRows out, StringWriter w) throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            com.legend.Execution.run(MODEL, QUERY, "s::RT",
                    com.legend.exec.SessionSource.given(TestSessions.over(c)),
                    com.legend.exec.PlanSessions.of(TestSessions.over(c)), out);
        }
        w.flush();
        return w.toString();
    }

    @Test
    @DisplayName("the plan answers one object, Pure's Result")
    void thePlanAnswersOneResultObject() {
        ExecutionPlan plan = Compiler.query(Compiler.compileModel(MODEL), QUERY).executionPlan("s::RT");
        ExecutionPlan.TdsResult answer = assertInstanceOf(ExecutionPlan.TdsResult.class, plan.root());
        assertEquals(ExecutionPlan.TdsResult.Shape.OBJECTS, answer.shape());
        assertTrue(com.legend.result.WholeResults.isOne(answer.columns()), answer.columns().toString());
    }

    @Test
    @DisplayName("JSON writes the Result's structure: its values and its one activity, the SQL lite ran and its comment")
    void jsonWritesTheResultsStructure() throws Exception {
        StringWriter w = new StringWriter();
        String json = run(new com.legend.result.Output.JsonRows(w), w);
        Json.Arr answers = assertInstanceOf(Json.Arr.class, Json.parse(json));
        assertEquals(1, answers.items().size(), json);
        Json.Obj result = assertInstanceOf(Json.Obj.class, answers.items().get(0));
        assertEquals(List.of("values", "activities"), List.copyOf(result.fields().keySet()), json);
        assertEquals("[{\"name\":\"Acme\"}]", Json.toCompact(result.getArr("values")), json);
        Json.Arr activities = result.getArr("activities");
        assertEquals(1, activities.items().size(), json);
        Json.Obj activity = assertInstanceOf(Json.Obj.class, activities.items().get(0));
        assertTrue(activity.getString("sql").toLowerCase(java.util.Locale.ROOT).contains("select"), json);
        assertFalse(activity.getString("comment").isEmpty(), json);
        assertEquals(List.of("sql", "comment"), List.copyOf(activity.fields().keySet()), "no timing: " + json);
    }

    @Test
    @DisplayName("CSV cannot hold an object holding a table: refused by name")
    void csvRefusesAWholeResult() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class, () -> com.legend.Execution.run(MODEL, QUERY,
                            "s::RT", com.legend.exec.SessionSource.given(TestSessions.over(c)),
                            com.legend.exec.PlanSessions.of(TestSessions.over(c)),
                            new com.legend.result.Output.Csv(new StringWriter())));
            assertEquals("an execute(...)'s whole Result (an object holding a table) has no CSV form: answer its"
                    + " .values or its .activities instead", refused.getMessage());
        }
    }

    @Test
    @DisplayName("a whole Result whose values are a class's instances is refused by name")
    void aClassRootedResultIsRefused() {
        com.legend.error.NotImplementedException refused = assertThrows(com.legend.error.NotImplementedException.class,
                () -> Compiler.query(Compiler.compileModel(MODEL), "|meta::pure::router::execute(|m::P.all(), m::M,"
                        + " s::RT.runtimeValue, [])").executionPlan("s::RT"));
        assertEquals("a program answering the whole Result of an execute(...) whose query is rooted at a class: its"
                + " values are instances, which have no rows to write -- read its .values through a graph fetch, or its"
                + " .activities", refused.getMessage());
    }

    /** A relation query needs no mapping: its whole Result is answered with its activity, the SQL lite runs, where the
     *  execute's mapping is a placeholder (legend-engine's router runs a store cluster with no mapping under a dummy one,
     *  router_execution.pure:78-82). Refused by name until the backfill audit of 2026-12-07 ("whose query's SQL is not
     *  written", though it was written and ran). */
    @Test
    @DisplayName("a relation query's whole Result under a placeholder mapping answers its activity")
    void aRelationQuerysResultNeedsNoMapping() throws Exception {
        String query = "|meta::pure::router::execute(|#>{s::DB.T}#->select(~[NAME])->from(s::RT),"
                + " ^meta::pure::mapping::Mapping(name=''), ^meta::core::runtime::Runtime(), [])";
        ExecutionPlan plan = Compiler.query(Compiler.compileModel(MODEL), query).executionPlan("s::RT");
        assertTrue(com.legend.result.WholeResults.isOne(
                assertInstanceOf(ExecutionPlan.TdsResult.class, plan.root()).columns()), plan.root().toString());
        StringWriter w = new StringWriter();
        List<String> sent = new java.util.ArrayList<>();
        try (Connection c = com.legend.testbackend.RecordingConnection.wrap(TestBackends.platform().open(), sent)) {
            com.legend.Execution.run(MODEL, query, "s::RT",
                    com.legend.exec.SessionSource.given(TestSessions.over(c)),
                    com.legend.exec.PlanSessions.of(TestSessions.over(c)), new com.legend.result.Output.JsonRows(w));
        }
        String json = w.toString();
        Json.Obj result = assertInstanceOf(Json.Obj.class,
                assertInstanceOf(Json.Arr.class, Json.parse(json)).items().get(0));
        assertEquals("[{\"NAME\":\"Acme\"},{\"NAME\":\"Beta\"}]", Json.toCompact(result.getArr("values")), json);
        Json.Obj activity = assertInstanceOf(Json.Obj.class, result.getArr("activities").items().get(0));
        // the activity is the statement lite sends for the query, not a text beside it (the build audit's NIT,
        // 2026-12-07: checked by contains("select") until then). The whole Result is answered by one statement that
        // carries the query's rows and its activity's text, so the query's own statement is recorded where it is the
        // answer, alone
        List<String> alone = new java.util.ArrayList<>();
        try (Connection c = com.legend.testbackend.RecordingConnection.wrap(TestBackends.platform().open(), alone)) {
            com.legend.Execution.run(MODEL, "|#>{s::DB.T}#->select(~[NAME])->from(s::RT)", "s::RT",
                    com.legend.exec.SessionSource.given(TestSessions.over(c)),
                    com.legend.exec.PlanSessions.of(TestSessions.over(c)),
                    new com.legend.result.Output.JsonRows(new StringWriter()));
        }
        assertEquals(alone.get(alone.size() - 1), activity.getString("sql"), "the query's statement, sent: " + alone);
    }

    /** A dynamic pivot's whole Result on H2 is refused by name, never answered with a text that is not what runs (the
     *  build audit's NIT of 2026-12-07, "a test that reaches E's new refusal", measured): H2 runs a dynamic pivot as a
     *  statement whose columns are written once per key, and its activity's render refuses the pivot first
     *  ({@code DialectCapability}, "pivot reached a dialect without a PIVOT strategy"), so the activity is none and
     *  the whole Result is refused as unwritten -- before {@code PlanAllocations.sent}'s own refusal of a per-key region
     *  (item E) is reached. DuckDB writes PIVOT natively, with no region. No embedded database reaches E's refusal; it
     *  stays the guard for a dialect whose activity render keeps the region (docs/records/build-audit-backfill-2026-12-07,
     *  section 6). */
    @Test
    @DisplayName("a dynamic pivot's whole Result on H2 is refused by name: no one text runs")
    void aDynamicPivotsWholeResultIsRefusedOnH2() throws Exception {
        String query = "|meta::pure::router::execute(|#>{s::DB.T}#->select(~[ID, NAME])"
                + "->pivot(~NAME, ~[s: x | $x.ID : y | $y->plus()])->from(s::RT),"
                + " ^meta::pure::mapping::Mapping(name=''), ^meta::core::runtime::Runtime(), [])";
        String h2 = MODEL.replace("type: DuckDB;", "type: H2;");
        try (Connection c = TestBackends.of(com.legend.model.ConnectionDefinition.DatabaseType.H2).open()) {
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class, () -> com.legend.Execution.run(h2, query,
                            "s::RT", com.legend.exec.SessionSource.given(TestSessions.over(c)),
                            com.legend.exec.PlanSessions.of(TestSessions.over(c)),
                            new com.legend.result.Output.JsonRows(new StringWriter())));
            assertEquals("a program answering the whole Result of an execute(...) whose query's SQL is not written:"
                    + " its activity has no SQL to answer -- read its .values", refused.getMessage());
        }
    }
}
