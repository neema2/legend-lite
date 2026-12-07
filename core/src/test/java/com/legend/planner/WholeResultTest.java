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

    /** A whole Result over a relation whose columns are not known when the query is planned -- a pivot whose columns
     *  nothing names -- is refused by name, under a placeholder mapping and a named one alike (the narrow audit of
     *  db52f073, 2026-12-07: on DuckDB it answered {@code "values":[{}]}, its values' keys the plan's, which has none;
     *  refused as a placeholder's "SQL is not written" until the backfill build's item F, on main a named mapping's
     *  answer). */
    @Test
    @DisplayName("a pivot whose columns nothing names has no whole Result: refused by name")
    void aWholeResultOfColumnsNotKnownWhenPlannedIsRefused() {
        for (String mapping : List.of("^meta::pure::mapping::Mapping(name='')", "m::M")) {
            String query = "|meta::pure::router::execute(|#>{s::DB.T}#->select(~[ID, NAME])->pivot(~NAME,"
                    + " ~[n: x | $x.ID : y | $y->plus()])->from(s::RT), " + mapping
                    + ", ^meta::core::runtime::Runtime(), [])";
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class,
                    () -> Compiler.query(Compiler.compileModel(MODEL), query).executionPlan("s::RT"), mapping);
            assertTrue(refused.getMessage().contains("the whole Result of a relation whose columns are not known when"
                    + " the query is planned"), refused.getMessage());
        }
    }

    /** The same relation under legend-pure's two TDS documents, {@code toJSON} and
     *  {@code tdsToJSONKeyValueObjectString}: refused by name in the one helper all three JSON documents share (the
     *  narrow audit of 5109ebda, S1, 2026-12-07: they answered {@code {"columns":[],"rows":[{"values":[]}...]}} and
     *  {@code [{},{}]}, the generated columns lost). */
    @Test
    @DisplayName("toJSON and tdsToJSONKeyValueObjectString of a pivot whose columns nothing names: refused by name")
    void theTdsJsonDocumentsOfColumnsNotKnownWhenPlannedAreRefused() {
        String pivot = "#>{s::DB.T}#->select(~[ID, NAME])->pivot(~NAME, ~[n: x | $x.ID : y | $y->plus()])";
        for (String[] doc : new String[][] {{"meta::json::toJSON", "toJSON"},
                {"meta::json::tdsToJSONKeyValueObjectString", "tdsToJSONKeyValueObjectString"}}) {
            String query = "|" + pivot + "->" + doc[0] + "()";
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class,
                    () -> Compiler.query(Compiler.compileModel(MODEL), query).executionPlan("s::RT"), doc[0]);
            assertEquals(doc[1] + " of a relation whose columns are not known when the query is planned (a pivot"
                    + " whose columns nothing names, or a grid whose columns only the database names): its keys exist"
                    + " only once the database is asked", refused.getMessage());
        }
    }

    /** A join whose RIGHT side is a pivot whose columns nothing names is refused by name where it is typed: the joined
     *  schema carried the left's templates alone, so the pivot's generated columns left the answer silently (the narrow
     *  audit of 5109ebda, 2026-12-07: {@code [{"ID":1,"K":1},{"ID":2,"K":2}]} on DuckDB, measured). The pivot on the
     *  LEFT keeps them. Not a whole Result's question: the plain query lost them too. */
    @Test
    @DisplayName("a join with a pivot whose columns nothing names on its right is refused by name; on its left it answers")
    void aJoinWithAPivotOnItsRightIsRefused() throws Exception {
        String pivot = "#>{s::DB.T}#->select(~[ID, NAME])->extend(~K: x | $x.ID)->pivot(~NAME, ~[n: x | $x.ID : y | $y->plus()])";
        String right = "|#>{s::DB.T}#->select(~[ID])->join(" + pivot + ", meta::pure::functions::relation::JoinKind.INNER,"
                + " {a, b | $a.ID == $b.K})->from(s::RT)";
        com.legend.error.NotImplementedException refused = assertThrows(com.legend.error.NotImplementedException.class,
                () -> Compiler.query(Compiler.compileModel(MODEL), right).executionPlan("s::RT"));
        assertEquals(JOIN_REFUSED, refused.getMessage());
        String left = "|" + pivot + "->join(#>{s::DB.T}#->select(~[ID]), meta::pure::functions::relation::JoinKind.INNER,"
                + " {a, b | $a.K == $b.ID})->from(s::RT)";
        StringWriter w = new StringWriter();
        try (Connection c = TestBackends.platform().open()) {
            com.legend.Execution.run(MODEL, left, "s::RT", com.legend.exec.SessionSource.given(TestSessions.over(c)),
                    com.legend.exec.PlanSessions.of(TestSessions.over(c)), new com.legend.result.Output.JsonRows(w));
        }
        assertEquals("[{\"K\":1,\"Acme__|__n\":1,\"Beta__|__n\":null,\"ID\":1},"
                + "{\"K\":2,\"Acme__|__n\":null,\"Beta__|__n\":2,\"ID\":2}]", w.toString());
    }

    private static final String JOIN_REFUSED = "a join over a relation whose columns nothing names (a pivot's generated"
            + " columns, or a grid's columns only the database names): the join's result would not carry them -- name its"
            + " columns with a cast before the join";

    /** Every other join form whose type drops an operand's generated columns, refused by name by the one check (the
     *  narrow audit of b0c5ff66, SHOULD-FIX 1, 2026-12-07): a prefix join and a legacy TDS join with the pivot on the
     *  LEFT, an asOfJoin with it on the RIGHT, a prefixed asOfJoin with it on the left. Each planned plain rows without
     *  its generated columns until then (by reading; the prefix join's {@code [{"K":1,"p_ID":1},...]}). */
    @Test
    @DisplayName("every join form that would drop a pivot's generated columns is refused by name")
    void everyJoinFormThatDropsAPivotsColumnsIsRefused() {
        String pivot = "#>{s::DB.T}#->select(~[ID, NAME])->extend(~K: x | $x.ID)->pivot(~NAME, ~[n: x | $x.ID : y | $y->plus()])";
        String ids = "#>{s::DB.T}#->select(~[ID])";
        List<String> answered = new java.util.ArrayList<>();
        for (String q : List.of(
                // a prefix join, the pivot on the left
                "|" + pivot + "->join(" + ids + ", meta::pure::functions::relation::JoinKind.INNER, {a, b | $a.K == $b.ID},"
                        + " 'p_')->from(s::RT)",
                // the legacy TDS join on a shared key, the pivot on the left
                "|" + pivot + "->join(" + ids + "->rename(~ID, ~K), meta::relational::metamodel::join::JoinType.INNER,"
                        + " ['K'])->from(s::RT)",
                // an asOfJoin, the pivot on the right
                "|" + ids + "->asOfJoin(" + pivot + ", {a, b | $a.ID > $b.K})->from(s::RT)",
                // a prefixed asOfJoin, the pivot on the left
                "|" + pivot + "->asOfJoin(" + ids + ", {a, b | $a.K > $b.ID}, {a, b | $a.K == $b.ID}, 'p_')->from(s::RT)")) {
            try {
                Compiler.query(Compiler.compileModel(MODEL), q).executionPlan("s::RT");
                answered.add(q);
            } catch (com.legend.error.NotImplementedException e) {
                assertEquals(JOIN_REFUSED, e.getMessage(), q);
            }
        }
        assertEquals(List.of(), answered, "planned, not refused");
    }
}
