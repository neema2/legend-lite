// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Program;
import java.sql.Connection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * THE FRAME BOUNDARY, IN LEGEND-ENGINE'S EDITION (piece 2(b), 2026-12-06; the user's ruling 1A of that day: "in engine
 * mode things outside database are pure meaning even though WE do everything in database"). An {@code execute(...)}'s
 * result is a boundary read from the program's shape: the query inside means the database, the code that reads its
 * rows means Pure. Since this build the boundary is marked IN THE TYPED TREE ({@code TypedFrom.executeRows}, where the
 * execute's chain is assembled), and every statement of every program is placed around it by one rule
 * ({@code UserCallInliner}): until then a test body's code was placed so by a question the planner asked of the
 * program ({@code ProgramKinds.answersAsATest}), and a spike that placed it by the query rule instead moved this
 * meaning silently in 166 corpus tests. Each case runs a legend-engine test body as legend-engine's runners read it
 * ({@code compat.UpstreamTestBodies.admitted}, whatever door this run of the edge's tests is) on the platform's database, and holds
 * Pure's answer where the database's would differ:
 * <ul>
 *   <li>{@code toOne()} of an empty frame's values RAISES (Pure's), read three ways; on the platform's database the
 *       database's to-one reader raises too, so this case pins Pure's answer without telling the two rules apart;</li>
 *   <li>a comparison across types around a frame's row is Pure's ({@code 1 == 1.0} false); the database's is
 *       true (checked 2026-12-06: with the frame's mark ignored, so the statement falls to the query rule, these
 *       cases fail);</li>
 *   <li>the same through a let that reads the frame, and in a statement that reads the frame twice (its chain inlined
 *       a second time, read as its CTE).</li>
 * </ul>
 */
class FrameBoundaryTest {

    private static final String MODEL = """
            ###Pure
            Class m::P { id: Integer[1]; name: String[1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32) ) )
            ###Mapping
            Mapping m::M ( m::P: Relational { ~mainTable [s::DB] T id: T.ID, name: T.NAME } )
            ###Connection
            RelationalDatabaseConnection s::C { store: s::DB; type: %s; specification: LocalH2 {
                testDataSetupSqls: ['CREATE TABLE T (ID INTEGER PRIMARY KEY, NAME VARCHAR(32))',
                    'INSERT INTO T VALUES (1, \\'a\\')']; }; auth: DefaultH2; }
            ###Runtime
            Runtime m::RT { mappings: [m::M]; connections: [ s::DB: [ c0: s::C ] ]; }
            """.formatted(com.legend.database.Databases.PLATFORM.name());

    /** A session on the platform's database; the model's connection loads its one row, (1, 'a'). */
    private static Connection seeded() throws Exception {
        return TestBackends.platform().open();
    }

    /** {@code body} as legend-engine's runners read it ({@code UpstreamTestBodies.admitted}: its code typed in
     *  legend-engine's edition), planned with legend-engine's connection data and judged by the host judge, whatever door
     *  this run of the edge's tests is (no door named: the harness's doors are pinned, SystemOneEditionFinishLineTest). */
    private static Program.Report atLegendEnginesDoor(Connection c, String body) {
        return Program.run(MODEL, body, "m::RT", c, com.legend.testdoor.ExecuteOptions.NONE
                        .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST),
                com.legend.compat.AppealRun.with(null), com.legend.compat.UpstreamTestBodies::admitted);
    }

    private static String frame(String filter) {
        return "let r = meta::pure::router::execute(|m::P.all()->filter(p|" + filter
                + "), m::M, m::RT.runtimeValue, []);";
    }

    @Test
    @DisplayName("toOne() of an empty frame's values raises, as Pure's does")
    void toOneOfAnEmptyFrameRaises() throws Exception {
        try (Connection c = seeded()) {
            // the frame holds the row: the body passes
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertEquals('a', $r.values->toOne().name);}").passed());
            // no row: Pure's toOne raises -- never an assert that failed on no value
            for (String read : java.util.List.of("$r.values->toOne().name", "$r.values->map(p|$p.name)->toOne()",
                    "$r.values.name->toOne()")) {
                RuntimeException raised = assertThrows(RuntimeException.class, () -> atLegendEnginesDoor(c, "{|"
                        + frame("$p.id == 99") + " assertEquals('a', " + read + ");}"), read);
                assertFalse(raised instanceof com.legend.error.AssertFailed, read + ": toOne() of no value answered no"
                        + " value, the database's meaning, where Pure's raises: " + raised);
            }
        }
    }

    @Test
    @DisplayName("a comparison across types around a frame's row is Pure's: 1 == 1.0 is false")
    void aComparisonAcrossTypesAroundAFrameIsPures() throws Exception {
        try (Connection c = seeded()) {
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertFalse($r.values->toOne().id == 1.0);}").passed());
        }
    }

    @Test
    @DisplayName("a frame read through a let, and read twice in one statement, is still a frame")
    void aFrameReadThroughALetOrTwiceIsStillAFrame() throws Exception {
        try (Connection c = seeded()) {
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " let one = $r.values->toOne(); assertFalse($one.id == 1.0);}").passed());
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertFalse($r.values->toOne().id == 1.0 || $r.values->at(0).id == 1.0);}").passed());
        }
    }

    /** A PRODUCT query at legend-engine's door that reads an inline {@code execute(...)}'s rows (pure/v1's execute, its
     *  comparisons admitted as legend-engine's, {@code EngineComparisons.asTheDatabases}): the code around the frame is
     *  Pure's, as in a test body -- one rule for every program (piece 2(b): on {@code main} a product statement holding a
     *  frame was placed whole by the query rule, the database's meaning, so this answered true). */
    @Test
    @DisplayName("a product query at legend-engine's door reads an inline execute's rows with Pure's meaning around it")
    void aProductQueryReadingAnInlineExecuteIsPuresAroundIt() throws Exception {
        String query = "|meta::pure::router::execute(|m::P.all()->filter(p|$p.id == 1), m::M, m::RT.runtimeValue,"
                + " []).values->toOne().id == 1.0";
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(java.util.List.of(false)), productAnswer(query),
                query);
    }

    /** {@code query}'s rows as legend-engine's door plans a product query (its comparisons admitted as
     *  legend-engine's), on the platform's database. */
    private static java.util.List<java.util.List<Object>> productAnswer(String query) throws Exception {
        com.legend.executionplan.ExecutionPlan plan = EngineComparisons.asTheDatabases(com.legend.Compiler.query(
                com.legend.Compiler.compileModel(MODEL), query)).executionPlan("m::RT", java.util.Set.of());
        try (Connection c = seeded()) {
            return com.legend.testexec.Rows.of(plan, java.util.Map.of(),
                    plan.sendsTheAnswer()
                            ? com.legend.exec.PlanSessions.acquired(com.legend.testbackend.TestSessions.over(c),
                                    plan.answerSql().target())
                            : com.legend.exec.PlanSessions.of(com.legend.testbackend.TestSessions.over(c)),
                    java.util.UUID.randomUUID()).rows();
        }
    }

    /** A query's OWN {@code ->from(...)} is NOT a boundary (the orchestrator's correction of piece 2(b), 2026-12-06,
     *  reverting the audit's B2): legend-engine's router routes the code after a {@code from} with the query, in the
     *  store's cluster, so the database answers it -- {@code from} routes its argument under a store strategy
     *  ({@code core/pure/router/store/routing.pure:688-735}), and a function after it joins the store's cluster when the
     *  store supports it ({@code core/pure/router/store/cluster.pure:318}; relational's {@code supports},
     *  {@code core_relational/relational/contract/storeContract.pure:62,215-222}, reads {@code supportedFunctions},
     *  {@code pureToSQLQuery/pureToSQLQuery.pure:9947-9976}, which hold {@code equal} at :10791, {@code toOne} at :10793
     *  and {@code substring} at :10642). Only a handed-over query (an {@code execute(...)}'s, ruling 1b (iii)) is a
     *  boundary. So {@code 1 == 1.0} after a query's own {@code from} is the database's comparison, true, in a test body
     *  (a moved answer: Pure's false on main, where a test body's code around its frames was placed outside any store
     *  query) and in a product query (main's answer, unchanged).
     *
     *  <p>NOT legend-engine's answer for THIS body (the backfill audit's item H, 2026-12-07, read from the pinned sources;
     *  the credit above is corrected by the build audit's NIT of that day): in a TEST BODY, legend-engine runs the
     *  three-argument {@code from} as its Pure body, {@code { $t }} ({@code core/pure/mapping/mappingExtension.pure:404-407}),
     *  since only the router, plan generation and the protocol handle it and none sees a test body's top level; so
     *  {@code P.all()} finds no in-memory instance and {@code toOne()} raises "Cannot cast a collection of size 0 to
     *  multiplicity [1]". legend-pure raises the same. Lite's {@code true} here is the router's placement applied to a
     *  test body, a ruled departure: register row S488 (the user, 2026-12-07, "From() okay"; upstream's raise comes from its
     *  test runner, not from what {@code from} means); this test pins lite's answer, not upstream's. */
    @Test
    @DisplayName("a query's own ->from(...) is not a boundary: the database's meaning after it, lite's answer")
    void aQuerysOwnFromIsNotABoundary_theDatabasesMeaningAfterIt() throws Exception {
        String own = "m::P.all()->filter(p|$p.id == 1)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0";
        try (Connection c = seeded()) {
            assertTrue(atLegendEnginesDoor(c, "{| assert(" + own + ");}").passed());
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(java.util.List.of(true)),
                productAnswer("|" + own), own);
    }

    /** A query handed to {@code toSQLString} is a boundary (ruling 1b (iii)), and the code around the call is outside
     *  any store query. Its comparison across types, {@code ->size() == 1.0} (an Integer against a Float), answers
     *  "never equal" with both sides evaluated, as Pure evaluates them (the placement-pass build's option 2,
     *  2026-12-07: until then legend-pure's rule answered the constant false and the side was not run). The side is a
     *  plan text, so evaluating it meets the refusal of the ruled "no plan or SQL text for tests" (legend-engine's
     *  plan-text functions are not a user's to call), raised by name. A moved answer, the assert's pass to that
     *  refusal, brought to the user by the orchestrator. */
    @Test
    @DisplayName("the code around a toSQLString call evaluates its side: the plan-text refusal, by name")
    void theCodeAroundToSqlStringIsPures() throws Exception {
        try (Connection c = seeded()) {
            RuntimeException raised = assertThrows(RuntimeException.class, () -> atLegendEnginesDoor(c,
                    "{| assertFalse(meta::relational::functions::sqlstring::toSQLString(|m::P.all()->project([p|$p.name],"
                    + " ['n']), m::M, meta::relational::runtime::DatabaseType.H2, [])->size() == 1.0);}"));
            assertTrue(raised.getMessage().contains("legend-engine's plan-text functions")
                    && raised.getMessage().contains("are not a user's to call"), raised.getMessage());
        }
    }
}
