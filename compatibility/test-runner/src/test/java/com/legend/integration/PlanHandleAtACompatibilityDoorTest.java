// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.error.NotImplementedException;
import com.legend.testing.EdgeProgram;
import com.legend.testing.LaneFloor;
import java.sql.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A plan handle in a test body at a COMPATIBILITY door, where legend-engine's {@code executionPlan} types (legend-pure's
 * and legend-engine's editions admit it): what the PLANNER refuses there, by its exact sentence (the second audit of
 * build 3 of the one-edition program, its items 2 and 4, and the audit of its follow-ups, F-2, F-3 and its item 4's
 * "partly fixed", 2026-12-04). On lite's own doors commit Y refuses the handle where it is typed, so this is the one
 * place a test body reaches the planner's own refusal of a handle.
 * <ul>
 *   <li>an assert over a bare handle, and over a navigated handle: a plan is no value of lite's, refused by the plan's
 *       sentence ({@code builtin.NativeFn.PLAN_NOT_A_VALUE}), which says what lite does not do and claims nothing of
 *       legend-engine -- register S427's sentence, which says legend-engine refuses the call when it compiles it, was
 *       untrue here, where legend-engine's own tests build and run plans (F-3);</li>
 *   <li>a plan executed WITH parameter values, written in place or bound by a let: lite's gap, refused by a sentence of
 *       its own that says so ({@code NoValueOfTheCores.planValuesNotBound}; F-2 for the let);</li>
 *   <li>a plan bound by a let and executed with none: run, as the plan's query.</li>
 * </ul>
 * WHO REFUSES: each refusal is the ONE refusal's -- its exception made in {@code compiler.spec.NoValueOfTheCores}
 * (at the end of store resolution, after the placement pass, or in the frame chain through it), never a resolving
 * class's own (the resolver's executionPlan case, the same sentence, is deleted): the test reads the class that made
 * the exception, the first frame of its stack (the audit's item 4, "partly fixed"). It does not tell which caller of
 * the one refusal threw. (The refusal was {@code planner.StepAfterInlining}'s until the audit of the placement-pass
 * build, 2026-12-07, which moved it to the end of every store resolution; the sentences are unchanged.)
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class PlanHandleAtACompatibilityDoorTest {

    /** One class over one table, its rows the connection's declared test data. */
    private static final String MODEL = """
            ###Pure
            Class model::Employee { name: String[1]; }
            ###Relational
            Database store::EmployeeDb ( Table T_EMPLOYEE (ID INTEGER PRIMARY KEY, NAME VARCHAR(100)) )
            ###Mapping
            Mapping model::EmployeeMapping
            ( model::Employee: Relational { ~mainTable [store::EmployeeDb] T_EMPLOYEE name: T_EMPLOYEE.NAME } )
            ###Connection
            RelationalDatabaseConnection store::C { store: store::EmployeeDb; type: %s;
                specification: LocalH2 {
                    testDataSetupCSV: 'default\\nT_EMPLOYEE\\nID,NAME\\n1,Ann\\n2,Bob\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime test::TestRuntime { mappings: [model::EmployeeMapping]; connections: [ store::EmployeeDb: [ c0: store::C ] ]; }
            """;

    /** A plan of the one query, built with legend-engine's {@code executionPlan(query, mapping, runtime, extensions)}. */
    private static final String PLAN = "meta::pure::executionPlan::executionPlan("
            + "|model::Employee.all()->project([e|$e.name], ['col']), model::EmployeeMapping,"
            + " test::TestRuntime.runtimeValue, [])";

    /** The plan's sentence (builtin.NativeFn.PLAN_NOT_A_VALUE), as the planner throws it. */
    private static final String NOT_A_VALUE = "an execution plan is not a value lite computes: lite never reads,"
            + " compares or navigates one; in legend-engine's and legend-pure's code it runs"
            + " meta::pure::executionPlan::execute of a plan meta::pure::executionPlan::executionPlan builds, with no"
            + " parameter values, as that plan's query";

    /** The sentence of a plan executed with parameter values (compiler.spec.NoValueOfTheCores.PLAN_VALUES_NOT_BOUND). */
    private static final String VALUES = "meta::pure::executionPlan::execute with parameter values is not run yet: lite"
            + " plans the plan an execute runs as its query, and binds no parameter values into it";

    /** The class whose code makes the one refusal. */
    private static final String PLANNER = "com.legend.compiler.spec.NoValueOfTheCores";

    private Connection connection;

    /** A session as the compatibility door's plan declares it: legend-engine's connection data (its H2 settings,
     *  {@code MODE=LEGACY} and the rest), as {@code ServiceSessions} opens one; exec refuses a session that has others
     *  ({@code JdbcStatements.verifySettings}). Until 2026-12-04 (piece 1's round) the lane's product session, which the
     *  H2 lane's run of the one test that runs the plan was refused on. */
    @BeforeEach
    void setUp() throws Exception {
        connection = LaneFloor.backend().open(com.legend.edge.PureText.ENGINE_CONNECTION_DATA);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    private com.legend.testing.Program.Report run(String body) {
        return EdgeProgram.run(MODEL.formatted(LaneFloor.backend().type()), body, "test::TestRuntime", connection);
    }

    /** {@code body} run at this run's compatibility door, refused by name by the PLANNER: its exception, made in the
     *  planner's refusal ({@link #PLANNER}, not the resolver), and {@code sentence} exactly. */
    private void refused(String body, String sentence) {
        NotImplementedException e = assertThrows(NotImplementedException.class, () -> run(body));
        assertSame(NotImplementedException.class, e.getClass(), e.toString());
        assertEquals(sentence, e.getMessage());
        StackTraceElement[] made = e.getStackTrace();
        assertEquals(PLANNER, made[0].getClassName(), "made by the planner's refusal, not the resolver's: "
                + java.util.Arrays.toString(java.util.Arrays.copyOf(made, Math.min(4, made.length))));
    }

    @Test
    void anAssertOverABareHandleIsRefusedByThePlansSentence() {
        refused("{| assertNotEmpty(" + PLAN + ");}", NOT_A_VALUE);
    }

    @Test
    void anAssertOverANavigatedHandleIsRefusedByThePlansSentence() {
        refused("{| assertNotEmpty(" + PLAN + ".rootExecutionNode.executionNodes);}", NOT_A_VALUE);
    }

    @Test
    void aPlanExecutedWithParameterValuesIsRefusedByASentenceOfItsOwn() {
        refused("{| assertEquals(2, meta::pure::executionPlan::execute(" + PLAN + ", [1], []).values->size());}",
                VALUES);
    }

    /** F-2: the plan bound by a let, then executed with parameter values -- the same sentence as the plan written in
     *  place, not the plan's (the let's value is the plan the execute runs). */
    @Test
    void aPlanBoundByALetAndExecutedWithParameterValuesIsRefusedByTheSameSentence() {
        refused("{| let plan = " + PLAN + "; let r = $plan->meta::pure::executionPlan::execute([1], []);"
                + " assertSize($r.values->at(0)->cast(@meta::pure::tds::TabularDataSet).rows, 2);}", VALUES);
    }

    /** The same let executed with no parameter values: the plan's query, run. */
    @Test
    void aPlanBoundByALetAndExecutedWithNoValuesRuns() {
        com.legend.testing.Program.Report report = run("{| let plan = " + PLAN + "; let r ="
                + " $plan->meta::pure::executionPlan::execute([], []);"
                + " assertSize($r.values->at(0)->cast(@meta::pure::tds::TabularDataSet).rows, 2);}");
        assertTrue(report.passed() && report.verdicts().size() == 1, report.toString());
    }
}
