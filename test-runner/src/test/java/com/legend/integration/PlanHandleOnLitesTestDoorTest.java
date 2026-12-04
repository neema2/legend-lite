// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.testing.LaneFloor;
import com.legend.testing.Program;
import java.sql.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A plan handle on lite's TEST-BODY door ({@code testdoor.TestExecution.runProgram}, through the test runner's helper
 * {@code testing.Program}), shape by shape: the same four shapes, and the same answers, as on the product's door
 * ({@code core}'s {@code PlanHandleOnLitesDoorTest}). Written with the audit of build 3 of the one-edition program
 * (2026-12-04, its fix F1): the test door's own check of a body ({@code UpstreamPlans#check}), which refused any body
 * binding a plan handle on lite's door -- the plan an execute runs included -- and none on the compatibility doors, is
 * deleted. Lite's edition refuses {@code executionPlan} where it is typed (commit Y, RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)), so on
 * this door every shape is refused at TYPE by one sentence (register S427). WITHOUT Y (measured on the build's tree
 * before Y, with F1, 2026-12-04): all four are refused on this door by the test planner's body-class rule, before the
 * planner's sentence is reached -- a NotImplementedException whose message begins "the program road does not plan this
 * body: no class admits the body [declares-test-data,last-query]" (the model declares its test data); the product's
 * door answers the values with the query's rows and refuses the three others by the planner's sentence. A revert of Y
 * re-pins this test to that refusal (the build's record, builds-2026-12-04/build-3-follow-ups.md).
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class PlanHandleOnLitesTestDoorTest {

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

    private Connection connection;

    @BeforeEach
    void setUp() throws Exception {
        connection = LaneFloor.backend().open();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    private String model() {
        return MODEL.formatted(LaneFloor.backend().type());
    }

    /** Refused by name where lite's edition types {@code executionPlan} (commit Y): the exception the product's door
     *  throws, its type, its phase and the one sentence (register S427). */
    private void refusedByName(String expression) {
        ModelException e = assertThrows(ModelException.class,
                () -> Program.run(model(), "|" + expression, "test::TestRuntime", connection));
        assertSame(ModelException.class, e.getClass(), e.toString());
        assertEquals(LegendCompileException.Phase.TYPE, e.phase(), e.toString());
        assertEquals(com.legend.builtin.NativeFn.NOT_A_USERS_TO_CALL, e.getMessage());
    }

    /** The values of an executed plan: refused by name (commit Y). Without Y the body-class rule refuses it on this door
     *  (above), where the product's door answers the query's rows; until the audit's fix F1 the test door's own check
     *  refused it by S427's sentence. */
    @Test
    void theValuesOfAnExecutedPlanAreRefusedByName() {
        refusedByName("meta::pure::executionPlan::execute(" + PLAN + ", [], []).values");
    }

    /** A plan executed, its result whole: the normalization plans an executed plan's values and its frame, never its
     *  whole result, so the plan is refused by name. */
    @Test
    void anExecutedPlanWholeIsRefusedByName() {
        refusedByName("meta::pure::executionPlan::execute(" + PLAN + ", [], [])");
    }

    /** A plan handle itself has no value of the core's: refused by name. */
    @Test
    void aPlanHandleIsRefusedByName() {
        refusedByName(PLAN);
    }

    /** Navigating a plan handle reads legend-engine's plan: refused by name. */
    @Test
    void aNavigatedPlanHandleIsRefusedByName() {
        refusedByName(PLAN + ".rootExecutionNode.resultType");
    }
}
