// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
 * build 3 of the one-edition program, its items 2 and 4, 2026-12-04). On lite's own doors commit Y refuses the handle
 * where it is typed, so this is the one place a test body reaches the planner's own refusal of a handle.
 * <ul>
 *   <li>an assert over a bare handle, and over a navigated handle: no value of the core's, refused by register S427's
 *       sentence ({@code planner.StepAfterInlining.refusal});</li>
 *   <li>a plan executed WITH parameter values: lite's gap, refused by a sentence of its own that says so
 *       ({@code StepAfterInlining.planValuesNotBound}) -- legend-engine runs such a plan; S427's sentence, which says it
 *       refuses the call, was untrue for it.</li>
 * </ul>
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

    /** S427's sentence (builtin.NativeFn.NOT_A_USERS_TO_CALL), as the planner throws it. */
    private static final String S427 = "legend-engine's plan-text functions (toSQLString, toSQLStringPretty,"
            + " toNonExecutableSQLString, planToString, planToStringWithoutFormatting, executionPlan and the DDL text"
            + " generators) are not a user's to call: legend-engine refuses a query or a model that calls one when it"
            + " compiles it (\"Function does not exist\"), and so does this door";

    /** The sentence of a plan executed with parameter values (planner.StepAfterInlining.PLAN_VALUES_NOT_BOUND). */
    private static final String VALUES = "meta::pure::executionPlan::execute with parameter values is not run yet: lite"
            + " plans the plan an execute runs as its query, and binds no parameter values into it";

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

    /** {@code body} run at this run's compatibility door, refused by name: the planner's exception and {@code sentence}
     *  exactly. */
    private void refused(String body, String sentence) {
        NotImplementedException e = assertThrows(NotImplementedException.class, () -> EdgeProgram.run(
                MODEL.formatted(LaneFloor.backend().type()), body, "test::TestRuntime", connection));
        assertSame(NotImplementedException.class, e.getClass(), e.toString());
        assertEquals(sentence, e.getMessage());
    }

    @Test
    void anAssertOverABareHandleIsRefusedByThePlannersSentence() {
        refused("{| assertNotEmpty(" + PLAN + ");}", S427);
    }

    @Test
    void anAssertOverANavigatedHandleIsRefusedByThePlannersSentence() {
        refused("{| assertNotEmpty(" + PLAN + ".rootExecutionNode.executionNodes);}", S427);
    }

    @Test
    void aPlanExecutedWithParameterValuesIsRefusedByASentenceOfItsOwn() {
        refused("{| assertEquals(2, meta::pure::executionPlan::execute(" + PLAN + ", [1], []).values->size());}",
                VALUES);
    }
}
