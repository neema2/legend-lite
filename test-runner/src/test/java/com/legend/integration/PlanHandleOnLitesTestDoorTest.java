// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.legend.error.NotImplementedException;
import com.legend.testing.LaneFloor;
import com.legend.testing.Program;
import java.sql.Connection;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A plan handle on lite's TEST-BODY door ({@code testdoor.TestExecution.runProgram}, through the test runner's helper
 * {@code testing.Program}), shape by shape: the same four shapes, and the same answers, as on the product's door
 * ({@code core}'s {@code PlanHandleOnLitesDoorTest}). Written with the audit of build 3 of the one-edition program
 * (2026-12-04, its fix F1): the test door's own check of a body ({@code UpstreamPlans#check}), which refused any body
 * binding a plan handle on lite's door -- the plan an execute runs included -- and none on the compatibility doors, is
 * deleted; the planner's refusal ({@code planner.StepAfterInlining#checked}) and the resolver refuse every handle the
 * plan-execute normalization does not consume, the same on every door, by one sentence (register S427).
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

    /** The body's last statement read, through the test door. */
    private List<List<Object>> last(String expression) {
        return Program.last(model(), "|" + expression, "test::TestRuntime", connection).rows();
    }

    /** Refused by name, by the one sentence (register S427), the exception the product's door throws. */
    private void refusedByName(String expression) {
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> Program.run(model(), "|" + expression, "test::TestRuntime", connection));
        assertSame(NotImplementedException.class, e.getClass(), e.toString());
        assertEquals(com.legend.builtin.NativeFn.NOT_A_USERS_TO_CALL, e.getMessage());
    }

    /** The values of an executed plan: the plan executed is its query executed (the planner's normalization). Until the
     *  audit's fix F1 the test door refused this body whole, where the product's door answered it. */
    @Test
    void theValuesOfAnExecutedPlanAreItsQuerysRows() {
        // the query sorts nothing, so its rows are compared as a set
        assertEquals(Set.of(List.of("Ann"), List.of("Bob")),
                Set.copyOf(last("meta::pure::executionPlan::execute(" + PLAN + ", [], []).values")));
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
