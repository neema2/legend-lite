package com.legend.integration;

import com.legend.builtin.NativeFn;
import com.legend.error.NotImplementedException;
import com.legend.testing.LaneFloor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A plan handle on lite's own door (Execution.run, the product's road), shape by shape: what the planner refuses by
 * name, by the plan's sentence (register S427; NativeFn.PLAN_NOT_A_VALUE), and what its plan-execute normalization
 * answers (FramePlanner.chain). Written with build 3 of the one-edition program (2026-12-04, the orchestrator's commit X
 * on the user's ruling "Okay we can delete the second PlanGen"): the refusal is the same on every door and skips exactly
 * the plan an execute runs, so a plan executed is its query executed. (A revert of commit Y, the user's "no": lite's
 * edition types executionPlan again.)
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class PlanHandleOnLitesDoorTest {

    /** One class over one table, its rows the connection's declared test data (the plan's loads). */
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

    private Lean.Result run(String expression) {
        return Lean.established(MODEL.formatted(LaneFloor.backend().type()), "|" + expression, "test::TestRuntime",
                connection);
    }

    /** Refused by name: exactly the planner's refusal of a plan, its type and the plan's sentence (NativeFn
     *  .PLAN_NOT_A_VALUE; the audit of build 3 of the one-edition program, its fix F6, and of its follow-ups, F-3,
     *  2026-12-04). */
    private void refusedByName(String expression) {
        NotImplementedException e = assertThrows(NotImplementedException.class, () -> run(expression));
        assertSame(NotImplementedException.class, e.getClass(), e.toString());
        assertEquals(NativeFn.PLAN_NOT_A_VALUE, e.getMessage());
    }

    /** The values of an executed plan: the plan executed is its query executed (the planner's normalization). */
    @Test
    void theValuesOfAnExecutedPlanAreItsQuerysRows() {
        // the query sorts nothing, so its rows are compared as a set
        assertEquals(java.util.Set.of(List.of("Ann"), List.of("Bob")), java.util.Set.copyOf(
                run("meta::pure::executionPlan::execute(" + PLAN + ", [], []).values").rows()));
    }

    /** A plan executed as the last statement, its result whole, has no answer: the planner's normalization plans an
     *  executed plan's values and its frame, never its whole result, so the plan reaches the resolver unconsumed and is
     *  refused there by the plan's sentence. */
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
