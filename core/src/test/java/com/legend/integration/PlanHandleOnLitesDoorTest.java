package com.legend.integration;

import com.legend.builtin.NativeFn;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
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
 * A plan handle on lite's own door (Execution.run, the product's road), shape by shape, every one refused by name
 * (register S427). Written with build 3 of the one-edition program (2026-12-04, the orchestrator's commit X on the
 * user's ruling "Okay we can delete the second PlanGen"): the planner's refusal is the same on every door and skips
 * exactly the plan an execute runs (FramePlanner.chain), so on X alone a plan executed was its query executed. Since
 * commit Y (the same day, RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)) lite's edition refuses {@code executionPlan} where it is typed
 * ({@code compiler.spec.edition.PlanHandles}), so on lite's door that shape is refused too, at TYPE.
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

    /** Refused by name: exactly the type-checker's refusal in lite's edition (commit Y), its type, its phase and its one
     *  sentence (register S427; the audit of build 3 of the one-edition program, its fix F6, 2026-12-04: a match on part
     *  of the sentence, of any throwable, had pinned none of them). Without Y the planner refuses the three shapes but
     *  the values, by the same sentence, as a NotImplementedException. */
    private void refusedByName(String expression) {
        ModelException e = assertThrows(ModelException.class, () -> run(expression));
        assertSame(ModelException.class, e.getClass(), e.toString());
        assertEquals(LegendCompileException.Phase.TYPE, e.phase(), e.toString());
        assertEquals(NativeFn.NOT_A_USERS_TO_CALL, e.getMessage());
    }

    /** The values of an executed plan: refused by name where lite's edition types executionPlan (commit Y, RULED by the
     *  user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays); with commit X alone the plan executed was its query executed, its rows answered). */
    @Test
    void theValuesOfAnExecutedPlanAreRefusedByName() {
        refusedByName("meta::pure::executionPlan::execute(" + PLAN + ", [], []).values");
    }

    /** A plan executed as the last statement, its result whole, has no answer: the planner's normalization plans an
     *  executed plan's values and its frame, never its whole result, so the plan reaches the resolver unconsumed and is
     *  refused there by the same sentence. */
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
