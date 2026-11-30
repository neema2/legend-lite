package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testing.LaneFloor;
import com.legend.testing.Program;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import static com.legend.integration.MetamodelQueryFunctionsTest.MODEL;
import static com.legend.integration.MetamodelQueryFunctionsTest.QUALIFIED;
import static com.legend.integration.MetamodelQueryFunctionsTest.TABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The mapping-metamodel query functions in an assert's message, under every judge (step 9's S4, 2026-11-30: split from
 * {@link MetamodelQueryFunctionsTest}, whose queries the product's door answers): an assert is a test's, so this runs
 * through the test runner, on its list.
 */
@DisplayName("Metamodel query functions: an assert's message")
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class MetamodelQueryFunctionsAssertsTest {

    private Connection connection;

    @BeforeEach
    void setUp() throws SQLException {
        connection = LaneFloor.backend().open();
    }

    @AfterEach
    void tearDown() throws SQLException {
        connection.close();
    }

    @Test
    @DisplayName("an if whose runtime condition reads a metamodel table words an assert's message under every judge,"
            + " read only where it fails")
    void aRuntimeIfOverATableWordsAnAssertsMessage() throws SQLException {
        String model = StorelessRuntime.with(MODEL, LaneFloor.backend().type());
        for (com.legend.testplan.PlanningOptions.JudgeMode judge : com.legend.testplan.PlanningOptions.JudgeMode.values()) {
            com.legend.testdoor.ExecuteOptions options = com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(judge);
            Program.Report holds = Program.run(model, "{|" + TABLE + " assert($t.name == 'T2', | 'Table : ' + "
                    + QUALIFIED + " + ' missing');}", StorelessRuntime.RUNTIME, connection, options);
            assertEquals(List.of(true), holds.verdicts().stream().map(Program.Verdict::pass).toList(),
                    judge + ": " + holds.verdicts());
            com.legend.error.AssertFailed fails = org.junit.jupiter.api.Assertions.assertThrows(
                    com.legend.error.AssertFailed.class, () -> Program.run(model, "{|" + TABLE
                            + " assert($t.name == 'nope', | 'Table : ' + " + QUALIFIED + " + ' missing');}",
                            StorelessRuntime.RUNTIME, connection, options), judge.name());
            assertEquals("Table : s2.T2 missing", fails.getMessage(), judge.name());
        }
    }
}
