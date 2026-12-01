package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import com.legend.testing.Program;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import static com.legend.integration.MetamodelMappingStoreTest.BY_ID;
import static com.legend.integration.MetamodelMappingStoreTest.MAIN_TABLE;
import static com.legend.integration.MetamodelMappingStoreTest.MODEL;
import static com.legend.integration.MetamodelMappingStoreTest.ROOT_SET;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The mapping metamodel's tests whose body ASSERTS (step 9's S4, 2026-11-30: split from
 * {@link MetamodelMappingStoreTest}, whose queries the product's door answers): an assert is a test's, so these run
 * through the test runner, on its list.
 */
@DisplayName("Metamodel store: the mapping metamodel's asserts")
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class MetamodelMappingStoreAssertsTest {

    private Connection connection;

    @BeforeEach
    void setUp() throws SQLException {
        connection = LaneFloor.backend().open();
    }

    @AfterEach
    void tearDown() throws SQLException {
        connection.close();
    }

    private Lean.Result run(String query) throws SQLException {
        return Program.last(StorelessRuntime.with(MODEL, LaneFloor.backend().type()), query, StorelessRuntime.RUNTIME, connection);
    }

    private List<Object> values(String query) throws SQLException {
        return run(query).values();
    }

    @Test
    @DisplayName("THE WITNESS testMainTableForB1: two mappings' main tables compared as rows in the database")
    void witnessMainTableForB1() throws SQLException {
        String witness = "{| let mainTable = ext::B1Mapping->" + BY_ID
                + "('b1')->cast(@" + ROOT_SET + ")->map(x|$x->" + MAIN_TABLE + "());"
                + " let superMappingMainTable = ext::AMapping->" + BY_ID
                + "('a')->cast(@" + ROOT_SET + ")->map(x|$x->" + MAIN_TABLE + "());"
                + " assertEquals($superMappingMainTable, $mainTable); }";
        var r = run(witness);
        assertEquals(Boolean.TRUE, r.one());
        // the main-table instances themselves, as rows
        assertEquals(List.of("ABC"), values("ext::C1Mapping->" + BY_ID
                + "('c1')->cast(@" + ROOT_SET + ")->map(x|$x->" + MAIN_TABLE + "()).name"));
    }

    @Test
    @DisplayName("a FAILING assert over instance rows renders the spec's <id instanceOf Type> form")
    void instanceFailureMessageRenders() {
        var ex = assertThrows(com.legend.error.AssertFailed.class, () -> run(
                "{| assertEquals(ext::AMapping->" + BY_ID + "('a'), ext::B1Mapping->"
                        + BY_ID + "('b1')); }"));
        // lite's own sentence: an instance as its class and its properties (the orchestrator's ruling, 2026-11-17)
        assertTrue(ex.getMessage().startsWith("expected: meta::pure::mapping::SetImplementation {\"id\":\"a\""),
                ex.getMessage());
    }
}
