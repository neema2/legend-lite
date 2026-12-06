// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE JSON A GRAPH FETCH OF ONE OBJECT WRITES (the honest-verdicts build's audit, note 5, 2026-12-05): since the
 * product fix of that day a graph chain ending in {@code first()} declares {@code [0..1]} and one ending in
 * {@code toOne()} {@code [1]} (the chain's own type, {@code GraphAnswerTypeTest}), where main declared the extent's
 * {@code [*]}. The JSON written -- whether an array or a single object, and the objects -- is pinned here as main writes
 * it (measured on main, 837c14a5, 2026-12-06), so the declared multiplicity changes no answer.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class GraphToOneJsonTest {

    private static final String MODEL = """
            ###Pure
            Class test::Firm { id: Integer[1]; legalName: String[1]; }
            ###Relational
            Database store::DB ( Table T_FIRM ( ID INTEGER PRIMARY KEY, LEGAL_NAME VARCHAR(100) ) )
            ###Mapping
            Mapping test::M ( test::Firm: Relational { ~mainTable [store::DB] T_FIRM
                id: [store::DB] T_FIRM.ID, legalName: [store::DB] T_FIRM.LEGAL_NAME } )
            ###Connection
            RelationalDatabaseConnection store::Conn { type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime test::RT { mappings: [ test::M ]; connections: [ store::DB: [ environment: store::Conn ] ]; }
            """;

    private static final String TREE = "#{ test::Firm { legalName } }#";

    private Connection conn;

    @BeforeEach
    void setUp() throws SQLException {
        conn = LaneFloor.backend().open();
        try (Statement s = conn.createStatement()) {
            s.execute("CREATE TABLE T_FIRM (ID INT PRIMARY KEY, LEGAL_NAME VARCHAR(100))");
            s.execute("INSERT INTO T_FIRM VALUES (1, 'Globex'), (2, 'Acme'), (3, 'Initech')");
        }
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }

    private String json(String chain) throws SQLException {
        Lean.Result r = Lean.run(MODEL, chain + "->graphFetch(" + TREE + ")->serialize(" + TREE + ")", "test::RT", conn);
        assertEquals(com.legend.executionplan.ExecutionPlan.TdsResult.Shape.OBJECTS, r.shape());
        return r.json();
    }

    @Test
    void aChainEndingInFirstWritesMainsJson() throws SQLException {
        assertEquals("[{\"legalName\":\"Acme\"}]", json("test::Firm.all()->sortBy({f|$f.legalName})->first()"));
    }

    @Test
    void aChainEndingInToOneWritesMainsJson() throws SQLException {
        assertEquals("[{\"legalName\":\"Globex\"}]", json("test::Firm.all()->filter(f|$f.legalName == 'Globex')->toOne()"));
    }

    @Test
    void theExtentWritesMainsJson() throws SQLException {
        assertEquals("[{\"legalName\":\"Acme\"},{\"legalName\":\"Globex\"},{\"legalName\":\"Initech\"}]", json("test::Firm.all()->sortBy({f|$f.legalName})"));
    }
}
