// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import java.sql.Connection;
import org.junit.jupiter.api.Test;

/** ProductStatementsTest's case for {@code toSQLString}: refused by name at the query door and in a test body at the
 *  edge's door (step 9, 2026-11-30: out of the core's tests, which run no test body; the test body answered it until
 *  build 3 of the one-edition program, 2026-12-04). */
class ProductStatementsEdgeTest {

    private static final String LEGACY = """
            ###Relational
            Database test::DB ( Table T (id INTEGER PRIMARY KEY, name VARCHAR(200)) )
            ###Mapping
            Mapping test::M ( )
            """;

    @Test
    void aToSqlStringIsRefusedAtTheQueryDoorAndOnTheTestRoad() throws Exception {
        // D14, as build 3 of the one-edition program left it (2026-12-04, the user's "Okay we can delete the second
        // PlanGen"; register S427): toSQLString's text is no door's -- the query door refuses it by name in every
        // style, and so does a test body at the edge's door. From the one-edition program's C07 (2026-12-03) until
        // build 3 the tests' harness answered its own tests' calls after inlining (the step its door installed); until
        // C07 the edge's plan style answered it at the query door as a plan constant (phase D's O3, S309)
        String query = "|meta::relational::functions::sqlstring::toSQLString(|#>{test::DB.T}#->select(~[id, name]),"
                + " test::M, meta::relational::runtime::DatabaseType.H2, [])";
        String model = StorelessRuntime.with(LEGACY, Databases.PLATFORM);
        com.legend.TypedQuery typed = Compiler.query(Compiler.compileModel(model), query);
        for (com.legend.database.PlanStyle style : java.util.List.of(com.legend.database.PlanStyle.PRODUCT,
                com.legend.edge.PureText.UPSTREAM)) {
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class,
                    () -> typed.inEdition(com.legend.testing.Lean.editionOf(style))
                            .executionPlan(StorelessRuntime.RUNTIME, java.util.Set.of(), style));
            assertTrue(refused.getMessage().contains("are not a user's to call"), refused.getMessage());
        }
        try (Connection conn = TestBackends.platform().open()) {
            com.legend.error.NotImplementedException refused = assertThrows(
                    com.legend.error.NotImplementedException.class,
                    () -> com.legend.testing.EdgeProgram.last(model, query, StorelessRuntime.RUNTIME, conn,
                            com.legend.testing.EdgeProgram.upstream()));
            assertTrue(refused.getMessage().contains("are not a user's to call"), refused.getMessage());
        }
    }
}
