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

/** ProductStatementsTest's case for {@code toSQLString}: refused at the query door, answered by a test body at the
 *  edge's door (step 9, 2026-11-30: out of the core's tests, which run no test body). */
class ProductStatementsEdgeTest {

    private static final String LEGACY = """
            ###Relational
            Database test::DB ( Table T (id INTEGER PRIMARY KEY, name VARCHAR(200)) )
            ###Mapping
            Mapping test::M ( )
            """;

    @Test
    void aToSqlStringIsRefusedAtTheQueryDoorAndAnsweredOnTheTestRoad() throws Exception {
        // D14, as the one-edition program's C07 left it (2026-12-03, the user's "Yes to the first two"; register S427):
        // toSQLString's text is no door's -- the query door refuses it by name in every style -- and the tests'
        // harness answers its own tests' calls after inlining (planner.AfterInlining, the step its door installs).
        // Until then the edge's plan style answered it at the query door as a plan constant (phase D's O3, S309)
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
            String text = String.valueOf(com.legend.testing.EdgeProgram.last(model, query, StorelessRuntime.RUNTIME,
                    conn, com.legend.testing.EdgeProgram.upstream()).one());
            // lite's own text since A2 (2026-11-19, CP-4)
            assertTrue(text.startsWith("SELECT "), text);
        }
    }
}
