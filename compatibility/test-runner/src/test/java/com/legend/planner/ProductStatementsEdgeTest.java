// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import java.sql.Connection;
import org.junit.jupiter.api.Test;

/** ProductStatementsTest's case of a {@code toSQLString}: the text a test body answers at the edge's door, which the core
 *  refuses (step 9, 2026-11-30: out of the core's tests, which run no test body). */
class ProductStatementsEdgeTest {

    private static final String LEGACY = """
            ###Relational
            Database test::DB ( Table T (id INTEGER PRIMARY KEY, name VARCHAR(200)) )
            ###Mapping
            Mapping test::M ( )
            """;

    @Test
    void aToSqlStringIsTheHarnesssTextAndTheCoreRefusesIt() throws Exception {
        // D14, re-homed by the one-edition map's spike 1 (2026-12-03, C07b): toSQLString's text is the tests' harness's,
        // written into the body by the test planner before the core plans it; the core answers it under no style (the
        // product's query door and the edge's style alike refuse it by name, NoPlanTexts), and the test road answers
        // lite's own text since A2 (2026-11-19, CP-4)
        String query = "|meta::relational::functions::sqlstring::toSQLString(|#>{test::DB.T}#->select(~[id, name]),"
                + " test::M, meta::relational::runtime::DatabaseType.H2, [])";
        String model = StorelessRuntime.with(LEGACY, Databases.PLATFORM);
        com.legend.TypedQuery typed = Compiler.query(Compiler.compileModel(model), query);
        String refusal = NoPlanTexts.refusal().getMessage();
        assertEquals(refusal, assertThrows(com.legend.error.NotImplementedException.class,
                () -> typed.executionPlan(StorelessRuntime.RUNTIME)).getMessage());
        assertEquals(refusal, assertThrows(com.legend.error.NotImplementedException.class,
                () -> typed.inEdition(com.legend.testing.Lean.editionOf(com.legend.edge.PureText.UPSTREAM))
                        .executionPlan(StorelessRuntime.RUNTIME, java.util.Set.of(), com.legend.edge.PureText.UPSTREAM))
                .getMessage());
        try (Connection conn = TestBackends.platform().open()) {
            String text = String.valueOf(com.legend.testing.EdgeProgram.last(model, query, StorelessRuntime.RUNTIME,
                    conn, com.legend.testing.EdgeProgram.upstream()).one());
            assertTrue(text.startsWith("SELECT "), text);
        }
    }
}
