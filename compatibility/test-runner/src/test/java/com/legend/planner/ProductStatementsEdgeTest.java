// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import java.sql.Connection;
import org.junit.jupiter.api.Test;

/** ProductStatementsTest's case that compares a staged {@code toSQLString}'s plan constant with the text a test body
 *  answers at the edge's door (step 9, 2026-11-30: out of the core's tests, which run no test body). */
class ProductStatementsEdgeTest {

    private static final String LEGACY = """
            ###Relational
            Database test::DB ( Table T (id INTEGER PRIMARY KEY, name VARCHAR(200)) )
            ###Mapping
            Mapping test::M ( )
            """;

    @Test
    void aStagedToSqlStringIsThePlansConstantAndTheTestRoadsText() throws Exception {
        // D14: toSQLString's engine text is a plan-time value (staged), so a plan answers it as its own constant; the
        // text is the test road's for the same statement. Legend-engine's text is the edge's (phase D's O3, S309,
        // 2026-11-13): the edge's plan style answers it, the product's refuses it by name
        String query = "|meta::relational::functions::sqlstring::toSQLString(|#>{test::DB.T}#->select(~[id, name]),"
                + " test::M, meta::relational::runtime::DatabaseType.H2, [])";
        String model = StorelessRuntime.with(LEGACY, Databases.PLATFORM);
        com.legend.TypedQuery typed = Compiler.query(Compiler.compileModel(model), query);
        com.legend.error.NotImplementedException refused = assertThrows(
                com.legend.error.NotImplementedException.class, () -> typed.executionPlan(StorelessRuntime.RUNTIME));
        assertTrue(refused.getMessage().contains("compatibility edge"), refused.getMessage());
        ExecutionPlan plan = typed.inEdition(com.legend.testing.Lean.editionOf(com.legend.edge.PureText.UPSTREAM))
                .executionPlan(StorelessRuntime.RUNTIME, java.util.Set.of(), com.legend.edge.PureText.UPSTREAM);
        ExecutionPlan.Constant c = assertInstanceOf(ExecutionPlan.Constant.class, plan.root());
        try (Connection conn = TestBackends.platform().open()) {
            assertEquals(String.valueOf(com.legend.testing.EdgeProgram.last(model, query, StorelessRuntime.RUNTIME, conn, com.legend.testing.EdgeProgram.upstream()).one()), c.cells().get(0).get(0));
        }
        // lite's own text since A2 (2026-11-19, CP-4)
        assertTrue(c.cells().get(0).get(0).startsWith("SELECT "), c.cells().toString());
    }
}
