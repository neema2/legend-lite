// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * A {@code toOne()}'S CHECK IS NEVER RAISED BY POSTGRES'S PLANNER (2026-12-05; the round-4 audit's B2). The check is
 * {@code COALESCE(value, <raise>)}, and Postgres's raise is a STABLE cast of text to a timestamp. The planner simplifies
 * a COALESCE's later arguments where its value is a pseudoconstant (an outer column read in a correlated subquery, a
 * join clause) and evaluates STABLE functions there, so a constant raise was raised while planning, with no NULL in
 * the data. Measured on the embedded Postgres 16 that day: a correlated count, a join, EXISTS and IN each raised; with
 * the raise's text joined to the value's own, never NULL, cut to nothing ({@code Postgres.coalesceArm}), each answered.
 * Here a correlated count reads each order's quantity, every one of them filled: the query answers.
 */
class CheckPlanningPostgresTest {

    private static final String MODEL = """
            ###Pure
            Class p::O { id: Integer[1]; qty: Integer[0..1]; lines: p::L[*]; }
            Class p::L { n: Integer[1]; }
            ###Relational
            Database p::DB (
              Table OT (ID INTEGER PRIMARY KEY, QTY INTEGER)
              Table LT (ID INTEGER PRIMARY KEY, OID INTEGER, N INTEGER)
              Join OL (OT.ID = LT.OID)
            )
            ###Mapping
            Mapping p::M (
              p::O: Relational { ~mainTable [p::DB] OT id: OT.ID, qty: OT.QTY, lines: [p::DB]@OL }
              p::L: Relational { ~mainTable [p::DB] LT n: LT.N }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nOT\\nID,QTY\\n1,3\\n2,4\\n---\\ndefault\\nLT\\nID,OID,N\\n1,1,3\\n2,2,9\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    /** A correlated scalar subquery reading the outer row's quantity: {@code (SELECT COUNT(*) FROM LT AS t1 WHERE t1.N =
     *  coalesce(t0.QTY, <raise>))}. Measured before the fix (2026-12-05): "Cannot cast a collection of size 0 to
     *  multiplicity [1]", with every quantity filled. */
    private static final String QUERY =
            "|#>{p::DB.OT}#->extend(~c: r|#>{p::DB.LT}#->filter(l|$l.N == $r.QTY->toOne())->size())->select(~[ID, c])";

    @Test
    void aCheckOfAnOuterValueIsRaisedForAnEmptyValueAlone() throws Exception {
        TestBackend postgres = TestBackends.of(DatabaseType.Postgres);
        String model = MODEL.formatted(postgres.type());
        try (Connection connection = postgres.open()) {
            assertEquals(List.of(List.of(1L, 1L), List.of(2L, 0L)), Lean.established(model, QUERY, "p::RT", connection).rows());
        }
        // an order with no quantity: Pure's error, raised for that row
        try (Connection connection = postgres.open()) {
            RuntimeException e = assertThrows(RuntimeException.class, () -> Lean.established(
                    model.replace("2,4\\n", "2,\\n"), QUERY, "p::RT", connection));
            assertTrue(String.valueOf(e.getMessage()).contains("Cannot cast a collection of size 0 to multiplicity [1]"),
                    e.getMessage());
        }
    }
}
