// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.StorelessRuntime;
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
 * Here a correlated count reads each row's quantity, every one of them filled: the query answers.
 */
class CheckPlanningPostgresTest {

    /** A correlated scalar subquery reading the outer row's quantity, as a value that may hold none
     *  ({@code ->first()}) taken to one: {@code (SELECT COUNT(*) FROM (VALUES ...) WHERE n = coalesce(qty, <raise>))}.
     *  Measured before the fix (2026-12-05): "Cannot cast a collection of size 0 to multiplicity [1]", with every
     *  quantity filled. */
    private static String query(String secondQty) {
        return "|#TDS\n id, qty\n 1, 3\n 2, " + secondQty + "\n#->extend(~c: r|#TDS\n n\n 3\n 9\n#"
                + "->filter(l|$l.n == $r.qty->first()->toOne())->size())->select(~[id, c])";
    }

    @Test
    void aCheckOfAnOuterValueIsRaisedForAnEmptyValueAlone() throws Exception {
        TestBackend postgres = TestBackends.of(DatabaseType.Postgres);
        String model = postgres.withStorelessRuntime("");
        try (Connection connection = postgres.open()) {
            assertEquals(List.of(List.of(1L, 1L), List.of(2L, 0L)),
                    Lean.run(model, query("4"), StorelessRuntime.RUNTIME, connection).rows());
        }
        // an empty quantity: Pure's error, raised for that row
        try (Connection connection = postgres.open()) {
            RuntimeException e = assertThrows(RuntimeException.class,
                    () -> Lean.run(model, query(""), StorelessRuntime.RUNTIME, connection));
            assertTrue(String.valueOf(e.getMessage()).contains("Cannot cast a collection of size 0 to multiplicity [1]"),
                    e.getMessage());
        }
    }
}
