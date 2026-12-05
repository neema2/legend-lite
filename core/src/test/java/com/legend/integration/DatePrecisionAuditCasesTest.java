// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE DATETIME-PRECISION AUDIT'S CASES, ON THE PRODUCT ROAD (the spike's audit, 2026-12-05, M1 to M3): answers main
 * gives and any design that carries a date-time's written precision must keep. A value of one precision joined with a
 * value of another keeps every digit it holds (M1); two relations whose date-time columns were written at different
 * precisions unite (M2); a relation's text writes S312's DateTime (M3); two lists of different precisions unite with
 * every digit (the round-2 brief).
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionAuditCasesTest {

    private static String run(String query) throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        try (Connection c = backend.open()) {
            return Lean.run(model, query, StorelessRuntime.RUNTIME, c).text();
        }
    }

    @Test
    void m1_aValueJoinedWithAnotherPrecisionKeepsItsDigits() throws Exception {
        assertEquals("[{\"value\":\"2015-04-15T13:11:12.338000000Z\"}]",
                run("|[%2015-04-15T13:11:11]->add(%2015-04-15T13:11:12.338)->last()"));
        assertEquals("[{\"value\":\"2015-04-15T13:11:12.338000000Z\"}]",
                run("|[%2015-04-15T13:11:11]->concatenate([%2015-04-15T13:11:12.338])->max()"));
        assertEquals("[{\"value\":\"2015-04-15T13:11:12.000000000Z\"}]",
                run("|[%2015-04-15T13:11:11.338]->add(%2015-04-15T13:11:12)->last()"));
    }

    @Test
    void m2_relationsWhoseDateTimesStateDifferentPrecisionsUnite() throws Exception {
        String answer = run("|#TDS\n  id:Integer\n  1\n#->extend(~d: x|%2015-04-15T13:11:11.338)->concatenate("
                + "#TDS\n  id:Integer\n  2\n#->extend(~d: x|%2015-04-15T13:11:12))->from(" + StorelessRuntime.RUNTIME
                + ")");
        assertTrue(answer.contains("2015-04-15T13:11:11.338000000Z") && answer.contains("2015-04-15T13:11:12.000000000Z"),
                answer);
    }

    @Test
    void m3_aRelationsTextWritesTheProductsDateTime() throws Exception {
        String answer = run("|#TDS\n  id:Integer\n  1\n#->extend(~d: x|%2015-04-15T13:11:11.338)->toString()");
        assertTrue(answer.contains("2015-04-15T13:11:11.338000000Z"), answer);
    }

    @Test
    void twoListsOfDifferentPrecisionsUniteWithEveryDigit() throws Exception {
        assertEquals("[{\"value\":\"2015-04-15T13:11:11.000000000Z\"},{\"value\":\"2015-04-15T13:11:12.338000000Z\"}]",
                run("|[%2015-04-15T13:11:11]->concatenate([%2015-04-15T13:11:12.338])"));
    }
}
