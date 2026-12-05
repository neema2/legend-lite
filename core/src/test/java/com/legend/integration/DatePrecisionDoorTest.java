// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A FRACTIONAL date() WHERE NO ROOT STATES ITS DIGITS (the datetime-precision spike's second audit, S-a, 2026-12-05): a
 * {@code date(...)} whose second is a written Float, inside a lambda ({@code map}), is answered with its written digits
 * on the product road and at legend-pure's door, never refused and never cut. The root's digits are unknown there (a
 * computed list), so the reader presents the value as read.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionDoorTest {

    private static final String QUERY = "|[1, 2]->map(x|date(2015, 4, 15, 13, 11, 11.338))";

    @Test
    void aFractionalDateUnderMapKeepsItsDigits_productAndLegendPuresDoor() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        try (Connection c = backend.open()) {
            String product = Lean.run(model, QUERY, StorelessRuntime.RUNTIME, c).text();
            assertTrue(product.contains("13:11:11.338"), backend.name() + " product: " + product);
        }
        String pure = Lean.runAt(model, QUERY, StorelessRuntime.RUNTIME, backend,
                com.legend.testing.EdgeDoors.PURE).text();
        assertTrue(pure.contains("13:11:11.338"), backend.name() + " legend-pure's door: " + pure);
    }
}
