// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

/**
 * THE DATETIME-PRECISION SPIKE'S PROBE (2026-12-05, docs/records/spike-datetime-precision-2026-12-05/SPIKE.md item
 * 4c): a computed date-time with a fraction in a mixed column (a StrictDate beside it). Prints the product's JSON for
 * each query, or the refusal; asserts nothing -- it is run on main and on the spike branch and the outputs compared.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionProbeTest {

    private static final String[] QUERIES = {
        "|[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]",
        "|[%2015-01-01, %2015-04-15T13:11:11.338->adjust(1, DurationUnit.MILLISECONDS)]",
        "|[%2015-01-01, date(2015, 4, 15, 13, 11, 11.338)]",
        "|[%2015-01-01, %2015-04-15T13:11:11.338]",
        "|parseDate('2015-04-15T13:11:11.330')",
        "|[%2015-01-01, %2015-04-15T13:11:11->adjust(1, DurationUnit.SECONDS)]",
        "|[%2015-01-01, now()]",
        "|[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->greatest()",
        "|[%2015-01-01, %2015-04-15T13:11:11.338->adjust(1, DurationUnit.MILLISECONDS)]->greatest()",
        "|[%2015-01-01, %2015-04-15T13:11:11.338]->greatest()",
        "|[%2015-01-01, now()]->greatest()",
        "|[%2099-01-01, now()]->greatest()",
        "|[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->max()",
        "|%2015-04-15T13:11:11.338->adjust(2, DurationUnit.MILLISECONDS)",
    };

    @Test
    void probe() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        for (String q : QUERIES) {
            String answer;
            try (Connection c = backend.open()) {
                answer = Lean.run(model, q, StorelessRuntime.RUNTIME, c).text();
            } catch (RuntimeException e) {
                answer = "REFUSED " + e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            System.err.println("PROBE-MIXED " + backend.name() + " " + q + " => " + answer);
        }
    }
}
