// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A COMPUTED DATE-TIME IN A MIXED SELECTION NEVER LOSES ITS FRACTION (the datetime-precision spike's 4c and its audit,
 * 2026-12-05): a selection among a day and a date-time the program computes is a tagged column, and its slot's kind
 * said the second for any date-time no literal wrote, so the reader cut the computed value's fraction --
 * {@code [%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->greatest()} answered {@code …T13:11:11.000000000Z}, on
 * every door. A cut is refused by name now ({@code PureDateLiteral.presentedAt}); the answer is the fraction or that
 * refusal, never a lost digit.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class MixedSelectionDateTimeTest {

    @Test
    void aComputedDateTimeInAMixedSelectionKeepsItsFractionOrIsRefused() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        for (String q : new String[] {
            "|[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->greatest()",
            "|[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->max()"}) {
            String answer;
            try (Connection c = backend.open()) {
                answer = Lean.run(model, q, StorelessRuntime.RUNTIME, c).text();
            } catch (RuntimeException refused) {
                assertTrue(String.valueOf(refused.getMessage()).contains("refused, never cut")
                        || causeSays(refused, "refused, never cut"), backend.name() + " " + q + ": " + refused);
                continue;
            }
            assertTrue(answer.contains("2015-04-15T13:11:11.338"), backend.name() + " " + q + " => " + answer);
            assertFalse(answer.contains("13:11:11.000"), backend.name() + " " + q + " => " + answer);
        }
    }

    private static boolean causeSays(Throwable t, String words) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (String.valueOf(c.getMessage()).contains(words)) {
                return true;
            }
        }
        return false;
    }
}
