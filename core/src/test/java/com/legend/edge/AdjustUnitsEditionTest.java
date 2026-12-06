// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code adjust} BY A UNIT FINER THAN THE DATE HOLDS, EACH EDITION AS ITS OWN ENGINE (the user's ruling of 2026-12-05,
 * RULINGS.md item 13; {@code compiler.spec.edition.AdjustUnits}): legend-pure's edition refuses a written one where the
 * code is typed, in legend-pure's words (a bare refusal for a date with no subsecond, "Cannot add ... to a date that
 * does not have ..." for one with too few digits); lite's and legend-engine's admit it, and the database computes it
 * (run: {@code integration.DatePrecisionDoorTest}).
 */
class AdjustUnitsEditionTest {

    private static String model(String body) {
        return "function x::f(): Any[*]\n{\n    " + body + "\n}\n";
    }

    private static List<String> failures(String body, Edition e) {
        return Compiler.compileFailures(model(body), e).stream().map(Throwable::getMessage).toList();
    }

    private static void refusedByPure(String body, String words) {
        List<String> pure = failures(body, Edition.PURE);
        assertEquals(1, pure.size(), body + ": " + pure);
        assertTrue(pure.get(0).contains(words), body + ": " + pure);
        for (Edition e : List.of(Edition.LITE, Edition.ENGINE)) {
            assertEquals(List.of(), failures(body, e), body + " in " + e);
        }
    }

    @Test
    @DisplayName("a date with no subsecond: legend-pure's bare refusal, in legend-pure's edition alone")
    void aDateWithNoSubsecond() {
        refusedByPure("%2015-04-15T13:11:11->adjust(1, DurationUnit.MILLISECONDS)",
                "adjust(2015-04-15T13:11:11, 1, MILLISECONDS): legend-pure refuses a unit finer than the date holds");
        refusedByPure("%2015-04-15T13:11:11->adjust(1, DurationUnit.NANOSECONDS)", "legend-pure refuses a unit finer");
        refusedByPure("%2015-04-15T13:11->adjust(1, DurationUnit.SECONDS)", "legend-pure refuses a unit finer");
        refusedByPure("%2015-04-15->adjust(1, DurationUnit.HOURS)", "legend-pure refuses a unit finer");
    }

    @Test
    @DisplayName("a computed date whose digits the type-checker states: refused as a written one is, its date unspelled")
    void aComputedDateWhoseDigitsAreStated() {
        refusedByPure("date(2015, 4, 15, 13, 11, 11)->adjust(1, DurationUnit.MILLISECONDS)",
                "adjust($date, 1, MILLISECONDS): legend-pure refuses a unit finer than the date holds");
        refusedByPure("parseDate('2015-04-15T13:11:11.33')->adjust(1, DurationUnit.MILLISECONDS)",
                "Cannot add milliseconds to a date that does not have milliseconds");
    }

    @Test
    @DisplayName("a date with too few subsecond digits: legend-pure's sentence, in legend-pure's edition alone")
    void aDateWithTooFewDigits() {
        refusedByPure("%2015-04-15T13:11:11.33->adjust(1, DurationUnit.MILLISECONDS)",
                "Cannot add milliseconds to a date that does not have milliseconds: 2015-04-15T13:11:11.33");
        refusedByPure("%2015-04-15T13:11:11.338->adjust(2, DurationUnit.MICROSECONDS)",
                "Cannot add microseconds to a date that does not have microseconds: 2015-04-15T13:11:11.338");
        refusedByPure("%2015-04-15T13:11:11.338000->adjust(1, DurationUnit.NANOSECONDS)",
                "Cannot add nanoseconds to a date that does not have nanoseconds: 2015-04-15T13:11:11.338000");
    }

    @Test
    @DisplayName("every edition admits a unit the date holds, a zero amount, an amount not written (legend-pure's checks"
            + " it when it runs: DatePrecisionDoorTest), and a date whose digits nothing states")
    void everyEditionAdmitsTheRest() {
        for (String body : List.of(
                "%2015-04-15T13:11:11.338->adjust(1, DurationUnit.MILLISECONDS)",
                "%2015-04-15T13:11:11->adjust(1, DurationUnit.SECONDS)",
                "%2015-04-15->adjust(1, DurationUnit.DAYS)",
                "%2015-04-15T13:11:11->adjust(0, DurationUnit.MILLISECONDS)",
                "%2015-04-15T13:11:11->adjust(1 + 1, DurationUnit.MILLISECONDS)",
                "date(2015, 4, 15, 13, 11, 11.338D)->adjust(1, DurationUnit.MILLISECONDS)",
                "now()->adjust(1, DurationUnit.NANOSECONDS)")) {
            for (Edition e : List.of(Edition.LITE, Edition.PURE, Edition.ENGINE)) {
                assertEquals(List.of(), failures(body, e), body + " in " + e);
            }
        }
    }
}
