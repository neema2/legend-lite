// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A GRAPH FETCH'S KEY ARGUMENTS, THE PRODUCT'S TEXT OF THEIR TYPE (register S312; phase D's D1.2, 2026-11-15, moved
 * here from {@code integration.GraphKeyTextTest} by census C06 of the one-edition program, 2026-12-03, when the plan's
 * style stopped spelling them): a DateTime ISO 8601 in UTC with nine fraction digits and {@code Z}, a date as written.
 * legend-engine's spelling is its door's ({@code edge.GraphKeysTest}).
 */
class GraphKeyTextTest {

    @Test
    void theProductSpellsEachDateAsItsTypesText() {
        assertEquals("2023-10-15T00:00:00.000000000Z", GraphEmission.dateText("2023-10-15T00:00:00"));
        assertEquals("2023-10-15T10:30:00.000000000Z", GraphEmission.dateText("2023-10-15T10:30"));
        assertEquals("2023-10-15T10:00:00.000000000Z", GraphEmission.dateText("2023-10-15T10"));
        assertEquals("2023-10-15T10:30:01.500000000Z", GraphEmission.dateText("2023-10-15T10:30:01.5"));
        assertEquals("2023-10-15T10:30:01.123456789Z", GraphEmission.dateText("2023-10-15T10:30:01.123456789"));
        assertEquals("2023-10-15", GraphEmission.dateText("2023-10-15"));
    }

    @Test
    void aDigitPastTheNinthIsRefused() {
        assertThrows(com.legend.error.NotImplementedException.class,
                () -> GraphEmission.dateText("2023-10-15T10:30:01.1234567891"));
    }
}
