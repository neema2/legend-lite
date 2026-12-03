// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.values.PureDateLiteral;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A GRAPH FETCH'S KEY WITH ARGUMENTS IS THE PROPERTY CALL AS PURE WRITES IT (census C06 of the one-edition program, the
 * user's ruling of 2026-12-03): a String quoted with a backslash and a quote escaped; a date at the precision it was
 * written, read into UTC as Pure reads it. legend-engine's spelling is its door's ({@code edge.PresenterGraphKeysTest}).
 */
class GraphCallKeyTest {

    @Test
    void aStringIsQuotedAsPureWritesIt() {
        assertEquals("'Smith'", GraphEmission.stringText("Smith"));
        assertEquals("'O\\'Brien'", GraphEmission.stringText("O'Brien"));
        assertEquals("'a\\\\b'", GraphEmission.stringText("a\\b"));
    }

    @Test
    void aDateKeepsItsWrittenPrecisionInUtc() {
        assertEquals("2019-08-26T00:00:00.000000000",
                PureDateLiteral.parse("2019-08-26T00:00:00.000000000").canonicalText());
        assertEquals("2023-10-15T00:00:00", PureDateLiteral.parse("2023-10-15T00:00:00").canonicalText());
        assertEquals("2023-10-15T10:30", PureDateLiteral.parse("2023-10-15T10:30").canonicalText());
        assertEquals("2023-10-15T00:00:00", PureDateLiteral.parse("2023-10-15T01:00:00+0100").canonicalText());
    }
}
