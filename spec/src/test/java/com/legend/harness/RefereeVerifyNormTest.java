// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The referee's cell normalizer on timestamp SPELLINGS (Phase 0.5; audit
 * referee.md §3): the two forms it exists to equate — a bare second and a
 * {@code .0} fraction — must normalize to the SAME string, and a
 * fraction-less spelling must never lose its seconds (the old
 * {@code \\.?0+$} turned {@code 00:00:10} into {@code 00:00:1}).
 */
class RefereeVerifyNormTest {

    @Test
    void bareSecondsAndZeroFractionAgree() {
        assertEquals("2015-08-26 00:00:00", RefereeVerify.norm("2015-08-26 00:00:00.0"));
        assertEquals("2015-08-26 00:00:00", RefereeVerify.norm("2015-08-26 00:00:00"));
        assertEquals("2015-08-26 00:00:10", RefereeVerify.norm("2015-08-26 00:00:10"));
        assertEquals("2015-08-26 00:00:10", RefereeVerify.norm("2015-08-26 00:00:10.000"));
    }

    @Test
    void significantFractionKept() {
        assertEquals("2015-08-26 00:00:10.5", RefereeVerify.norm("2015-08-26 00:00:10.500"));
        assertEquals("2015-08-26 00:00:10.123", RefereeVerify.norm("2015-08-26 00:00:10.123"));
    }

    /** Our cell is spelled as the compare spells a golden cell only where it holds the kind our plan declares (the
     *  honest-verdicts build's part 1, T1): one golden spelling, three of our cells, only the right one equal. */
    @Test
    void ourCellHoldsOurDeclaredKind() {
        String golden = RefereeVerify.norm(new java.math.BigDecimal("25"));   // H2's DECIMAL/DECFLOAT 25
        assertEquals(golden, RefereeVerify.ours(25.0d, "Float", java.sql.Types.DECIMAL, new String[1], 0));
        assertNotEquals(golden, RefereeVerify.ours(25L, "Float", java.sql.Types.DECIMAL, new String[1], 0),
                "an Integer where our plan declares a Float");
        assertNotEquals(golden, RefereeVerify.ours(new java.math.BigDecimal("25"), "Integer", java.sql.Types.INTEGER,
                new String[1], 0), "a Decimal where our plan declares an Integer");
        assertEquals(golden, RefereeVerify.ours(new java.math.BigDecimal("25"), "Decimal(10,2)", java.sql.Types.DECIMAL,
                new String[1], 0));
    }

    /** An open type takes the kind its column holds, one kind a column. */
    @Test
    void anOpenTypeHoldsOneKindAColumn() {
        String[] held = new String[1];
        assertEquals("1.5", RefereeVerify.ours(1.5d, "Number", java.sql.Types.DOUBLE, held, 0));
        assertNotEquals("2", RefereeVerify.ours(2L, "Number", java.sql.Types.DOUBLE, held, 0),
                "an Integer beside a Float in one Number column");
    }

    /** legend-engine's meaning, its door's alone: a String column's cell is what the database delivers -- an integer
     *  where the golden's own column delivers one, and nowhere else. */
    @Test
    void aStringColumnHoldsWhatTheDatabaseDelivers() {
        assertEquals("11", RefereeVerify.ours(11L, "String", java.sql.Types.INTEGER, new String[1], 0));
        assertNotEquals("11", RefereeVerify.ours(11L, "String", java.sql.Types.VARCHAR, new String[1], 0));
        assertEquals("11", RefereeVerify.ours("11", "String", java.sql.Types.VARCHAR, new String[1], 0));
    }

    @Test
    void aTypeTheSpellingDoesNotKnowFailsByName() {
        assertThrows(IllegalStateException.class,
                () -> RefereeVerify.ours("x", "Variant", java.sql.Types.VARCHAR, new String[1], 0));
    }

    /** A row list longer than its readable head carries its count and a digest of every row, in any order (the audit's
     *  S4, 2026-12-05): a sixth row that differs changes the message. */
    @Test
    void aTruncatedListIsDigestedWhole() {
        java.util.List<RefereeVerify.Cells> six = new java.util.ArrayList<>();
        for (int i = 0; i < 6; i++) {
            six.add(new RefereeVerify.Cells(java.util.List.of("r" + i)));
        }
        java.util.List<RefereeVerify.Cells> otherSixth = new java.util.ArrayList<>(six.subList(0, 5));
        otherSixth.add(new RefereeVerify.Cells(java.util.List.of("other")));
        assertNotEquals(RefereeVerify.head(six), RefereeVerify.head(otherSixth));
        java.util.List<RefereeVerify.Cells> reordered = new java.util.ArrayList<>(six);
        java.util.Collections.swap(reordered, 5, 4);
        assertEquals(RefereeVerify.head(six).substring(RefereeVerify.head(six).indexOf(" (and ")),
                RefereeVerify.head(reordered).substring(RefereeVerify.head(reordered).indexOf(" (and ")));
        assertEquals(RefereeVerify.head(six.subList(0, 5)), six.subList(0, 5).toString());
    }
}
