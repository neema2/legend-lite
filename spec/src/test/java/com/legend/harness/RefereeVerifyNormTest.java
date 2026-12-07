// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    /** L4 (the user's ruling of 2026-12-06): the golden's number is read in the type our plan declares for its
     *  column. H2 2.1's DECIMAL average under a Float column is the double our Float holds; a fractional golden under an
     *  Integer column is a mismatch; a Number column is read in the kind it holds; a String column keeps the value
     *  (S484). */
    @Test
    void theGoldensNumberIsReadInOurDeclaredType() {
        String[] held = new String[1];
        double ours = 7.0d / 3.0d;
        assertEquals(RefereeVerify.ours(ours, "Float", java.sql.Types.DECIMAL, held, 0),
                RefereeVerify.golden(new java.math.BigDecimal("2.3333333333333333333"), "Float", null,
                        java.sql.Types.DECIMAL));
        assertNotEquals(RefereeVerify.norm(ours), RefereeVerify.norm(new java.math.BigDecimal("2.3333333333333333333")),
                "without L4 the two spellings differ");
        assertEquals("3", RefereeVerify.golden(3.0d, "Integer", null, java.sql.Types.DOUBLE));
        String fraction = RefereeVerify.golden(new java.math.BigDecimal("3.5"), "Integer", null, java.sql.Types.DECIMAL);
        assertTrue(fraction.startsWith("<golden: '3.5' is no whole number"), fraction);
        assertNotEquals(RefereeVerify.ours(3L, "Integer", java.sql.Types.DECIMAL, new String[1], 0), fraction,
                "a fraction where our plan declares an Integer never meets our Integer");
        assertNotEquals(RefereeVerify.ours(4L, "Integer", java.sql.Types.DECIMAL, new String[1], 0), fraction);
        // the audit's N4: a whole number a double cannot hold keeps its exact text, so two different ones never meet
        java.math.BigDecimal big = new java.math.BigDecimal("9007199254740993");   // 2^53 + 1
        assertEquals("9007199254740993", RefereeVerify.golden(big, "Float", null, java.sql.Types.DECIMAL));
        assertNotEquals(RefereeVerify.ours(9007199254740992.0d, "Float", java.sql.Types.DECIMAL, new String[1], 0),
                RefereeVerify.golden(big, "Float", null, java.sql.Types.DECIMAL));
        assertEquals(RefereeVerify.ours(9007199254740992.0d, "Float", java.sql.Types.DECIMAL, new String[1], 0),
                RefereeVerify.golden(new java.math.BigDecimal("9007199254740992"), "Float", null,
                        java.sql.Types.DECIMAL));
        // a golden text the Boolean column reads, and none other
        assertEquals("false", RefereeVerify.golden("false", "Boolean", null, java.sql.Types.VARCHAR));
        assertNotEquals("true", RefereeVerify.golden("Y", "Boolean", null, java.sql.Types.VARCHAR));
        assertEquals(RefereeVerify.norm(ours),
                RefereeVerify.golden(new java.math.BigDecimal("2.3333333333333333333"), "Number", "Float",
                        java.sql.Types.DECIMAL));
        assertEquals("11", RefereeVerify.golden(11L, "String", null, java.sql.Types.INTEGER));
        assertEquals("1.5", RefereeVerify.golden(new java.math.BigDecimal("1.50"), "Decimal(10,2)", null,
                java.sql.Types.DECIMAL));
    }

    private static java.util.List<RefereeVerify.Cells> rows(String... rows) {
        java.util.List<RefereeVerify.Cells> out = new java.util.ArrayList<>();
        for (String r : rows) {
            out.add(new RefereeVerify.Cells(java.util.List.of(r.split("\\|"))));
        }
        return out;
    }

    /** L9 (the user's ruling of 2026-12-06, print rule 3): a page of a sorted input is strict on its keys and on a tie
     *  it holds whole, free among a tie it cuts. Population sorted on the first cell: a1 b1 b2 b3 c1; the page takes 2
     *  rows from position 1. */
    @Test
    void aSortedPageIsStrictButForTheTieItCuts() {
        var population = rows("a|1", "b|1", "b|2", "b|3", "c|1");
        int[] key = {0};
        org.junit.jupiter.api.Assertions.assertNull(RefereeVerify.pageVerdict(rows("b|2", "b|3"), rows("b|1", "b|2"),
                population, key, true, null), "which of a cut tie's rows the page keeps is the database's");
        assertFails("of the sort key [a]", RefereeVerify.pageVerdict(rows("a|1", "b|3"), rows("b|1", "b|2"),
                population, key, true, null));
        assertFails("of the sort key [b]", RefereeVerify.pageVerdict(rows("a|1", "b|1"), rows("a|1", "c|1"),
                population, key, true, null));
        assertFails("not in our unpaged population", RefereeVerify.pageVerdict(rows("a|1", "b|1"),
                rows("a|1", "b|9"), population, key, true, null));
        // a tie the page holds whole, then a cut one: the golden keeps other rows of the cut tie only
        var three = rows("a|1", "a|2", "b|1", "b|2", "c|1");
        org.junit.jupiter.api.Assertions.assertNull(RefereeVerify.pageVerdict(rows("a|2", "a|1", "b|2"),
                rows("a|1", "a|2", "b|1"), three, key, true, null));
        assertFails("of the sort key [b]", RefereeVerify.pageVerdict(rows("a|1", "a|2", "c|1"),
                rows("a|1", "a|2", "b|1"), three, key, true, null));
        // where the page's output is sorted too, the keys are in one sequence
        assertFails("one sequence", RefereeVerify.pageVerdict(rows("b|1", "a|1"), rows("a|1", "b|1"), population,
                key, true, key));
    }

    /** A page of a sorted input whose sort keys are not columns of its output ({@code sort(~id)->limit(2)->select(~name)})
     *  is refused by name, never judged by membership: the wrong two rows of the population would pass (the backfill
     *  audit of 2026-12-07). A page that holds the whole population is still the population. */
    @Test
    void aSortedPageWhoseKeysAreNotItsColumnsIsRefusedByName() {
        var population = rows("a", "b", "c");
        RefereeVerify.Unverifiable refused = org.junit.jupiter.api.Assertions.assertThrows(
                RefereeVerify.Unverifiable.class, () -> RefereeVerify.pageVerdict(rows("a", "b"), rows("b", "c"),
                        population, null, true, null));
        assertTrue(refused.getMessage().contains("sort keys are not columns of its output"), refused.getMessage());
        org.junit.jupiter.api.Assertions.assertNull(RefereeVerify.pageVerdict(rows("c", "a", "b"), rows("a", "b", "c"),
                population, null, true, null), "a page holding the whole population is judged as the population");
    }

    private static void assertFails(String reason, String verdict) {
        org.junit.jupiter.api.Assertions.assertNotNull(verdict, "expected a divergence: " + reason);
        assertTrue(verdict.contains(reason), verdict);
    }

    /** A page of an unsorted input keeps membership, and our page must be rows of our own; a page that holds the whole
     *  population is the population. */
    @Test
    void anUnsortedPageHoldsOurRowsOfItsSize() {
        var population = rows("a|1", "b|1", "c|1");
        org.junit.jupiter.api.Assertions.assertNull(RefereeVerify.pageVerdict(rows("c|1"), rows("a|1"), population,
                null, false, null));
        assertFails("not in our unpaged population", RefereeVerify.pageVerdict(rows("c|1"), rows("z|1"), population,
                null, false, null));
        assertFails("golden page has 1 row(s), ours 2", RefereeVerify.pageVerdict(rows("c|1"), rows("a|1", "b|1"),
                population, null, false, null));
        org.junit.jupiter.api.Assertions.assertNotNull(RefereeVerify.pageVerdict(rows("a|1", "b|1", "b|1"),
                rows("a|1", "b|1", "c|1"), population, null, false, null), "the whole population, golden not it");
    }
}
