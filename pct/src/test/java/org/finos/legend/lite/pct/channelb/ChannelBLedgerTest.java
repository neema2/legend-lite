// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.channelb;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The ledger matches a failure's FULL text, never its display (2026-11-15, Databricks round 53: the display's clipped
 *  middle removed the ledger's text, and four rows read "FAILS DIFFERENTLY"). */
class ChannelBLedgerTest {

    private static final String WORDS = "[INVALID_TYPED_LITERAL] The value of the typed literal \"DATE\" is invalid";

    @Test
    void aLedgerRowMatchesTextTheDisplayClipped() {
        String full = "x".repeat(600) + WORDS + "y".repeat(600);
        ChannelB.Outcome o = new ChannelB.Outcome("t::a", ChannelB.Status.FAIL,
                full.substring(0, 400) + "…" + full.substring(full.length() - 400), full);
        // the display does not hold the words; the full text does, and a lane not pinned whole yet matches it
        assertTrue(!o.detail().contains(WORDS));
        ChannelBLedger.judge("s", List.of(o), List.of(new ChannelBLedger.Expected("t::a", WORDS)), "postgres");
    }

    @Test
    void aLedgerRowTheFullTextDoesNotHoldStillFails() {
        ChannelB.Outcome o = new ChannelB.Outcome("t::a", ChannelB.Status.FAIL, "other", "other words");
        AssertionError e = assertThrows(AssertionError.class, () -> ChannelBLedger.judge("s", List.of(o),
                List.of(new ChannelBLedger.Expected("t::a", WORDS)), "postgres"));
        assertTrue(e.getMessage().contains("FAILS DIFFERENTLY"), e.getMessage());
    }

    /** A judge disagreement is refused by name whatever row it would match (the compatibility owner, 2026-11-19): its
     *  text quotes the database's run, so a row naming the database's error matched it, and the LITE lane passed on
     *  four rows (PCT's testAdjustBy*BigNumber) while its judges disagreed. The plant: such an outcome and the row it
     *  contains. */
    @Test
    void aJudgeDisagreementIsRefusedWhateverRowItWouldMatch() {
        String error = "DataError: Conversion Error: date field value out of range: \"33803336-12-17\"";
        String full = ChannelBLedger.DISAGREEMENT + "the judges disagree at assert 0: host"
                + " meta::pure::functions::asserts::assertEquals failed \"Conversion Error: date field value out of"
                + " range: \"33803336-12-17\"\"; database (none) (database's run \"" + error + "\")";
        ChannelB.Outcome o = new ChannelB.Outcome("t::a", ChannelB.Status.ERROR, full, full);
        assertTrue(o.full().contains(error));
        AssertionError e = assertThrows(AssertionError.class, () -> ChannelBLedger.judge("s", List.of(o),
                List.of(new ChannelBLedger.Expected("t::a", error)), "duckdb"));
        assertTrue(e.getMessage().contains("THE JUDGES DISAGREE"), e.getMessage());
    }

    /** The guard's head is the judges' disagreement's own class name, which the runner writes before its words: a
     *  rename of {@code testexec.IsolatedRun.JudgesDisagree} fails here, never turning the guard off silently (PR #127's
     *  review, 2026-11-19; the class is package-private there, so it is named). */
    @Test
    void theDisagreementsHeadIsItsClassesName() throws ClassNotFoundException {
        org.junit.jupiter.api.Assertions.assertEquals(
                Class.forName("com.legend.testexec.IsolatedRun$JudgesDisagree").getSimpleName() + ": ",
                ChannelBLedger.DISAGREEMENT);
    }

    /** On a lane pinned whole, a row is the failure's whole detail, normalized: another failure that contains the row's
     *  text fails it (the honest-verdicts build's audit, 1g, 2026-12-05). */
    @Test
    void aWholeRowIsTheWholeDetail() {
        ChannelB.Outcome o = new ChannelB.Outcome("t::a", ChannelB.Status.FAIL, "x", "Assert failed\n   at @_0030heh  |  |");
        ChannelBLedger.judge("s", List.of(o), List.of(new ChannelBLedger.Expected("t::a",
                "Assert failed<NL>at @_  |  |")), "duckdb");
        AssertionError e = assertThrows(AssertionError.class, () -> ChannelBLedger.judge("s", List.of(o),
                List.of(new ChannelBLedger.Expected("t::a", "Assert failed")), "duckdb"));
        assertTrue(e.getMessage().contains("its whole detail, pinned, is: Assert failed<NL>at @_  |  |"),
                e.getMessage());
    }

    /** The lanes not pinned whole yet only shrink ({@link org.finos.legend.lite.pct.NotPinnedYet}), pinned by their names (the confirming audit's S3): 9 on 2026-12-05
     *  (the honest-verdicts build's audit, 1g: the embedded-server lanes and the cloud lanes; this container captured
     *  DuckDB, lite's rules on DuckDB, H2 and SQLite). A lane leaves the list with its pins, and this ceiling moves
     *  down with it; a lane joins only with a dated reason here. */
    @Test
    void theNotPinnedYetListOnlyShrinks() {
        org.junit.jupiter.api.Assertions.assertEquals(List.of("postgres", "mariadb", "mysql", "clickhouse", "trino",
                "mongodb", "databricks", "snowflake", "bigquery"), org.finos.legend.lite.pct.NotPinnedYet.LANES,
                "the not-pinned-yet list moved: a lane leaves it with its pins, and this list with it; none joins");
    }

    /** A row held to one processor (2026-12-10, C1; the user's "C1 okay", S421): {@code <lane>@x86_64} holds on x86-64
     *  and on no other processor; an unqualified row holds on every one; a qualifier not on the closed list is refused
     *  by name. */
    @Test
    void aRowHeldToOneProcessorHoldsOnItAlone() {
        String text = "# a note\n"
                + "postgres-lite@x86_64\tStandard\tt::stdDev\tAssertFailed: expected: 3.14\n"
                + "postgres-lite\tStandard\tt::other\tDataError: x\n";
        org.junit.jupiter.api.Assertions.assertEquals(List.of(
                new ChannelBLedger.Expected("t::stdDev", "AssertFailed: expected: 3.14"),
                new ChannelBLedger.Expected("t::other", "DataError: x")),
                ChannelBLedger.of(text, "postgres-lite", "Standard", "x86_64"));
        org.junit.jupiter.api.Assertions.assertEquals(List.of(new ChannelBLedger.Expected("t::other", "DataError: x")),
                ChannelBLedger.of(text, "postgres-lite", "Standard", "aarch64"));
        // the qualifier is the row's processor, never a lane of its own: a lane named so reads nothing from it
        org.junit.jupiter.api.Assertions.assertEquals(List.of(),
                ChannelBLedger.of(text, "postgres-lite@x86_64", "Standard", "x86_64"));
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> ChannelBLedger.of(
                "postgres-lite@arm\tStandard\tt::stdDev\tx\n", "postgres-lite", "Standard", "x86_64"));
        assertTrue(e.getMessage().contains("not 'arm'"), e.getMessage());
    }

    /** The JVM's names for x86-64 are the qualifier's one name; any other processor keeps the JVM's name, which no
     *  qualifier names. */
    @Test
    void theProcessorIsNamedAsTheQualifierNamesIt() {
        org.junit.jupiter.api.Assertions.assertEquals("x86_64", ChannelBLedger.cpuOf("amd64"));
        org.junit.jupiter.api.Assertions.assertEquals("x86_64", ChannelBLedger.cpuOf("x86_64"));
        org.junit.jupiter.api.Assertions.assertEquals("aarch64", ChannelBLedger.cpuOf("aarch64"));
    }

    /** The real ledger's two processor-held rows are Postgres's testFloatStdDev, on both doors (S421). */
    @Test
    void theLedgersProcessorRowsAreTheStdDevPair() {
        List<String> held = new java.util.ArrayList<>();
        try (java.io.InputStream in = ChannelBLedger.class.getResourceAsStream("ledger.tsv")) {
            for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                if (!line.startsWith("#") && line.split("\t")[0].contains("@")) {
                    held.add(line.split("\t")[0] + " " + line.split("\t")[2]);
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        org.junit.jupiter.api.Assertions.assertEquals(List.of(
                "postgres@x86_64 meta::pure::functions::math::tests::stdDev::testFloatStdDev",
                "postgres-lite@x86_64 meta::pure::functions::math::tests::stdDev::testFloatStdDev"), held);
    }
}
