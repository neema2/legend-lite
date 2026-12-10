// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.channelb;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * CHANNEL B'S OWN EXPECTED FAILURES (2026-11-03, the channel B audit: the suites classified a failure against channel
 * A's ledger by test NAME alone and pinned floors with slack, so a failure that changed kind, a regression of a test
 * channel A's ledger lists, or a body the closed walk refused could pass unseen). Each suite names every test channel B
 * fails, with the text its failure says -- legend-pure's own rule for an expected failure
 * ({@code PureTestBuilderInterpreted}: the error's message CONTAINS the ledgered text) -- and the run must match it
 * exactly: every failure ledgered with its text, every ledgered test failing. A test that starts passing leaves the
 * ledger; one that starts failing joins it only with a dated reason, as every guard's entry. Every lane's rows are one
 * file, {@code ledger.tsv} ({@link #of}): the reference lane's and each other database's alike (2026-11-03, round 14:
 * the other lanes were held to counts, a floor and two ceilings, until each lane printed its failures' texts).
 */
final class ChannelBLedger {

    /** One expected failure: the test's full name and the text its failure's detail is: its WHOLE detail, normalized
     *  ({@link org.finos.legend.lite.pct.WholeFailures#pinned}), or, on a lane not pinned whole yet
     *  ({@link org.finos.legend.lite.pct.NotPinnedYet}), a text it contains. */
    record Expected(String testFqn, String contains) {
    }

    private ChannelBLedger() {
    }

    /** {@code suite}'s expected failures on {@code lane}: the rows of {@code ledger.tsv} (beside this class on the
     *  classpath) naming both, each a test and the text its failure contains, on this machine's processor
     *  ({@link #CPU}). A row that is not four tab-separated fields is refused by name. */
    static List<Expected> of(String lane, String suite) {
        String text;
        try (java.io.InputStream in = ChannelBLedger.class.getResourceAsStream("ledger.tsv")) {
            if (in == null) {
                throw new IllegalStateException("channel B's ledger (channelb/ledger.tsv) is not on the classpath");
            }
            text = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return of(text, lane, suite, CPU);
    }

    /**
     * A ROW FOR ONE PROCESSOR (2026-12-10, the heavy-failures program's C1; the user's ruling that day, "C1 okay", on
     * register S421): a row's lane may name the processor it holds on, {@code <lane>@x86_64}, and holds on no other.
     * Postgres's own {@code stddev_samp} over doubles answers one unit in the last place below Pure's when Postgres is
     * built for x86-64 and Pure's own when it is built for arm64 (its accumulation's multiply-subtract fused there), so
     * the expected failure is the x86-64 build's alone -- as channel A's ledger holds it since 2026-11-26. The
     * qualifiers are a closed list, {@link #CPUS}; any other is refused by name.
     */
    static List<Expected> of(String text, String lane, String suite, String cpu) {
        List<Expected> out = new ArrayList<>();
        for (String line : text.split("\n", -1)) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            String[] f = line.split("\t", -1);
            if (f.length != 4 || f[3].isEmpty()) {
                throw new IllegalStateException("channel B's ledger: a row is a lane, a suite, a test and the text its"
                        + " failure contains: " + line);
            }
            String rowLane = f[0];
            int at = rowLane.indexOf('@');
            if (at >= 0) {
                String only = rowLane.substring(at + 1);
                if (!CPUS.contains(only)) {
                    throw new IllegalStateException("channel B's ledger: a row's lane names the processor it holds on,"
                            + " one of " + CPUS + ", not '" + only + "': " + line);
                }
                if (!only.equals(cpu)) {
                    continue;
                }
                rowLane = rowLane.substring(0, at);
            }
            if (rowLane.equals(lane) && f[1].equals(suite)) {
                out.add(new Expected(f[2], f[3]));
            }
        }
        return List.copyOf(out);
    }

    /** The processors a row may be held to (the closed list of {@link #of(String, String, String, String)}'s
     *  qualifiers). */
    static final List<String> CPUS = List.of("x86_64");

    /** This machine's processor, as a row's qualifier names it: {@code x86_64} for the JVM's {@code amd64} or
     *  {@code x86_64}, else the JVM's own name (which no qualifier names, so a qualified row holds nowhere else). */
    static final String CPU = cpuOf(System.getProperty("os.arch"));

    static String cpuOf(String osArch) {
        return "amd64".equals(osArch) || "x86_64".equals(osArch) ? "x86_64" : osArch;
    }

    /** The head of a run's outcome where its two judges disagreed: the runner writes the exception's simple name
     *  ({@code testexec.IsolatedRun.JudgesDisagree}, package-private there) before its words. */
    static final String DISAGREEMENT = "JudgesDisagree: ";

    /** {@code out} judged against {@code ledger} on {@code lane}: throws naming every difference -- a judge
     *  disagreement first, which no row may ledger. Each row is the failure's whole detail unless the lane is not pinned
     *  whole yet ({@link org.finos.legend.lite.pct.NotPinnedYet}, the one named residue; the honest-verdicts build's
     *  audit, 1g, 2026-12-05); every caller names its lane, the reference lane's suites included. */
    static void judge(String suite, List<ChannelB.Outcome> out, List<Expected> ledger, String lane) {
        judge(suite, out, ledger, !org.finos.legend.lite.pct.NotPinnedYet.has(lane));
    }

    private static void judge(String suite, List<ChannelB.Outcome> out, List<Expected> ledger, boolean whole) {
        Map<String, Expected> byTest = new LinkedHashMap<>();
        for (Expected e : ledger) {
            if (byTest.put(e.testFqn(), e) != null) {
                throw new AssertionError(suite + " ledger names " + e.testFqn() + " twice");
            }
        }
        List<String> wrong = new ArrayList<>();
        Map<String, ChannelB.Outcome> seen = new LinkedHashMap<>();
        for (ChannelB.Outcome o : out) {
            seen.put(o.testFqn(), o);
            Expected e = byTest.get(o.testFqn());
            if (o.status() != ChannelB.Status.PASS && o.full().startsWith(DISAGREEMENT)) {
                // a judge disagreement is a defect, never a row (G2; the compatibility owner, 2026-11-19): refused by
                // name whatever row it would match -- its text quotes the database's run, so a row naming the
                // database's error matched it, and the LITE lane passed four rows while its judges disagreed
                wrong.add("THE JUDGES DISAGREE (a defect, never a row): " + o.testFqn() + " :: " + o.detail());
                continue;
            }
            if (o.status() == ChannelB.Status.PASS) {
                if (e != null) {
                    wrong.add("PASSES, ledgered as failing (remove it from the ledger): " + o.testFqn());
                }
            } else if (e == null) {
                wrong.add("FAILS, not ledgered: " + o.testFqn() + " :: " + o.status() + " " + o.detail());
            } else if (whole ? !org.finos.legend.lite.pct.WholeFailures.pinned(o.full()).equals(e.contains())
                    : !o.full().contains(e.contains())) {
                // matched in the FULL text: the display's clipped middle never decides a match (2026-11-15)
                wrong.add("FAILS DIFFERENTLY: " + o.testFqn() + " :: " + o.detail() + " -- the ledger expects it to"
                        + (whole ? " be: " : " contain: ") + e.contains() + " -- its whole detail, pinned, is: "
                        + org.finos.legend.lite.pct.WholeFailures.pinned(o.full()));
            }
        }
        for (Expected e : ledger) {
            if (!seen.containsKey(e.testFqn())) {
                wrong.add("ledgered but not discovered: " + e.testFqn());
            }
        }
        if (!wrong.isEmpty()) {
            throw new AssertionError("channel B " + suite + " does not match its ledger (" + wrong.size() + "):\n  "
                    + String.join("\n  ", wrong));
        }
    }
}
