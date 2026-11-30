// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE HARNESS DISCIPLINE OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link HarnessDisciplineTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemHarnessDisciplineTest extends HarnessDisciplineTest {

    /** The test runner's and compatibility's rows of the core's {@code ALLOWED} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> ALLOWED = java.util.Map.ofEntries(
            // ---- src/main/com/legend/exec (audit-of-audits #9): the
            // comparison policy MOVED here from the harness and walked
            // out of this guard's scope — the walk now covers it. ----
            // TdsCompare: the FOUR pool-matching loops (row multiset,
            // row-TUPLE multiset [ap.remove — the regex blind spot the
            // audit-of-Blocker-3 closed], CSVJOIN cell multiset, text
            // line multiset) — two-sided comparison policy gated on the
            // chain's sortedness, each with a distinct [ord] tag (#10)
            // (PureAsserts: the typeRank sort, PureAsserts.sorted -- gone
            // 2026-11-21, item 3's S2, a shrink: its one caller, the edge's
            // legend-pure words, went; the judge's order is Equality.sorted)
            // JUDGING_TWO_MODES step 2 (2026-09-17): the host judge — the
            // same-elements sort (sort, then ordered: the engine's own rule)
            // and the row-multiset match moved here from PureAsserts /
            // TdsCompare; two-sided comparison policy, never a result order
            Map.entry("Equality.java", 3),   // 4 -> 3 (2026-11-17, J11's residue: the service-test EqualToJson's key set moved to the edge's EqualToJson)
            // 2026-11-09 (slice 5: the test's planner scanned in the driver's place): the body's kinds named in the
            // program road's refusal message, sorted so the message reads the same each run -- a diagnostic's text,
            // never a result's order
            Map.entry("BodyKinds.java", 1),
            // TYPED-IR Slice 1: census-class DISPLAY ordering
            // (largest-first report lines) — reporting, never a result
            // reordering; two-sided by construction (both sides of no
            // comparison flow through it). 1 -> 2 (§E3 M-N1): the
            // nullability differential's report sorts its OWN class
            // map largest-first. 2 -> 3 (§E3 slack census): the slack
            // report, same display-only shape. 3 -> 2 (2026-10-29, the doors' audit D64): the slack report
            // deleted with the wire census's arm, callerless since the plan runner.
            // (SqlTypeCensus.java 2 -> deleted 2026-11-09, the full audit: the census had no feeder; with its static
            // state, the class went)
            // CanonicalDivergence: the assertSameElements byte-channel
            // stand-in sorts RENDERED STRINGS on BOTH sides (two-sided
            // comparison policy — the census-side mirror of R2's
            // canonical ORDER BY; CANONICAL_FORM_SPEC §0), and the R1b
            // grid-text CLASSIFIER sorts both sides' lines to name
            // row-order-only divergences. Measurement only — no probe
            // can affect a verdict. 2→4 (2026-08-22, R1b). 4→6
            // (2026-08-28, V7 batch 1): the dual-channel census REPORT
            // sorts its own form/decline tables for stable console
            // diffs — DISPLAY ordering only, the SqlTypeCensus report
            // precedent; no comparison flows through it.
            // 6→7 (2026-08-30, step-0 residue census): the per-row
            // decline-witness list sorts for stable console diffs —
            // the SAME display-ordering class; no comparison flows
            // through it (FULL_RESIDUE_CENSUS_2026_08_30.md §0).
            // 7 -> 5 (2026-11-03, the user's ruling, judges never more lenient than upstream): the rendered-text
            // and order-leniency probes deleted with the policies they measured; 5 -> 7 (2026-11-03, the user's
            // ruling "no sort can be multiset compare" restored: an unsorted side may compare as a multiset, so the
            // rendered-text probe's two-sided line sort is back with the policy it measures)
            Map.entry("CanonicalDivergence.java", 5),   // 7 -> 5 (2026-11-18, the edge audit's J40, E-Java: the toCSV grid probe's two sorts moved with it to the edge's UpstreamRenderedTexts)
            // 2026-11-17 (isolated BOTH, the orchestrator's ruling): LiteWords.canonJson sorts a JSON root's elements
            // where the root's order is incidental -- the database canon's sorted root mirrored, two-sided, gated on the
            // side being JSON (the shared canon)
            Map.entry("LiteWords.java", 1),
            // HostSideBatch (2026-11-30, step 9's S10: moved from the lowering to the test planner, so this scan reads it
            // now -- not a new site): a select's distinct() accessor, read to decide whether a side can be written
            // inline (no reordering of a result)
            Map.entry("HostSideBatch.java", 1),
            // BodyDriver (2026-10-31, the seam program's S4a, SidePlanner's until step 9's S10, 2026-11-30, a path
            // move: the call came back to the body driver when the canon rider left the planner): the canon's JSON key
            // order (JsonKeyOrder.sort, the plan's spelling, not a value's order)
            Map.entry("BodyDriver.java", 1),
            // JsonKeyOrder (2026-11-30, step 9's S10: moved from sql/ to the test planner, so this scan reads it now --
            // not a new site): the two sorts of a verdict side's JSON object keys (a MERGE's single-key pieces, an
            // object's key-value pairs), the plan's spelling, never a result's rows
            Map.entry("JsonKeyOrder.java", 2),
            // FrameCtePlanner (2026-11-30, step 9's S9: the frame's CTE, classExtentRows with it, moved here from the
            // planner -- a path move, not a new site): a select's distinct() accessor, carried into the extent's rows
            // as the fold wrote it (no reordering of a result)
            Map.entry("FrameCtePlanner.java", 1),
            // ScanOrder (2026-11-30, step 9's S10: moved from sql/ to the test planner, so this scan reads it now -- not
            // a new site): a select's distinct() accessor, read to decline the key over a DISTINCT root (set semantics:
            // no reordering of a result)
            Map.entry("ScanOrder.java", 1));

    private static final String MOVED = "moved from the core's HarnessDisciplineTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> allowed() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.allowed());
        all.putAll(ALLOWED);
        return all;
    }

    @Override
    java.util.List<String> roots() {
        java.util.List<String> all = new java.util.ArrayList<>(super.roots());
        all.addAll(java.util.List.of(
                // step 9's S7 (2026-11-30): the referee's sessions, compatibility's test harness's tests now
                "compatibility/test-harness/src/test/java/com/legend/testbackend",
                // D71 (2026-10-30): the comparison policy moved on, out of exec into
                // the judge layer, and with slice 5 (2026-11-09) into the test's run -- the discipline follows it
                "test-runner/src/main/java/com/legend/testexec",
                // step C (D73, 2026-10-30): the judges' arms, the body driver and the plan allocations in the driver
                // package, the test's planner's since slice 5 -- the discipline follows the code
                "test-runner/src/main/java/com/legend/testplan"));
        return all;
    }

    /** (moved whole from the core's HarnessDisciplineTest by step 9's S6, count 8, 2026-11-30: its subject is
     *  compatibility's harness alone, which the core's run no longer reads) */
    /** THE CORPUS'S SCAN ORDER HAS ONE INSTALL SITE, OUTSIDE THE PRODUCT (2026-11-26, the edition program's step 9,
     *  slice 2; the outside audit's nit 7). The pass that makes legend-engine's implicit scan order explicit
     *  ({@code StableScanOrder}) left the product's sources for the tests' harness with that slice, so
     *  {@code TestLaneOrderGuardrailTest} -- which reads the product's sources -- now pins "none" there and the one
     *  file by name. This reads everywhere else test code lives (the harness, core's tests, spec's and pct's), code
     *  only: the pass is installed and its switch read in the harness's dialect file and nowhere else, and the switch
     *  is set in code by the corpus's two command-line runners alone (the lanes set it by build flag,
     *  spec/corpus.bzl). A second install in a test would put the order on a road no lane asked it for. */
    @org.junit.jupiter.api.Test
    void theCorpussScanOrderIsInstalledInOnePlace() throws IOException {
        Pattern install = Pattern.compile("new (?:com\\.legend\\.(?:edge|compat)\\.)?StableScanOrder\\(");
        Pattern read = Pattern.compile("get(?:Boolean|Property)\\(");
        Pattern set = Pattern.compile("setProperty\\(");
        String theSwitch = "\"legend.exec.engineScanOrder\"";
        Map<String, Integer> installs = new TreeMap<>();
        Map<String, Integer> reads = new TreeMap<>();
        Map<String, Integer> sets = new TreeMap<>();
        for (String root : new String[] {"core/src/edge_harness/java", "core/src/test/java", "spec/src", "pct/src"}) {
            int scanned = 0;
            for (Path f : SourceFiles.underWithMoved(root)) {
                if (!f.toString().endsWith(".java")) {
                    continue;
                }
                scanned++;
                // code and string literals apart, line by line (the leak ratchet's lexer: a linear scan): an install
                // or a call is CODE, the switch's name a whole LITERAL on the same line -- a guard that holds the
                // install's shape as a string installs nothing, and a comment naming the switch reads nothing
                DialectLeakRatchetTest.Lines lines = DialectLeakRatchetTest.lex(Files.readString(f));
                String rel = SourceFiles.path(f);
                for (int i = 0; i < lines.code().size(); i++) {
                    String code = lines.code().get(i);
                    boolean named = lines.strings().get(i).contains(theSwitch);
                    if (install.matcher(code).find()) {
                        installs.merge(rel, 1, Integer::sum);
                    }
                    if (named && read.matcher(code).find()) {
                        reads.merge(rel, 1, Integer::sum);
                    }
                    if (named && set.matcher(code).find()) {
                        sets.merge(rel, 1, Integer::sum);
                    }
                }
            }
            assertEquals(true, scanned > 0, root + " is a declared source root of the census: it read no file");
        }
        String harness = "compatibility/test-harness/src/main/java/com/legend/compat/HarnessText.java";
        assertEquals(Map.of(harness, 1), installs, "StableScanOrder is installed outside the harness's dialect file");
        assertEquals(Map.of(harness, 1), reads, "the scan-order switch is read outside the harness's dialect file");
        assertEquals(Map.of("spec/src/test/java/com/legend/rcorpus/CorpusOn.java", 1,
                "spec/src/test/java/com/legend/rcorpus/CorpusOne.java", 1), sets,
                "the scan-order switch is set in code outside the corpus's two command-line runners");
    }
}
