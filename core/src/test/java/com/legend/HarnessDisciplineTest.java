// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * F1.4 — a POSITIVE rule on the harness (Charter C2.3): result
 * reordering is comparison POLICY only — two-sided, declared, and
 * enumerated (every unordered compare gated on a compile-time fact
 * about the QUERY — the old runner's {@code ordered && sortedChain()}
 * doctrine); this test makes the discipline required rather than
 * voluntary. The allowlist is EXACT-MATCH: a new sort/distinct site in
 * the harness fails until it is either gated-and-listed here (with the
 * reason) or removed; a removed site forces the list to shrink.
 */
@Tag("census")
class HarnessDisciplineTest {

    /** The audited sites (F1.11 re-enumeration — the first census
     *  missed the {@code List.sort(cmp)} spelling, and audit A7's own
     *  site was among the escapees):
     *  (the old runner's five sites — makeString split-multiset order
     *  policy, TDS-text unordered compare, graph-triples canon — died
     *  with it in batch 115);
     *  RefereeVerify 2 — the replay referee's order-insensitive row multiset
     *  (two-sided BY DESIGN, counted by F2.4);
     *  JsonAssertCanon 1 — audit A7 RESOLVED by F6.5 (2026-08-17): the
     *  site re-creates the TEST'S OWN canonicalization idiom
     *  (^JSONArray(values=...->sortBy(getValue('K')))) with pure
     *  sortBy comparator semantics — numbers numerically, mixed kinds
     *  wall — replacing the lexical String.valueOf sort. The sort
     *  itself is the test's, not harness compensation, so the SITE
     *  stays listed (the JSON metamodel never executes through the
     *  SQL pipeline);
     *  LineageForm 1 — want.sort on the property-name existence check
     *  (two-sided: both lists sorted before compare);
     *  Runner 2 / RelationalCorpusRunner 15 — rcorpus orchestration and
     *  scoreboard-RENDER ordering (deterministic output, not result
     *  comparison) — in scope so comparison sorts cannot hide here.
     *  The 15th (2026-08-20): the h2-verdicts.txt roster dump sorts by
     *  key for a DIFFABLE diagnostic file (the floor-attribution
     *  instrument) — deterministic output, never comparison. */
    private static final Map<String, Integer> ALLOWED = Map.ofEntries(
            // F4.3 ratchet-DOWN 5 -> 3: the harness RENDERER died (the
            // platform's RENDER lowerings produce the text; the probe and
            // its sorts died with it) — the survivors are the makeString
            // split-multiset order policy. 3 -> 4 (audit-of-audits #9):
            // the pool.remove( spelling joined the regex and FOUND the
            // assertSameElements value-multiset loop this guard had
            // never seen — order-insensitivity there is the assert's
            // own PURE-SPEC semantics (assertSameElements), not
            // leniency; registered, [ord]-tagged.
            // 4 -> 3 (TDG S4): a sort site died with csvCensusAssert —
            // the census asserts route through the platform now
            // 2 -> 4 (diff-noreplay burndown 2026-08-28): the GRAPH
            // frame compare (goldenGraphCompare) sorts BOTH sides for
            // the same order-insensitive row-multiset verdict the
            // tabular pair implements — two-sided by design, the §4AB
            // label-mapped twin of the positional referee
            // 4 -> 7 (TDG 49er replay): tdgSqlReplay's TWO-SIDED
            // multiset compare (both row lists sort under the shared
            // canon) + rawRows' column-NAME normalization — comparison
            // policy gated on the compile-time no-ORDER-BY fact (an
            // ordered fetch declines by name before any reorder)
            // (chained-fetch live-session refereeing, §S5-L: the
            // transcript side renders through the SAME name-order
            // policy as rawRows — nameOrder() is now the one owner,
            // so the count STAYS 7; two-sided by construction, same
            // no-ORDER-BY compile-time gate upstream)
            // 7 -> 8 (row-13 adjudication burn 2026-09-01, SQLTEXT
            // charter §6.1): the graph compare's golden-side
            // pk-collapse re-sorts the COLLAPSED golden list into the
            // same order-insensitive row-multiset verdict (the frame
            // side is already sorted at the main compare — two-sided
            // by construction), gated on the COMPILE-TIME
            // extent-subset fact of the typed query chain (the verify
            // site's caller sets RefereeVerify.EXTENT_SUBSET).
            // 8 -> 10 (§7 flip, same charter): orderedVerdict's TIE
            // GROUPS — within each run of equal sort-key rows BOTH
            // sides sort before comparing (two-sided by construction;
            // rows tied on the key have no defined relative order on
            // either backend), gated on the COMPILE-TIME sort-key
            // derivation (RefereeVerify.SORT_KEYS). Phase 0.4 (2026-09-08):
            // the two sort-key sites are DEAD today — ORDERED_QUERY and
            // SORT_KEYS lost their writer in batch 115 and are registered
            // dangling in DanglingStateGuardTest; Phase 0.5 rewires them
            // from AssertVerdicts.orderView. The count stays 10 because
            // the sites exist; their gate is the fact this comment names.
            // 10 -> 11 (2026-09-20, one float rule): residuePaired — the
            // referee's 2-ULP pairing of leftover rows after exact matching,
            // a two-sided comparison policy gated on the judges' own rule
            // (Equality.withinTwoUlp); the ten-digit normalization it
            // replaces was not a site (it rounded one side at a time).
            Map.entry("RefereeVerify.java", 11),
            // 15 -> 17 (SQLTEXT slice-3 step 0, 2026-09-01): the shape
            // census dump's two sorts — count-descending histogram +
            // name-sorted roster for a DIFFABLE census file (the
            // h2-verdicts display-ordering class; no comparison flows
            // through them). 17 -> 18 (slice 3a): the emission
            // census's count-descending text-verdict print — same
            // display-only class.
            // MinimalCorpus (harness rebuild, 2026-09-06): DISCOVERY order
            // only — source files by name, tests by the engine suite
            // order, setup packages by nesting depth; no result flows
            // through a sort (the platform judges every verdict).
            // 4 -> 2 (batch 7a, 2026-09-11): the test order and the setup
            // packages' nesting order moved INTO THE PRODUCT with discovery
            // and the runner (com.legend.test); the harness keeps only its
            // source-file order.
            Map.entry("MinimalCorpus.java", 2),
            // the timing ledger: the slowest tests DISPLAYED, no comparison
            // 1 -> 2 (2026-09-20, statement-origin census): the per-origin top-five is a
            // DISPLAY ordering of statement counts (largest first) — no verdict, no comparison policy
            // 2 -> 3 (2026-11-01, the test-is-the-product plan's M9, the kind census): the bodies the router left on
            // the walk DISPLAYED by kinds, most frequent first — a report line, no verdict, no comparison policy
            Map.entry("MinimalCorpusTest.java", 2),   // 3 -> 2 (2026-11-06, the walk deletion: the body-router stayed-kinds histogram and its sort deleted with the walk)
            // the eager corpus compile PROBE (COMPILE_EVERYTHING_HOMEWORK §10, run
            // by name, not a gate): sorted REPORT lines — failures by reason,
            // package, source file, name — a display, never a verdict
            // 19 -> 8 (2026-10-06, the build rebuild's Phase 1): the second
            // world's report lines left with //spec:eager_corpus_compile_world2
            Map.entry("EagerCorpusCompileProbe.java", 8),
            // PX.1: TreeSet as a deterministic-iteration REGISTRY
            // (workspace names), not a result reorder. Moved with the
            // corpus's workspaces into the test backends (2026-10-17, the
            // dialect program's Phase 6: rcorpus/DuckWorkspaces.java ->
            // testbackend/DuckDbWorkspaces.java), the same one site.
            Map.entry("DuckDbWorkspaces.java", 1),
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
            // (MetamodelWalk.java: its 3 record-accessor `.distinct()`
            // sites left with the resolvePrimaryKey arm — metamodel-as-
            // relations batch 5, 2026-09-02)
            // SQLTEXT slice-3 step 0 (2026-09-01): the shape census's
            // TreeMap is a deterministic-iteration REGISTRY (stable
            // shape-combination keys for the diffable census file, the
            // DuckWorkspaces precedent) — no comparison flows through
            // it
            // §8.3b wobbler attribution: the flipped-test roster dump
            // sorts test names for a DIFFABLE file (display ordering,
            // the h2-verdicts class; no comparison flows through it).
            // 1 -> 3 (metamodel handoff §5 step 1, 2026-09-02): the
            // bucket→tests roster dump sorts bucket names and, within
            // a bucket, test names — the same display-only class
            // (WholeTestFlip, the old runner and the walk: DELETED in
            // batch 115 — their rows left this list)
            // 4 -> 3 -> 2 (JUDGING_TWO_MODES step 2a/2b): the row-multiset
            // match and its pool moved to Equality; 2 -> 0 (2026-11-03, the user's ruling: a grid's rows compare in
            // order, the rendered text exactly -- the multiset and token-pool paths deleted); 0 -> 2 (2026-11-03, the
            // user's ruling "no sort can be multiset compare" restored: an unsorted render's lines and tokens compare
            // as a multiset again, a sorted one in order)
            // 2 -> gone (2026-11-17, census C1: the rendered text's line and token multisets moved with the compatibility
            // rules' comparison to the edge's UpstreamRenderedTexts)
            // ---- src/main/com/legend/driver (step C, D73, 2026-10-30; the D73 audit): the judges' arms sat at
            // the root, which this guard never walked; the root dissolved into a package the walk now covers. ----
            // HostJudge: the host arm's compare sorts both sides' element lists (two sites, twice) before an
            // order-insensitive equality -- comparison policy, two-sided, the same on each side; 4 -> 2
            // (2026-11-03, the user's ruling: the flat-cells byte channel compares in order -- assertSameElements
            // keeps its own sort, upstream's sort-then-compare); 2 -> 4 (2026-11-03, the user's ruling "no sort can be
            // multiset compare" restored: an INCIDENTAL actual side's flat-cells byte channel sorts both sides again)
            // 4 -> 0 (2026-11-07, P1: the four sorts were the byte channel's, a canon rider built and declined at run
            // since 2026-10-18; deleted with it -- the host lattice's own order policy is Equality's)
            // (BodyDriver: 2 -> 1 (2026-10-31, the seam program's S2g): its distinct() over a plan's chain mappings
            // left for the planner with the engine's plan text (EnginePlans, below); 1 -> 0 (2026-10-31, S4a): the
            // canon's JSON key order left for the planner with the side's plan (SidePlanner, below))
            // ---- src/main/com/legend/planner (2026-10-31, the seam program's S2g): the body driver's planning
            // helpers left for the planner, and the discipline follows the code; the planner's own sites, walked for
            // the first time, register with them. None reorders a result: each is a set of names or a record's
            // accessor. ----
            // PlanAllocations (sel.distinct(), the SqlSelect record's DISTINCT accessor) and EnginePlans (a distinct()
            // over a plan call's chain mappings' names): GONE 2026-11-16 (W9's planner half) -- both sites left the
            // scanned packages with legend-engine's plan text for the edge (edge.EngineAllocations, edge.EnginePlans);
            // neither is comparison policy, and the edge is no harness
            // CrossStoreGuard: the stores and connections a query names, collected in sorted sets and maps so the
            // refusal's message names them in one order (names, not a result)
            Map.entry("CrossStoreGuard.java", 5),
            // MetamodelSeeds: two record accessors, a relation's declared DISTINCT flag and a mapping's distinct()
            // -- false positives of the regex
            Map.entry("MetamodelSeeds.java", 2),
            // PlanMaker: a select's distinct() accessor, read to decide whether a select can be extended
            Map.entry("PlanMaker.java", 1),
            // DataSources (2026-11-11, the payload's order, the Databricks lane's finding): a select's distinct()
            // accessor, read to decide whether an unsorted select of a payload is ordered by its place (no reordering
            // of a result: the database orders it)
            Map.entry("DataSources.java", 1),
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
            // (JsonCompare.java's graph-root message sort left this list in
            // step 2: the JSON rules moved to Equality, counted there)

    /** Extremum spellings joined 2026-08-18 (Tier-2 audit; the
     * original audit's probe 12 — {@code Collections.max} in the
     * harness — landed GREEN). Zero sites today; a new one registers
     * like any reorder. */
    private static final Pattern SITE = Pattern.compile(
            "Collections\\.sort\\(|\\.sorted\\(|\\.distinct\\(\\)"
            + "|\\.sort\\(|new TreeSet|new TreeMap"
            + "|Collections\\.max\\(|Collections\\.min\\("
            + "|new PriorityQueue|\\.stream\\(\\)\\.max\\("
            + "|\\.stream\\(\\)\\.min\\("
            // audit-of-audits #9: the POOL-MATCHING loop spelling —
            // TdsCompare's hand-rolled multiset compares carry no
            // .sorted( for the regex to find. `.remove(hit)` is the
            // idiom's TRUE stable token (the first spelling,
            // `pool.remove(`, missed rowTupleMultiset's `ap.remove(hit)`
            // — caught by the audit-of-Blocker-3 pass).
            + "|\\.remove\\(hit\\)");

    @Test
    void resultReorderingIsEnumeratedComparisonPolicyOnly()
            throws IOException {
        Map<String, Integer> found = new TreeMap<>();
        int scanned = 0;
        for (String root : new String[] {
                // batch 7b (2026-09-11): the harness and the referee live in
                // the spec module; the discipline is theirs wherever they sit
                "spec/src/test/java/com/legend/harness",
                "spec/src/test/java/com/legend/rcorpus",
                // the dialect program's Phase 6 (2026-10-17): the corpus's
                // workspaces, fixture asides and referee sessions are its
                // test backends' now
                "core/src/test/java/com/legend/testbackend",
                // step 9's S7 (2026-11-30): the referee's sessions, compatibility's test harness's tests now
                "compatibility/test-harness/src/test/java/com/legend/testbackend",
                // audit-of-audits #9: the comparison policy lives in
                // PRODUCTION exec now (TdsCompare/PureAsserts moved
                // from the harness) — the discipline follows the code
                "core/src/main/java/com/legend/exec",
                // D71 (2026-10-30): the comparison policy moved on, out of exec into
                // the judge layer, and with slice 5 (2026-11-09) into the test's run -- the discipline follows it
                "test-runner/src/main/java/com/legend/testexec",
                // step C (D73, 2026-10-30): the judges' arms, the body driver and the plan allocations in the driver
                // package, the test's planner's since slice 5 -- the discipline follows the code
                "test-runner/src/main/java/com/legend/testplan",
                // the seam program's S2g (2026-10-31): the driver's planning helpers in the planner package
                "core/src/main/java/com/legend/planner"}) {
            try (Stream<Path> files = SourceFiles.underWithMoved(root).stream()) {
                for (Path f : files
                        .filter(p -> p.toString().endsWith(".java"))
                        .toList()) {
                    scanned++;
                    Matcher m = SITE.matcher(Files.readString(f));
                    int n = 0;
                    while (m.find()) {
                        n++;
                    }
                    if (n > 0) {
                        found.put(f.getFileName().toString(), n);
                    }
                }
            }
        }
        GuardCoverage.assertFloor("HarnessDisciplineTest", scanned, 22);
        assertEquals(new TreeMap<>(ALLOWED), found,
                "harness sort/distinct sites moved — a NEW site must be"
                + " two-sided comparison policy, gated on a compile-time"
                + " fact, and listed here with its reason (Charter C2.3);"
                + " a removed site shrinks the list");
    }

    /** THE CORPUS'S SCAN ORDER HAS ONE INSTALL SITE, OUTSIDE THE PRODUCT (2026-11-26, the edition program's step 9,
     *  slice 2; the outside audit's nit 7). The pass that makes legend-engine's implicit scan order explicit
     *  ({@code StableScanOrder}) left the product's sources for the tests' harness with that slice, so
     *  {@code TestLaneOrderGuardrailTest} -- which reads the product's sources -- now pins "none" there and the one
     *  file by name. This reads everywhere else test code lives (the harness, core's tests, spec's and pct's), code
     *  only: the pass is installed and its switch read in the harness's dialect file and nowhere else, and the switch
     *  is set in code by the corpus's two command-line runners alone (the lanes set it by build flag,
     *  spec/corpus.bzl). A second install in a test would put the order on a road no lane asked it for. */
    @Test
    void theCorpussScanOrderIsInstalledInOnePlace() throws IOException {
        Pattern install = Pattern.compile("new (?:com\\.legend\\.edge\\.)?StableScanOrder\\(");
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
        String harness = "compatibility/test-harness/src/main/java/com/legend/edge/HarnessText.java";
        assertEquals(Map.of(harness, 1), installs, "StableScanOrder is installed outside the harness's dialect file");
        assertEquals(Map.of(harness, 1), reads, "the scan-order switch is read outside the harness's dialect file");
        assertEquals(Map.of("spec/src/test/java/com/legend/rcorpus/CorpusOn.java", 1,
                "spec/src/test/java/com/legend/rcorpus/CorpusOne.java", 1), sets,
                "the scan-order switch is set in code outside the corpus's two command-line runners");
    }
}
