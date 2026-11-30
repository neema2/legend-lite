// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * THE ORDER RULING, PINNED (user, 2026-09-20): product SQL carries NO
 * ordering the query did not ask for — general queries are never slowed
 * down for tests that lean on H2's insertion order. The emulation of that
 * order (the {@code StableScanOrder} pass threading a scan ordinal through
 * frames, positional reads and order-sensitive string joins) is a
 * TEST-LANE FEATURE: it exists, it is never dropped, and it is switched on
 * ONLY by the corpus lanes' build flags (spec/corpus.bzl) through
 * {@code legend.exec.engineScanOrder}.
 *
 * <p>Three pins, each an exact set so a drift in either direction is loud:
 * <ol>
 *   <li>the scan-order key ({@code SqlExpr.RowOrder}) is minted in exactly
 *       the files that own it — the key owner, the test-lane pass, and the
 *       explode-to-union rewrite that keys its legs (plus the two rewrites
 *       that re-spell an existing key: pivot unqualifying, alias prefixing);</li>
 *   <li>the test-lane pass is installed in exactly one place, behind the
 *       switch, and the switch is READ once in product and SET nowhere in
 *       product;</li>
 *   <li>the always-on assert-boundary order ({@code ScanOrder.stabilize})
 *       is applied from exactly the test-lane pass and the assert canon
 *       wrap — never from a product render path.</li>
 * </ol>
 */
@Tag("guardrail")
class TestLaneOrderGuardrailTest {

    private static final Pattern ROW_ORDER_MINT =
            Pattern.compile("new (?:com\\.legend\\.sql\\.)?SqlExpr\\.RowOrder\\(");
    private static final Pattern PASS_INSTALL = Pattern.compile("new StableScanOrder\\(\\)");
    private static final Pattern SWITCH_READ = Pattern.compile(
            "Boolean\\.getBoolean\\(\"legend\\.exec\\.engineScanOrder\"\\)");
    private static final Pattern SWITCH_LITERAL = Pattern.compile("legend\\.exec\\.engineScanOrder");
    private static final Pattern STABILIZE = Pattern.compile("ScanOrder\\.stabilize\\(");

    @Test
    void rowOrderIsMintedOnlyByItsOwners() throws IOException {
        assertEquals(new TreeSet<>(List.of(
                // AliasPrefix re-spells an EXISTING key under the frame's alias prefix
                // (never adds one); UnqualifyPivotArgs likewise re-spells
                "com/legend/sql/AliasPrefix.java",
                // 2026-10-18, the plan path program's step 1b (docs/PLAN_PATH_PROGRAM_2026_10_17.md §3): MirJson.readExpr rebuilds a RowOrder the planner wrote into the plan's typed
                // tree (read back exactly); it adds no scan order of its own
                "com/legend/executionplan/MirJson.java",
                // the assert boundary's key (sql/ScanOrder until step 9's S10, 2026-11-30: a path move to the test planner,
                // its only users the test planner and the compatibility harness)
                "com/legend/testplan/ScanOrder.java",
                "com/legend/sql/dialect/LateralExplodeToUnion.java",
                // (com/legend/edge/StableScanOrder.java, moved to the compatibility edge 2026-11-16, W6 of
                // docs/records/d-plan-2026-11-16.md: left these sources for the edge's test harness, 2026-11-26, the
                // edition program's step 9, slice 2 -- no product source mints the lane's order)
                "com/legend/sql/dialect/UnqualifyPivotArgs.java")),
                filesMatching(ROW_ORDER_MINT),
                "SqlExpr.RowOrder is minted outside its owners: a product path is adding a"
                + " scan order the query did not ask for (user ruling 2026-09-20) — the"
                + " emulation belongs to the test-lane pass only");
    }

    @Test
    void emulationIsInstalledOnlyBehindTheSwitch() throws IOException {
        // the edge's DuckDB installs it since 2026-11-16 (W6 of docs/records/d-plan-2026-11-16.md: legend-engine's scan
        // order is compatibility; the product's DuckDb asks the edge for its scan-order passes and has none)
        // 2026-11-26 (the edition program's step 9, slice 2): the tests' harness's DuckDB installs it (HarnessText.DuckDb,
        // core/src/edge_harness, the file read below), so no product source installs the pass or names the switch --
        // until then the edge's DuckDB did, in PureText.java. This guard reads the product's sources and that one file;
        // every OTHER place a pass could be installed or the switch read (the harness's other files, core's, spec's
        // and pct's tests) is held to that one site by the census, which reads those roots:
        // HarnessDisciplineTest.theCorpussScanOrderIsInstalledInOnePlace (the outside audit's nit 7)
        assertEquals(new TreeSet<>(List.<String>of()),
                filesMatching(PASS_INSTALL), "StableScanOrder is installed in the product's sources");
        assertEquals(new TreeSet<>(List.<String>of()),
                filesMatching(SWITCH_LITERAL),
                "legend.exec.engineScanOrder is named in the product's sources: only the corpus lanes'"
                + " build flags (spec/corpus.bzl) set it, only the tests' harness's DuckDB reads it");
        // (the harness's own file -- the switch read once, the pass installed once and only behind it, never set: its
        // subject is compatibility's HarnessText, so the check is compatibility's system guards',
        // HarnessScanOrderInstallTest, since step 9's S6, count 8, 2026-11-30 -- the core's guard reads the core alone)
    }

    /** The harness's DuckDB file's checks (HarnessScanOrderInstallTest reads them over compatibility's file). */
    static void installedOnceBehindTheSwitch(String duck) {
        assertEquals(1, count(SWITCH_READ, duck), "the switch is read exactly once");
        assertEquals(1, count(PASS_INSTALL, duck), "the pass is installed exactly once");
        String shape = duck.replaceAll("\\s+", " ");
        assertEquals(true, shape.contains("return Boolean.getBoolean(\"legend.exec.engineScanOrder\") ?"
                + " java.util.List.of(new StableScanOrder()) : java.util.List.of();"),
                "the pass must be installed only where the switch is on — never unconditionally");
        assertEquals(0, count(Pattern.compile("setProperty\\(\"legend\\.exec\\.engineScanOrder\""), duck),
                "product never sets the switch");
    }

    @Test
    void assertBoundaryOrderAppliedOnlyFromTheTestSurfaces() throws IOException {
        assertEquals(new TreeSet<>(List.of(
                // 2026-10-18 (the plan path program's step 6, both judges on plans): the judges' canon-ordered side,
                // the assert's own wrap over a plan -- a judge's path, no product render
                // (the driver's until slice 5, 2026-11-09: the test's planner's since)
                "com/legend/testplan/JudgePlans.java",
                // (com/legend/edge/StableScanOrder.java: left these sources for the edge's test harness, 2026-11-26,
                // the edition program's step 9, slice 2)
                // the assert's canon wrap (lowering/CanonicalRenderSql's until step 9's S10, 2026-11-30: a path move)
                "com/legend/testplan/CanonWrapSql.java")),
                filesMatching(STABILIZE),
                "ScanOrder.stabilize is applied from a new site: the assert canon wrap and the"
                + " test-lane pass are the only two — a product render path must not order");
    }

    private static TreeSet<String> filesMatching(Pattern p) throws IOException {
        TreeSet<String> out = new TreeSet<>();
        String root = "core/src/main/java";
        for (Path f : mainSources()) {
            if (p.matcher(Files.readString(f)).find()) {
                out.add(SourceFiles.relWithMoved(root, f).substring(1));
            }
        }
        return out;
    }

    private static int count(Pattern p, String text) {
        int n = 0;
        Matcher m = p.matcher(text);
        while (m.find()) {
            n++;
        }
        return n;
    }

    private static List<Path> mainSources() throws IOException {
        try (Stream<Path> s = SourceFiles.underWithMoved("core/src/main/java").stream()) {
            List<Path> out = s.filter(f -> f.toString().endsWith(".java")).toList();
            GuardCoverage.assertFloor("TestLaneOrderGuardrailTest", out.size(), 498);
            return out;
        }
    }
}
