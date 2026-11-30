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
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * THE ORDER RULING, PINNED (user, 2026-09-20): product SQL carries NO
 * ordering the query did not ask for — general queries are never slowed
 * down for tests that lean on H2's insertion order.
 *
 * <p>Two pins, each an exact set so a drift in either direction is loud:
 * <ol>
 *   <li>the scan-order key ({@code SqlExpr.RowOrder}) is minted in exactly
 *       the files that own it — the key owner and the explode-to-union
 *       rewrite that keys its legs (plus the rewrites that re-spell or read
 *       back an existing key: pivot unqualifying, alias prefixing, the
 *       plan's reader);</li>
 *   <li>the always-on assert-boundary order ({@code ScanOrder.stabilize})
 *       is applied from exactly the assert canon wrap and the test planner's
 *       judged side — never from a product render path.</li>
 * </ol>
 *
 * <p>(A third pin, that the test lane's emulation of H2's order -- the
 * {@code StableScanOrder} pass, switched on only by the corpus lanes'
 * {@code legend.exec.engineScanOrder} -- was installed in one place behind
 * its switch, went with that emulation: 2026-11-30, part B's B9 (the user:
 * "okay lets fail that test - seems like a bad test to depend on without
 * ordering"): the scan-order imitation deleted. The corpus lanes compare
 * the database's own order; a test that depends on an order its query does
 * not define fails, a row of the lane's fail roster. A shrink.)
 */
@Tag("guardrail")
class TestLaneOrderGuardrailTest {

    private static final Pattern ROW_ORDER_MINT =
            Pattern.compile("new (?:com\\.legend\\.sql\\.)?SqlExpr\\.RowOrder\\(");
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
                "com/legend/sql/ScanOrder.java",
                "com/legend/sql/dialect/LateralExplodeToUnion.java",
                // (com/legend/edge/StableScanOrder.java, moved to the compatibility edge 2026-11-16 (W6 of
                // docs/records/d-plan-2026-11-16.md): 2026-11-30, part B's B9 (the user: "okay lets fail that test -
                // seems like a bad test to depend on without ordering"): the scan-order imitation deleted; a shrink)
                "com/legend/sql/dialect/UnqualifyPivotArgs.java")),
                filesMatching(ROW_ORDER_MINT),
                "SqlExpr.RowOrder is minted outside its owners: a product path is adding a"
                + " scan order the query did not ask for (user ruling 2026-09-20)");
    }

    // (emulationIsInstalledOnlyBehindTheSwitch, the pin that the test lane's StableScanOrder was installed only in the
    // edge's DuckDB behind legend.exec.engineScanOrder: 2026-11-30, part B's B9 (the user: "okay lets fail that test -
    // seems like a bad test to depend on without ordering"): the scan-order imitation deleted, and the pass, its switch
    // and the hook it hung on with it)

    @Test
    void assertBoundaryOrderAppliedOnlyFromTheTestSurfaces() throws IOException {
        assertEquals(new TreeSet<>(List.of(
                // 2026-10-18 (the plan path program's step 6, both judges on plans): the judges' canon-ordered side,
                // the assert's own wrap over a plan -- a judge's path, no product render
                // (the driver's until slice 5, 2026-11-09: the test's planner's since)
                "com/legend/testplan/JudgePlans.java",
                "com/legend/lowering/CanonicalRenderSql.java")),
                // (com/legend/edge/StableScanOrder.java: 2026-11-30, part B's B9 (the user: "okay lets fail that test -
                // seems like a bad test to depend on without ordering"): the scan-order imitation deleted; a shrink)
                filesMatching(STABILIZE),
                "ScanOrder.stabilize is applied from a new site: the assert canon wrap and the"
                + " test planner's judged side are the only two — a product render path must not order");
    }

    private static TreeSet<String> filesMatching(Pattern p) throws IOException {
        TreeSet<String> out = new TreeSet<>();
        String root = "core/src/main/java";
        for (Path f : mainSources()) {
            if (p.matcher(Files.readString(f)).find()) {
                out.add(SourceFiles.rel(root, f).substring(1));
            }
        }
        return out;
    }

    private static List<Path> mainSources() throws IOException {
        try (Stream<Path> s = SourceFiles.under("core/src/main/java").stream()) {
            List<Path> out = s.filter(f -> f.toString().endsWith(".java")).toList();
            GuardCoverage.assertFloor("TestLaneOrderGuardrailTest", out.size(), 498);
            return out;
        }
    }
}
