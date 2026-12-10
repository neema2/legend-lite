// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OBSERVABILITY + DISPATCH FREEZES (Phase 2d) — shrink-only ratchets on
 * three accretion patterns. Each pin is the measured value at freeze
 * time (2026-07-30); the counts may only go DOWN. The planned end
 * states: one Trace switchboard replacing the ad-hoc env flags and
 * stderr prints, and the sealed-CoreFn dispatch (phase-G design leg)
 * replacing spelled-out function-name comparisons.
 */
@Tag("guardrail")
class ObservabilityGuardrailTest {

    /** The debug env-flag vocabulary at freeze time — TWO naming schemes,
     * which is itself the evidence this grows unmanaged. A new flag means
     * extending the future Trace switchboard, not this list. */
    private static final Set<String> ENV_FLAGS = Set.of(
            "LEGEND_LITE_CARRY_TRACE", "LEGEND_LITE_CMP_DEBUG",
            "LEGEND_LITE_DUMP_SQL", "LEGEND_LITE_NAVDATE_TRACE",
            // LEGEND_LITE_PREP_TRACE left the list 2026-11-15: its trace (diagnostics.PrepTrace, a file the verdict
            // batch appended to) is deleted -- the planner writes no file (PR1's review, ArchitectureTest's rule)
            // LEGEND_LITE_RAW_EXPAND_TRACE left the list 2026-10-09: the trace it switched (Overloads
            // .rawSchemaErasedExpansion) is deleted (the ledger's PARK-13, build rebuild Phase 3b)
            "LEGEND_LITE_SPLIT_TRACE",
            "LEGEND_LITE_STACKS", "LEGEND_LITE_STAMP_TRACE",
            "LL_DUMP_RESOLVED", "LL_FNLR_DEBUG", "LL_LINEAGE_DEBUG",
            "LL_ORD_COUNT", "LL_SQLTEXT_DEBUG",
            // the multiplicity-stamp census instrument (STAMP_DISCIPLINE
            // _PROGRAM.md, 2026-08-20) — the LL_TOL/ORD_COUNT family:
            // a counting instrument destined to FLIP into the failing
            // post-lowering invariant at census zero, then this flag
            // retires. (LEGEND_LITE_STAMP_TRACE is a DIFFERENT stamp —
            // TemporalFrame's milestoning-date trace.)
            "LL_STAMP_COUNT", "LL_TDG_DEBUG",
            // the untangle's step-3 SHADOW DIFF (UPSTREAM_BOUNDARY_PROGRAM.md
            // §3 D, 2026-09-24): a counting probe at the two decision points
            // the tables will own; retires with the step-4 switches.
            // TEST_UNDECLARED_OUTPUTS_DIR is Bazel's own (the sink's home
            // under a test), not a flag of ours
            "LL_SHADOW", "TEST_UNDECLARED_OUTPUTS_DIR",
            "LL_TMP_DEBUG", "LL_TMP_SQL", "LL_TOL_COUNT",
            // deployment config for the HTTP server entrypoint (moved in
            // with the engine-module deletion) — not a debug flag
            "PORT",
            // 2026-09-29, plan W0.1: the same entrypoint's other two settings —
            // the listen address (loopback by default) and the extra page
            // origins the server serves; deployment config, not debug flags
            "LEGEND_LITE_BIND", "LEGEND_LITE_ALLOWED_ORIGINS",
            // 2026-11-10, the A checkpoint's tenets audit (11) and the user's ruling that day: the folders the server
            // reads file: sources from, its startup setting beside --sources DIR; deployment config, not a debug flag
            // LEGEND_LITE_PURE_MEANING (2026-11-19, A3 piece 3) left this list 2026-11-20: the user's ruling ~07:55,
            // "Delete the settings, make engine only mode for engine for everything" (claude/compat-program 25ede64f
            // §1): legend-engine's door answers legend-engine's meaning with no setting
            "LEGEND_LITE_SOURCE_DIRS");

    // 40 compiler sites + 3 server-shell sites that moved in with the
    // engine-module deletion (DiagramHandler crash report, the two
    // invalid-PORT warnings in main) — process-boundary operational
    // logging, not debug traces. Shrink-only from here.
    // 32→34 (2026-08-20, measured): StampCensus's [stamp] report lines — the
    // stamp-discipline census instrument (counting family, same as the
    // [tol]/[ord] prints); both retire when the census flips to the
    // failing invariant at zero.
    // 30 -> 31 (2026-11-30, step 9's S0, the PR #141 audit's finding 9: the guard scans core/src/edge_harness again, and
    // the one print there, CompiledPureHostForms.withinUlps's "[tol]" line, counts again; slice 1 had lowered the ceiling
    // by the four prints that left the scan, three of which were deleted since)
    // 31 -> 32 (2026-11-30, the audit of step 9's S11, S3: the server's query log says once on the standard error that a
    // write failed and the log stopped, never failing a query -- process-boundary operational output, as the server's
    // invalid-PORT warning is; counted over the system's sources)
    private static final int STDERR_PRINTS = 32;   // 34 -> 30 (2026-11-26, the edition program's step 9, slice 1, by the orchestrator's word: set to the measurement, a ceiling with slack hides the next growth -- the count was 31 before this slice, and one print left core/src/main with CompiledPureHostForms, moved to the edge's test harness)  // E4 census instrument removed at program close (was 33); re-pinned 2026-08-16 F1.2: harness left src/main (was 43)
    // 111: ObjectRefs' extraction-plumbing recognizers (raw-AST harness
    // vocabulary — generateObjectReferences/decodePkMaps idioms match
    // engine test spellings structurally; reviewed)
    private static final int STRING_DISPATCH_SITES = 87;   // re-pinned 2026-08-16 F1.2: harness left src/main (was 111)

    @Test
    void noNewDebugEnvFlags() throws IOException {
        Set<String> found = new TreeSet<>();
        Pattern p = Pattern.compile("System\\.getenv\\(\"([A-Z_]+)\"\\)");
        for (Path f : mainSources()) {
            Matcher m = p.matcher(Files.readString(f));
            while (m.find()) {
                found.add(m.group(1));
            }
        }
        Set<String> extra = new TreeSet<>(found);
        extra.removeAll(ENV_FLAGS);
        assertTrue(extra.isEmpty(),
                "new debug env flag(s) " + extra + " — extend the Trace"
                + " switchboard instead of adding ad-hoc getenv reads");
    }

    @Test
    void stderrPrintsOnlyShrink() throws IOException {
        int n = countAcrossSources(Pattern.compile("System\\.err\\.println"));
        assertTrue(n <= STDERR_PRINTS,
                "System.err.println sites grew to " + n + " (frozen at "
                + STDERR_PRINTS + ") — route new output through the trace"
                + " facility");
    }

    /** Function-name string dispatch silently ignores unknown spellings —
     * the sealed-CoreFn conversion retires this pattern; until then it
     * may only shrink. */
    @Test
    void stringDispatchOnlyShrinks() throws IOException {
        int n = countAcrossSources(Pattern.compile(
                "(function\\(\\)|simpleName\\(|\\.name\\(\\))\\.equals\\(\""));
        assertTrue(n <= STRING_DISPATCH_SITES,
                "string-compared function-name dispatch grew to " + n
                + " (frozen at " + STRING_DISPATCH_SITES + ") — new"
                + " vocabulary belongs in typed dispatch");
    }

    private static int countAcrossSources(Pattern p) throws IOException {
        int n = 0;
        for (Path f : mainSources()) {
            Matcher m = p.matcher(Files.readString(f));
            while (m.find()) {
                n++;
            }
        }
        return n;
    }

    private static java.util.List<Path> mainSources() throws IOException {
        // core's main sources: src/main/java and the DuckDB-only src/main/duckdb (Bazel workplan P3-27, CT-N10)
        String root = "core/src/main/java";
        try (Stream<Path> s = SourceFiles.underWithMoved(root, "core/src/main/duckdb",
                // the test machinery's main sources outside core/src/main are scanned too (2026-11-30, step 9's S0,
                // the PR #141 audit's finding 9: a file that moves out of core/src/main stays under this guard)
                "core/src/edge_harness/java").stream()) {
            java.util.List<Path> out = s
                    .filter(f -> f.toString().endsWith(".java")).toList();
            GuardCoverage.assertFloor(/* 499->498: HostEval DELETED, Phase 1 batch 2 */ "ObservabilityGuardrailTest",
                    out.size(), 498);
            return out;
        }
    }
}
