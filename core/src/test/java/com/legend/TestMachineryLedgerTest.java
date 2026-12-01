// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE TEST CODE IN THE CORE, COUNTED UNTIL IT IS ZERO (step 9; the user, 2026-11-28: "I really want all the test code
 * completely out of the core including all the referee work so people can start working on core"). The plan is
 * {@code docs/records/step-9-PLAN-2026-11-28.md}; its section 3 defines each count and its finish, section 1 says why
 * each file is on its list.
 *
 * <p>Each count is EXACT, so the number in this file is always the true one:
 * <ul>
 *   <li>a FILE count goes DOWN in the change that lowers it, and UP only on the user's own word, quoted beside it
 *       (the same rule as {@code OneEqualityLedgerTest});</li>
 *   <li>a LINE count is re-pinned in the change that moves it, with a dated note naming the task (the rule of
 *       {@code JavaEvalLedgerTest.EVICT_SIZE}): test code is edited by other work, and its size is reported here so
 *       that growth is seen, not refused.</li>
 * </ul>
 *
 * <p>A file that leaves the core is COUNTED WHERE IT LANDS (the holistic audit of PR #141, its finding 9,
 * 2026-11-30: step 9's slice 1 moved 15 files out of {@code core/src/main} and four guards stopped seeing them).
 * "Out of {@code core/src/main}" and "deleted" are two numbers here, never one.
 */
@Tag("guardrail")
class TestMachineryLedgerTest {

    private static final String MAIN = "core/src/main/java/com/legend/";

    /** Count 1: the test runner's own packages and its two doors (plan section 1.2): plans, runs and judges a Pure test
     *  body. Finish: 0 in {@code core/src/main} (slice S5 moves them to {@code test-runner/}). */
    // + testdoor and probe (2026-11-30, the audit of step 9's S11, S6): the test runner's two packages since S11 (the
    // test body's door left the root for testdoor; the probes went with S5), so a file that comes back is counted too
    private static final List<String> RUNNER_PACKAGES = List.of("testplan", "testexec", "testexecutionplan", "test",
            "testdoor", "probe");
    private static final List<String> RUNNER_DOORS = List.of("TestExecution.java", "ExecuteOptions.java");
    // 95 -> 94 (2026-11-30, step 9's S3): testplan/PlanStyleFacets moved to the edge's own package, so the shipped edge
    // reaches no test-planner class
    // 94 -> 0 files, 23,206 -> 0 lines (2026-11-30, step 9's S5): the four packages and the two doors moved to
    // test-runner/src/main/java (tools/step9/move.py, a rename: no line inside a moved file changed). The names stay
    // listed, so a file that comes back to the core's folder is counted
    private static final int RUNNER_FILES = 0;
    // 23,255 -> 23,259 (2026-11-30, step 9's S1): testexecutionplan/Failures reads the generator's two refusals by the
    // core's marker (error/RecordedAsAFailedAssert), where the generator implemented the test plan's Failure.Kinded
    // 23,259 -> 23,267 (2026-11-30, step 9's S8): the test runner's own statement labels, BODY and LET, declared in
    // testexec/TestRun where exec's closed enum named them; and its effect steps marked as the body's there
    // 23,267 -> 23,206 (2026-11-30, step 9's S3): PlanStyleFacets' 71 lines left with it; testexec/NoEdgeRun gained a
    // with(forms) for the third audience, a legend-engine project's own tests (+10, the compatibility host forms handed
    // in, never named)
    private static final int RUNNER_LINES = 0;

    /** Count 2: whole files inside the core's own packages that only the test runner or a harness reaches (plan
     *  section 1.3, less the three that stay; measured by bytecode in
     *  {@code docs/records/step-9-homework/rebaseline-8a2c6641e/}). Finish: 0 (slices S5, S10). */
    private static final List<String> TEST_ONLY_IN_CORE = List.of();
            // (planner/PlanningObserver.java, 55 lines: the server's query log installs one, server.QueryLog with
            // --query-log FILE, step 9's S11, 2026-11-30, the user: "for Observer what is the cheapest useful thing we
            // can do to use it in product" -- a product hook with a product user, no longer test-only; the lean-SQL
            // capture installs the same class)
            // (result/Collector.java, 75 lines: moved to the test runner, testexec/Collector, by step 9's S11,
            // 2026-11-30, the user: "Option A for Collector - yes" -- exec's walker streams a read step's rows to the
            // writer its caller hands it, and holding a whole answer is the test runner's; moved, not deleted)
    // 20 -> 19 files, 4,220 -> 4,187 lines (2026-11-30, step 9's null-cell deletion, plan section 0d.4): the test-only
    // node TypedNullCell deleted, its maker writing a String literal of the marker it lowered to
    // 19 -> 17 files, 4,187 -> 3,984 lines (2026-11-30, step 9's S9): planner/ConnectionLets (106) and
    // planner/ProgramFacts (97) moved to the test planner (testplan/), moved, not deleted; the compiler's effect door
    // asks the effect scan itself
    // 17 -> 16 files, 3,984 -> 3,854 lines (2026-11-30, step 9, S8's deferral): diagnostics/VerdictCensus (130) moved
    // to the test plan's library (testexecutionplan/), which both halves of the test runner stand on: moved, not deleted
    // 16 -> 12 files, 3,854 -> 3,584 lines (2026-11-30, step 9's S9): compiler/spec's SeededStores (102), AssertLift
    // (57), RelationCountAsserts (56) and VerdictRoutes (55), read by the test planner alone, moved to testplan/ --
    // moved, not deleted
    // 12 -> 13 files, 3,584 -> 3,641 lines (2026-11-30, step 9's audit of S6 to S10, its finding 1): AssertLift (57)
    // went back to compiler/spec -- it makes typed nodes (a TypedLet, a TypedCBoolean), which only the compiler's
    // layers may (invariant 7, ArchitectureTest.typedNodesAreMintedOnlyByCompilerLayers); it leaves with S10's typing
    // 13 -> 12 files, 3,641 -> 3,366 lines (2026-11-30, step 9's S10): lowering/HostSideBatch (275), the host judge's
    // side batch, read by the test planner alone (testplan/HostSideBatching), moved to testplan/ -- moved, not deleted;
    // the lowering's SideOrdinal opened its ordinal column and defined() to it
    // 12 -> 9 files, 3,366 -> 2,279 lines (2026-11-30, step 9's S10, a RECLASSIFICATION by the user's ruling, not a move:
    // "asserts are a product feature, run by the test runner" -- AGENTS.md's tenet of that name, "Yes love it" -- and the
    // typed condition an assert means is a product entry, part of the core's contract with the test runner, the plan's
    // D7, "I think this matches"): compiler/spec/AssertConditions (VerdictQueries until the ruling, 900), AssertMessages
    // (130) and AssertLift (57) are the compiler's definition of a platform function, not test machinery
    // 9 -> 8 files, 2,279 -> 2,082 lines (2026-11-30, step 9's S10): compiler/spec/LineageTreeLines (197), legend-engine's
    // lineage-tree golden canon, moved to the compatibility door (compat/LineageTreeLines, applied by
    // UpstreamTestBodies.admitted to the body before the test planner reads it) -- moved, not deleted
    // 8 -> 6 files, 2,082 -> 1,779 lines (2026-11-30, step 9's S10): lowering/CanonRider (191) and sql/JsonKeyOrder (66)
    // moved to the test planner with planner/SidePlanner's canon wrap (testplan/SideWrap; SidePlanner 161 -> 115) -- the
    // product's side planning entry (staged, over, overSides) stays and takes no rider; moved, not deleted
    // 6 -> 5 files, 1,779 -> 655 lines (2026-11-30, step 9's S10): lowering/VerdictSql (1,124), the database judge's
    // verdict statements, moved to the test planner (testplan/VerdictSql) with SideEqualities.perElement, its one
    // reader; its frame helper classExtentRows went to the frame's own planner (FramePlanner) -- moved, not deleted
    // 5 -> 4 files, 655 -> 540 lines (2026-11-30, step 9's S10, a RECLASSIFICATION by the same ruling as above, not a
    // move): planner/SidePlanner (115) is the product's entry an assert's sides and condition are planned through
    // (staged, over, overSides) -- the typed condition's lowering, the core's contract with the test runner; its canon
    // wrap, rider and JSON key order left with the moves above, and its judge's flag (hostSide) with this one
    // 4 -> 3 files, 540 -> 388 lines (2026-11-30, step 9's S10): sql/ScanOrder (152), the assert boundary's scan-order
    // key, read by the test planner (CanonWrapSql, JudgePlans) and the compatibility harness's StableScanOrder alone,
    // moved to testplan/ -- moved, not deleted (the user, the same day: step 9 owns the files it moves and lands before
    // step 8's part B, which merges it)
    // 3 -> 2 files, 388 -> 130 lines (2026-11-30, step 9's S10): probe/Shadow (258), the decision probe the test lanes
    // bind (its binding, a test resource), moved to the test runner (//test-runner:probe) with its binding -- moved,
    // not deleted. What is left is the two the user ruled or rules: PlanningObserver (ruled to stay: the product calls
    // it, only a test installs one) and Collector (the user's call)
    // 2 -> 1 files, 130 -> 55 lines (2026-11-30, step 9's S11): result/Collector (75) moved to the test runner, its
    // walker's use replaced by a writer the caller hands exec -- moved, not deleted
    // 1 -> 0 files, 55 -> 0 lines (2026-11-30, step 9's S11): planner/PlanningObserver has a product user, the
    // server's query log -- reclassified by its use, not moved. Count 2 is at its finish
    private static final int TEST_ONLY_FILES = 0;
    private static final int TEST_ONLY_LINES = 0;

    /** Count 3: the compatibility edge's classes that exist for running tests (plan section 1.4): the SQL-text
     *  assert's arm, the corpus's two dialect hooks, the test-body door. The edge itself stays in the core (decision
     *  D10); these leave it, to {@code compatibility/test-harness} or {@code compatibility/test-runner} (D12). Finish:
     *  0 (slices S2, S3). AT ZERO since S3 (2026-11-30): the list is the names that left, and none may come back; the
     *  shipped edge's library names no library of the test runner (count 6, tools/deps/CoreLayeringTest). */
    private static final List<String> EDGE_TEST_FACING = List.of(
            "SqlTextVerdicts.java", "SqlTextReferee.java", "Appeal.java", "EdgeEngineTestText.java",
            "ReplayGates.java", "NotAConstant.java", "EngineTextJudgment.java", "UpstreamTestBodies.java",
            "UpstreamPrints.java", "EngineSubstitutes.java", "StableScanOrder.java", "RawSqlBoundary.java",
            "PrintedSides.java");
    // 4,429 -> 4,428 (2026-11-30, step 9's null-cell deletion): UpstreamTestBodies' arm for the deleted node
    // 12 -> 10 files, 4,428 -> 3,609 lines (2026-11-30, step 9's S2, the slice-2 commits of 2026-11-26 re-based): the
    // corpus's two dialect hooks, StableScanOrder and RawSqlBoundary, left for the harness -- counted there (count 4)
    // 10 -> 0 files, 3,609 -> 0 lines (2026-11-30, step 9's S3): the SQL-text assert's arm (seven) and the test-body
    // door (three) left for the harness -- counted there (count 4). PrintedSides, which step 8's part A added to the
    // shipped edge on 2026-11-30 after this list was written (the printed sides of a test body's asserts; it implements
    // the test plan's Extension), left with them and is named here so it cannot come back
    private static final int EDGE_TEST_FACING_FILES = 0;
    private static final int EDGE_TEST_FACING_LINES = 0;

    /** Count 4: harness and referee code under {@code core/} but outside {@code core/src/main}: the edge's harness
     *  (slice 1's move, 2026-11-26) and the referee's database in core's test tree. Out of the shipped jars already,
     *  still in the core's folder. Finish: 0 (slice S5 moves them to {@code compatibility/}). */
    private static final List<String> HARNESS_DIRS = List.of("core/src/edge_harness/java/com/legend/edge");
    // (testbackend/EngineH2Referee and RefereeBackend, the referee's database in core's test backends: moved to
    // compatibility/test-harness/src/test with step 9's S7, 2026-11-30; their rows deleted, as present() asks)
    private static final List<String> REFEREE_IN_CORE_TESTS = List.of();
    // 17 -> 20 files, 2,835 -> 3,744 lines (2026-11-30, step 9's S2): StableScanOrder and RawSqlBoundary arrived from
    // count 3 (moved, not added), and HarnessText (88 lines), the harness's own styles over the edge's dialects, which
    // slice 2 wrote (audited 2026-11-26, 0 blockers) and the plan's S2 names, in the order the user agreed on
    // 2026-11-30 ("I think we should get started")
    // 20 -> 32 files, 3,744 -> 7,693 lines (2026-11-30, step 9's S3): from count 3, the SQL-text assert's arm and the
    // test-body door (ten files, 3,609 lines: moved, not added); PrintedSides (298), in the shipped edge since step 8's
    // part A and counted from here; EngineProjectAudience (38), the third audience -- a legend-engine project's own
    // tests, product code by the user's ruling D12 ("Yes running engine user tests is product"), here beside the door it
    // reads until S5 gives both compatibility/test-runner, as the plan's S3 says; HarnessText 4 lines (the arm it hands
    // the edge's styles). S5 takes the count to zero
    // 32 -> 2 files, 7,693 -> 197 lines (2026-11-30, step 9's S5): core/src/edge_harness moved whole to compatibility/
    // (tools/step9/move.py, a rename): legend-engine projects' own tests to compatibility/test-runner, the tests' harness
    // to compatibility/test-harness. What is left is the referee's database in core's test backends (EngineH2Referee,
    // RefereeBackend), which the backends' list names (TestBackends.referee()), so it moves with S7's referee hooks,
    // not by a rename
    // 2 -> 0 files, 197 -> 0 lines (2026-11-30, step 9's S7): the referee's database left the core's test backends for
    // compatibility/test-harness/src/test (//compatibility/test-harness:referee_backend, RefereeBackend.instance()
    // where TestBackends.referee() was): moved, not deleted. Count 4 is at its finish
    private static final int HARNESS_FILES = 0;
    private static final int HARNESS_LINES = 0;

    @Test
    void theTestRunnerInTheCoreOnlyShrinks() throws IOException {
        List<Path> files = new ArrayList<>();
        for (String pkg : RUNNER_PACKAGES) {
            files.addAll(java(SourceFiles.under(MAIN + pkg)));
        }
        for (String door : RUNNER_DOORS) {
            if (SourceFiles.has(MAIN + door)) {   // gone since S5; a door back in the core's folder is counted
                files.add(SourceFiles.file(MAIN + door));
            }
        }
        holds("count 1, the test runner's packages and doors in core/src/main", files, RUNNER_FILES, RUNNER_LINES);
    }

    @Test
    void theTestOnlyFilesInTheCoresPackagesOnlyShrink() throws IOException {
        holds("count 2, the test-only files in the core's packages", present(MAIN, TEST_ONLY_IN_CORE),
                TEST_ONLY_FILES, TEST_ONLY_LINES);
    }

    @Test
    void theEdgesTestFacingClassesOnlyShrink() throws IOException {
        List<Path> back = new ArrayList<>();
        for (String n : EDGE_TEST_FACING) {
            if (SourceFiles.has(MAIN + "edge/" + n)) {
                back.add(SourceFiles.file(MAIN + "edge/" + n));
            }
        }
        holds("count 3, the edge's test-facing classes", back, EDGE_TEST_FACING_FILES, EDGE_TEST_FACING_LINES);
    }

    @Test
    void theHarnessUnderTheCoresFolderOnlyShrinks() throws IOException {
        List<Path> files = new ArrayList<>();
        for (String dir : HARNESS_DIRS) {
            files.addAll(java(SourceFiles.under(dir)));
        }
        files.addAll(present("", REFEREE_IN_CORE_TESTS));
        holds("count 4, the harness and the referee under core/ outside core/src/main", files, HARNESS_FILES,
                HARNESS_LINES);
    }

    /** {@code names} under {@code dir} that exist: a listed file that is gone is a row to delete, said so. */
    private static List<Path> present(String dir, List<String> names) {
        List<Path> out = new ArrayList<>();
        List<String> gone = new ArrayList<>();
        for (String n : names) {
            if (SourceFiles.has(dir + n)) {
                out.add(SourceFiles.file(dir + n));
            } else {
                gone.add(dir + n);
            }
        }
        assertTrue(gone.isEmpty(), "listed and gone: " + gone + " -- if it moved, list it where it landed (a file"
                + " that leaves the core is counted where it lands); if it was deleted, delete its row and lower the"
                + " count in this change");
        return out;
    }

    private static List<Path> java(List<Path> files) {
        return files.stream().filter(p -> p.toString().endsWith(".java")).toList();
    }

    private static void holds(String what, List<Path> files, int pinnedFiles, int pinnedLines) throws IOException {
        long lines = 0;
        for (Path p : files) {
            lines += Files.readAllLines(p).size();
        }
        assertEquals(pinnedFiles, files.size(), what + ": " + files.size() + " files, pinned at " + pinnedFiles
                + ". Fewer: lower the pin in this change. More: test code came INTO the core, which needs the user's"
                + " own word, quoted beside the pin (docs/records/step-9-PLAN-2026-11-28.md, section 3)");
        assertEquals(pinnedLines, lines, what + ": " + lines + " lines, pinned at " + pinnedLines
                + ". Re-pin in this change with a dated note naming the task; a file that moved out of the core"
                + " is counted where it landed");
    }
}
