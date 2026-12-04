// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.Map;


/**
 * THE ERROR-SHAPE GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link ErrorShapeGuardrailTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemErrorShapeGuardrailTest extends ErrorShapeGuardrailTest {

    /** The test runner's and compatibility's rows of the core's {@code BROAD_CATCH_COUNTS} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> BROAD_CATCH_COUNTS = java.util.Map.ofEntries(
            // batch 7a (2026-09-11): the product's test runner — resolve,
            // type, setup and body failures each become the test's FAIL
            // result with the platform's whole message; the set of what
            // the platform may raise for a test body is the platform's
            // business, not the runner's (a narrowed list would silently
            // abort the run on the next kind); the harness carried these
            // same four before the extraction
            Map.entry("PureTestRunner.java", 4),
            // the service test-suite runner's four designed boundaries of 2026-09-16, in core/src/edge_harness since
            // 2026-11-26 (the edition program's step 9, slice 1). BACK (2026-11-30, step 9's S0, the PR #141 audit's
            // finding 9: the guard scans core/src/edge_harness again; slice 1's "GONE DOWN" removed the row when the
            // file left the scan, and a row moves with its file)
            Map.entry("ServiceTestRunner.java", 4),
            // SQLTEXT slice 3a (reviewed): the OUR-ROWS leg's designed
            // total catch — ANY failure executing the producer's query
            // (resolution, lowering, execution) becomes a COUNTED
            // text-verdict decline (charter §3.7: counted, visible,
            // never silent) and TEXT stays the contract; the verdict
            // is never swallowed, it degrades to the §4 policy
            // 1 -> 2 (2026-09-17): lookThrough — the platform's inliner fails a
            // helper it cannot splice (a call cycle, an un-typeable callee) with
            // its own walls; for the plan arm that is "no producer", the answer
            // it gave before the look-through existed, never a verdict
            // 2 -> 3 (2026-11-05, zero exemptions on the runtime wall): sideAhead -- an appeal's side planned with its
            // assert keeps ANY planning failure and raises it where the appeal reads the side, as the side's evaluation
            // there raised it (the rows leg's decline, or a fault); nothing judged at the catch
            // 3 -> 2 + 1 (2026-11-09, slice 5: the rows leg's read of our rows, decided after the run, is the test's
            // run's -- SqlTextRuns -- the planning's two catches stay here)
            // 2 -> 1 (2026-12-04, the one-seam program's build 1, a shrink: the old arm's sideAhead deleted with the arm --
            // a carried side's planning failure is handed over by the test planner's node planning, EdgeJudgedPlans,
            // below; lookThrough's stays, the door's shapes)
            Map.entry("SqlTextVerdicts.java", 1),
            // 2026-11-16 (W9's judge half, S2c, E-Java): the engine-text arm's recognition, product-side
            // (EngineTestText.reachesThroughHelpers): an un-inlinable helper is no producer, as the arm itself reads it
            // (the arm's own lookThrough, compat.SqlTextVerdicts, keeps its two)
            // moved 2026-11-17 with the hook's gates (census C4: reachesThroughHelpers's un-inlinable helper), from
            // testplan/EngineTestText.java to the edge's implementation
            // (EdgeEngineTestText.java, 1: deleted 2026-12-04 with the old arm, the one-seam program's build 1; a shrink)
            // the rows leg's read of our rows, decided after the run, in core/src/edge_harness since 2026-11-26 (the
            // edition program's step 9, slice 1). BACK (2026-11-30, step 9's S0, the PR #141 audit's finding 9: the
            // guard scans core/src/edge_harness again; slice 1's "GONE DOWN" removed the row when the file left the
            // scan, and a row moves with its file)
            // (SqlTextRuns.java, 1: the rows leg's read of our rows after the run, deleted 2026-12-04 with the hold, the
            // one-seam program's build 1 -- the rows are a side the run read at the verdict; a shrink)
            // (AgreementArm.java's 1 went: 2026-11-17, (b) of the orchestrator's order: the fused agreement path deleted; IsolatedRun's one, below, takes its place: net 0)
            // 2026-11-17 (isolated BOTH, the orchestrator's ruling): IsolatedRun.runAlone records how a judge's run
            // ENDED -- the failure is data compared with the other judge's -- then the host's failure is rethrown or
            // JudgesDisagree raised; nothing is swallowed (IsolatedRunTest pins each outcome). Net 0: the fused
            // path's deletion took AgreementArm's sentinel
            Map.entry("IsolatedRun.java", 1),
            // V2/V6 (OPEN_REGISTER, adjudicated 2026-08-22): the byte
            // verdict's DECLINE TUNNELS — prepCanon (lowering refusal)
            // and runCanon (render/execution refusal) each fall back to
            // the host lattice with the decline COUNTED (the decline
            // counter went with the byte channel, 2026-11-07), so neither
            // broad catch can become a silent rescue.
            // 2 -> 3 (2026-08-23 F10 v1): the canon-exec tunnel's
            // MIDDLE RUNG (drop the literal candidate, keep the bare
            // byte channel) catches the same designed-sentinel class as
            // its two siblings — a caught failure becomes a counted
            // decline, never a rescue (witness testRepeatStringNoString:
            // the BLOB wire under a STRING stamp).
            Map.entry("BodyDriver.java", 3),   // StatementExecutor.java until 2026-10-29 (track D)
            // (2026-11-01, the test-is-the-product plan's M6; its audit's S1, S2 and N2; R14's planned raise): an
            // assert program's asserts are planned BEFORE the program runs, so a failure the walk would raise at the
            // assert's turn -- the classification's, a side's planning, a let's handle registration, the frame
            // environment's, of whatever type -- is captured into a raise the sink throws at that turn, nothing
            // swallowed (HostAsserts: 4 sites; AssertVerdicts.planHost: 1); and the runner hands a host side's read
            // failure of any type to the program sink, which counts it as the walk counts it and returns the error
            // the runner then throws (PlanRunner.verdicts: 1)
            // 4 -> 6 (2026-11-03, the walker-deletion program): assertError planned as a verdict step -- its frame
            // environment's failure raised before the arm at its turn (the walk's), and its side's planning failure:
            // the error the arm takes is the judgment's answer, any other a wall raised at its turn, loud
            Map.entry("HostAsserts.java", 6),
            // 0 -> 1 (2026-11-07, the P1 milestone audit's 2): a body whose run FAILED with its compatibility appeals
            // held -- the catch always rethrows: the run's own failure, the first held appeal's failure (which
            // precedes it, the run's suppressed in it), or a named refusal where the failed run wrote (its rollback
            // undid what the appeals read). An Error (the wall's refusal) is not caught. Nothing swallowed
            // (the router's until slice 5, 2026-11-09: the run's entry, TestRunner, holds it since)
            Map.entry("TestRunner.java", 1),
            // M7 (2026-11-01): the database judge's planner -- AssertVerdicts.planDatabase records an arm's WALL as a
            // step raised at the root's turn (the walk discards the root and surfaces the wall after its flush;
            // nothing may run at planning, so the raise is planned, its exit counted there: 1 more); DatabaseAsserts
            // (4): its static pass leaves a body whose let or frame environment raises to the walk (2: the walk raises
            // at that turn, before anything is flushed -- the audit's F3, F4), leaves a gate that raises to the arm
            // (1: the arm raises the same at its turn), and its planning pass records the gate's raise as the root's
            // wall (1). Nothing swallowed
            // 2 -> 3 (2026-11-04, the assert bar): a caller's message the database judge cannot plan is no refusal of
            // the assert -- upstream evaluates the message only where the assert fails. Until item 3's S3 its planning
            // failure became the verdict's failure text (AssertMessages.unevaluated, deleted); since then (2026-11-21)
            // the catch plans the message's error as data on the verdict's root, RootLoop.Root#unplanned, raised in
            // place of the assert's failure where the root fails: the user's lazy rule. Nothing swallowed; the count
            // unchanged
            Map.entry("AssertVerdicts.java", 3),
            // NEW, RULED by the user 2026-12-04, "Hmm okay" (piece 1's batch 2, B1, B6, B7, said after "Sounds like we didn't build the referee correctly?"; the referee is one item of the list of record) (2026-12-04, the one-seam program's build 1): the node's carried side whose
            // PLANNING fails by an error of a class the plan's closed list names is handed to the edge as that
            // failure's record; any other error raises as itself (the build's audit, fix 6: no class name and message
            // carried as a value) -- the old arm's sideAhead catch in SqlTextVerdicts (above, -1), moved to the test
            // planner's generic plan of the node; nothing judged at the catch
            Map.entry("EdgeJudgedPlans.java", 1),
            // 0 -> 1 (2026-11-04, the assert bar): HostSides.planChecked -- a check whose sides fail to plan is
            // planned again without its caller's message where the message is what raised (planning its own sides
            // again raises theirs), the message's failure the judgment's raise where the assert fails
            // (HostJudgment.Messaged#unplanned). Nothing swallowed
            Map.entry("HostSides.java", 1),
            // 4 -> 6 (2026-11-02, the walker-deletion program: the agreement judge's database half, planEach): a let
            // the database half cannot build declines the asserts after it (the host half raises it at its place: a
            // planned raise), and an assert's frame environment, gate or arm that raises is planned as the arm's wall
            // at the root's place, as the planning pass records it. Nothing swallowed
            Map.entry("DatabaseAsserts.java", 6));

    private static final String MOVED = "moved from the core's ErrorShapeGuardrailTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> broadCatchCounts() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.broadCatchCounts());
        all.putAll(BROAD_CATCH_COUNTS);
        return all;
    }
}
