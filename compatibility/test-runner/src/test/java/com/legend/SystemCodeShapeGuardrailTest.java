// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.HashSet;
import java.util.Set;

/**
 * THE CODE-SHAPE GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link CodeShapeGuardrailTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemCodeShapeGuardrailTest extends CodeShapeGuardrailTest {

    /** The mutable fields of the test runner and of compatibility allowed, each with its reason ({@value #MOVED}). */
    private static final Set<String> MUTABLE_FIELD_ALLOWLIST = Set.of(
            // the collector's columns, its end and the execution the run named (2026-10-27 and 2026-11-12, the core's
            // rows until step 9's S11, 2026-11-30: the collector moved to the test runner, testexec/Collector) --
            // each scoped to one result's stream, the Json.awaitingFieldValue shape
            "Collector.columns", "Collector.ended", "Collector.execution",
            // (2026-11-11, the JSON pass: "DataSources.home", the one body's data: tables' home database, left with the
            // tables themselves -- a payload is its statement's own, bound or inline, and the rewrite holds no state)
            // The eight rows of the test machinery slice 1 moved to core/src/edge_harness (2026-11-26, the edition
            // program's step 9, slice 1): the service test runner's writer and execution, the appeals' three latches,
            // the TDS-objects writer's cursor. BACK (2026-11-30, step 9's S0, the PR #141 audit's finding 9: the
            // guard scans core/src/edge_harness again; slice 1's "GONE DOWN" removed the row when the file left the
            // scan, and a row moves with its file)
            // (ServiceTestRunner.execution: gone 2026-12-03, census C35 -- the execution is the answer's, result.Answer)
            "ServiceTestRunner.writer", "Appeals.deciding", "Appeals.wrote",
            "Appeals.wroteAfterHold", "TdsObjectsWriter.columns", "TdsObjectsWriter.toOne", "TdsObjectsWriter.rows",
            // 2026-11-10, the tenets audit (8): the referee's copy of a seed, written when an edge first asks, once
            // (CsvSeed.made until 2026-11-30: the copy moved to the test runner with step 9's S7)
            "RefereeCopy.made",
            "PureTestRunner.sessionConn", "PureTestRunner.sessionPkg",
            // (same date) A FRAME'S cursor, one instance per pass and never shared: the verdict batch's open root, the
            // canon rider's wrap and its decline, the lowerer's connection time zone and id minter (set at
            // configuration), the temporal frame's sweep column, the database parser's schema spans, the Cypher
            // translator's leading USE, a select item's taken name, a vector's lazily allocated nulls, the PURE v1
            // writer's first object, the walk's segment state (deleted at M10), a statement's own stamp in its
            // frames' recorder (frozen into its reads), the body router's opened answer sink (opened only to answer,
            // as the walk opens it)
            // 2026-11-17 (isolated BOTH and #28, the orchestrator's ruling): the batch's sentence frame (an unrolled
            // element's index, assertIsNot's rows), set and restored by scope while one body is planned
            "VerdictBatch.scope",
            "VerdictBatch.current", "CanonRider.wrap", "CanonRider.declined",   // (split from a line of the core's rows)
            // 2026-11-01, the test-is-the-product plan's M7: the planned batch's one-shot latch -- the flush counted
            // once, when its groups start to run (the walk's flush, or the program road's first row), never for a
            // batch planned and left for the walk -- since 2026-11-08 (the plan-as-data design's step 5) the latch of
            // one segment's run, RootLoops.Run, the planned batch being data
            "RootLoops.counted",
            // (RootLoops.rejected, a segment's run holding the database's rejection of one of its fused statements,
            // 2026-11-19: removed 2026-11-20, the user's "Yes remove mutable next" -- the rejection is handed to the
            // judging step as its argument, RootLoops.Run.judgeRejected; a down move)
            // (Appeals.deciding of 2026-11-07, P1.2, and Appeals.wrote, Appeals.wroteAfterHold of the P1 milestone
            // audit's 2: gone with their file to the edge's test harness, 2026-11-26, the edition program's step 9, slice 1)
            // 2026-11-08, the plan-as-data design's step 0: a body's verdict ids -- one counter per body, the last id
            // given; planning state, never read at run
            "VerdictIds.last",
            // 2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8): the open program's end, set once when the program ends (its reads refused after it), and the
            // test run's handing of the program's reader to the judges, once at the first callback
            "TestRun.reading",   // (split from a line of the core's rows)
            // 2026-11-08, the plan-as-data design's step 4: the body's engine-text appeals' last number given (planning
            // state, one per body; since step 8b planning's registry alone, never published for the run)
            "NumberedExtensions.last",   // (EngineTextAppeals.last renamed: census C2, 2026-11-17, the records by number, opaque)
            "TestRunner.opened",   // (split from a line of the core's rows)
            // (2026-11-01, the test-is-the-product plan's M6) the body router's last judged verdict: one moved body's
            // sink, one instance per run and never shared, set at each verdict step so a body ending on an assert
            // answers it (the walk's Segments.last beside it until the walk was deleted, 2026-11-06)
            "TestRunner.lastVerdict",
            // (2026-11-04, the assert bar) the body router's reader: the running program's, handed by the runner before
            // its first step and taken back when its session closes (PlanRunner.ProgramSink#reader) -- one moved body's
            // sink, one instance per run and never shared; a verdict's caller's message is read through it only where
            // the verdict fails
            "TestRunner.reader",
            // (2026-11-09, slice 5: the run sink is the test's run's, TestRunner's; its three fields above moved with it)
            // the run record (hole 6): how many messaged asserts are being judged -- one body's run, never shared, the
            // thread-local CallerMessage.DEPTH it replaced made explicit
            "BodyRun.messaged",
            // (ActivityComments.reserved left 2026-11-12, G10, the C checkpoint's follow-up: the reserved comment is
            // derived from a fixed name, a constant, never minted at planning)
            // the text collector's origin in force while an arm reads its texts (slice 5: the planning-time statement
            // mark made explicit on the collector the planning environment carries)
            "SqlTextVerdicts.originInForce",
            // the streamed answer's cardinality sink (com.legend.testexec.SideShapes.Cardinality, the doors, door 1, 2026-10-29): the rows
            // seen so far on their way to the writer, the same cursor shape, scoped to one answer's stream
            "SideShapes.rows");

    private static final String MOVED = "moved from the core's CodeShapeGuardrailTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    Set<String> mutableFieldAllowlist() {
        Set<String> all = new HashSet<>(super.mutableFieldAllowlist());
        all.addAll(MUTABLE_FIELD_ALLOWLIST);
        return all;
    }
}
