// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.exec.Sessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;
import java.util.function.Function;

/**
 * ONE RUN'S HEARING OF ITS COMPATIBILITY APPEALS (census C2, the orchestrator's P2 of 2026-11-17): opened by an
 * {@link EdgeRun} for one run of a plan, told what the run's judges hear and asked, after the run, to decide what it
 * held. A ruled hook (HookRulingTest): signatures only; the edge implements it, the product's {@link NoEdgeRun}
 * refusing an edge-judged comparison and an appeal by name.
 */
public interface EdgeHearing {

    /** The listener the run's judges tell: the caller's, its reports kept back while an appeal is held. */
    @Nullable AssertListener listener();

    /** The edge's comparison {@code j} judged at its verdict step over its two {@code sides}, under {@code rules}
     *  ({@code messaged}: its assert carries a caller's message): equal holds, else the appeal heard (census C3,
     *  2026-11-17: its facts the edge's own record). */
    TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides, boolean messaged, SideReader reader,
            Function<ExecutionPlan.Target, Sessions.Session> sessions);
    // SPIKE D (2026-12-03, throwaway): {@code reader}, the run's own reader -- the sides the comparison declares on
    // demand (EdgeJudged.demand) read through it at the step; {@code sessions}, the run's sessions by target, which a
    // decision at the step replays a golden beside

    // (rowAppealed, the database judge's failed row's appeal heard: deleted with the database judge's appeal path,
    // A4 of the compatibility program, stage A ratified by the user 2026-11-19)

    // (raisedWords, legend-pure's words of a planned site looked up in the plan's records (K10b): deleted 2026-11-20
    // with stage B's B1 -- the edge's words of a raise read its site's record, EdgeHearing#caught)

    // (json, how the run's host judge read a JSON text, census C1, 2026-11-17: deleted 2026-11-24, B3 step 2 of the
    // compatibility program -- the judge reads strict JSON on every route, and the two goldens json-simple read past are
    // cleaned at the edge's test-body door before planning, compat.UpstreamTestBodies, register S144)

    // (renderedTexts, whether a rendered text that differs from its golden is held, census C1, 2026-11-17: deleted
    // 2026-11-24, B3 step 2b of the compatibility program -- a printed side is read before the body and printed by the
    // edge's printer, legend-pure's text exactly, and an unordered printed table compared as an explicit
    // assertSameElements of its lines, compat.UpstreamPrints; the two texts are the verdict on every route, S131 and
    // S132's tolerant comparison gone)

    // A SIDE A DOOR TOOK A PRINT OFF, PRINTED (AGENTS.md, "the print rule"; the user, 2026-11-28: "get typed results
    // back to the host java judge that would then print all the presentation stuff in java"): what upstream prints
    // for the side's typed rows -- its columns with their types, its rows of typed values -- by the edge's own typed
    // record of which print it was and which string functions followed (TestPlan.Side.Printed's print: the plan's
    // extension point, the edge's record; until 2026-11-30 a text note, the user: "Have to fix this properly in A").
    // One member per answer, the one the plan states for the side (TestPlan.Side.Printed.Answers), so each is typed in
    // and out (the user, 2026-11-29, of this hook: "okay makes sense at least make it all strongly typed both ways in
    // and out"). The edge prints; it compares nothing. The product's hearing refuses each by name.

    /** The side's text. */
    String printedText(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows);

    /** The side's text as its lines, or the pieces a final {@code split} cuts it into. */
    List<String> printedLines(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows);

    /** The Integer the string functions after the print answer over the side's text (a length, an index). */
    long printedInteger(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows);

    /** The Boolean the string functions after the print answer over the side's text. */
    boolean printedBoolean(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows);

    /** The message an assertError matches a caught {@code error} by (K10 of the edge audit, the orchestrator's ruling
     *  (A) of 2026-11-17): lite's runs, the error's own message; the edge's, legend-pure's words of it (a raise of a
     *  planned site worded from its record after the run, stage B's B1, 2026-11-20). An error's words, never an
     *  assert's failure: those are one catalog's on every route. The hearing's own since the one-edition program's L7,
     *  C29b, 2026-12-03: until then asked of a hook type of its own, {@code HostForms}, which held only this. */
    String caught(RuntimeException error);

    /** A step of the body that writes is about to run. */
    void writing();

    /** The held appeals decided after the run, reading on {@code session}, {@code systemSessions} and the run's
     *  {@code sessions} by target. */
    void decide(Sessions.Session session, com.legend.exec.SystemDatabase.Leases systemSessions,
            Function<ExecutionPlan.Target, Sessions.Session> sessions);

    /** The held appeals of a run that failed with {@code runFailed}: the error the body raises. */
    RuntimeException afterFailure(RuntimeException runFailed, Sessions.Session session,
            com.legend.exec.SystemDatabase.Leases systemSessions,
            Function<ExecutionPlan.Target, Sessions.Session> sessions);
}
