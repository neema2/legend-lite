// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.base.Nullable;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;
import java.util.Map;

/**
 * A BODY'S APPEALS, DECIDED AT THEIR VERDICTS (SPIKE D5, 2026-12-03, throwaway; until then held and decided after the
 * run, P1.2 of 2026-11-07): an engine-text comparison that fails under the compatibility rules is appealed where its
 * assert is judged, in the run and in body order -- its rows the verdict's own on-demand sides
 * ({@code HostJudgment.EdgeJudged#demand}), read by the run on request, the referee replaying the golden on its own
 * copy, the verdict immediate. Nothing is held, no report is kept back, the edge reads nothing of its own.
 */
final class Appeals implements com.legend.testexec.EdgeHearing {

    /** The caller's listener: the appeals' reports (a decline, the referee's outcome) go to it as they are made. */
    private final @Nullable AssertListener listener;

    /** The plan's appeals by number (its own data, step 8b) and the referee that replays a golden, or none. */
    private final Map<Integer, Appeal> planned;
    private final @Nullable SqlReplayReferee referee;

    /** {@code plan}'s appeals heard for one run, its reports to {@code listener}, decided by {@code referee}. A plan
     *  naming an appeal it does not carry is refused before anything runs (PlannedAppeals.requireCarried). */
    Appeals(TestPlan plan, @Nullable AssertListener listener, @Nullable SqlReplayReferee referee) {
        PlannedAppeals.requireCarried(plan);
        this.planned = PlannedAppeals.byNumber(plan);
        this.referee = referee;
        this.listener = listener;
    }

    /** The listener the appeals report to: the caller's. */
    @Nullable AssertListener listener() {
        return listener;
    }

    // the edge's one printer over the side's own typed rows (the print rule, 2026-11-28), by what the plan states the
    // side answers

    @Override
    public String printedText(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return PrintedSides.text(print, columns, rows);
    }

    @Override
    public List<String> printedLines(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return PrintedSides.lines(print, columns, rows);
    }

    @Override
    public long printedInteger(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return PrintedSides.integer(print, columns, rows);
    }

    @Override
    public boolean printedBoolean(com.legend.testexecutionplan.Extension print,
            List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return PrintedSides.truth(print, columns, rows);
    }

    @Override
    public TypedSide judged(com.legend.testexecutionplan.HostJudgment.EdgeJudged j, List<TypedSide> sides,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        if (j.judgment() instanceof SqlTextAtTheDoor.Judged d) {
            // SPIKE E: an assert the door recognised, its record the door's, its demand's facts the planner's
            return SqlTextAtTheDoor.judged(d, j, sides, this, demanded);
        }
        return SqlTextRuns.judge((EngineTextJudgment) j.judgment(), j.appeal(), sides, this, j.demand(), demanded);
    }

    /** SPIKE E (E2): a door's assert whose rows could not be planned, handed over as a value: the rows-underivable
     *  decline, the text the contract, in the arm's words. */
    TypedSide underivableAtTheDoor(String name, com.legend.testexecutionplan.HostJudgment.DemandRead rows,
            boolean textEqual, String golden, String ours) {
        if (rows.failure() != null) {
            RuntimeException e = com.legend.testexecutionplan.Failures.raised(rows.failure());
            return SqlTextRuns.underivableAt(listener, name, e.getClass().getSimpleName(),
                    com.legend.edge.PureMessages.compile(e), textEqual, golden, ours);
        }
        return SqlTextRuns.underivableAt(listener, name, String.valueOf(rows.unlistedClass()), rows.unlistedMessage(),
                textEqual, golden, ours);
    }

    /** SPIKE E4 (a): a door's assert under a written dialect the reference cannot replay: the arm's foreign-dialect
     *  decline reported, the text the contract, in the arm's words. */
    TypedSide contractAtTheDoor(String name, String dialect, boolean textEqual, String golden, String ours) {
        SqlTextRuns.declinedAt(listener, name, "foreign-dialect:" + dialect);
        return textEqual ? com.legend.testexecutionplan.Verdicts.ok()
                : SqlTextReferee.fail(name + " (sql-text, " + dialect + " — text is the contract): expected " + golden
                        + ", got " + ours);
    }

    /** SPIKE E: an SQL-text assert the door recognised, decided at its verdict over its typed sides: the rows always
     *  decide (the user's ruling of 2026-12-04). */
    TypedSide decidedAtTheDoor(Appeal a, String golden, String ours, boolean textEqual, TypedSide rows,
            @Nullable TypedSide population) {
        return SqlTextRuns.rowsLegOver(a, golden, ours, textEqual, referee, listener, rows, population);
    }

    /** The appeal numbered {@code number} heard over the failed text of {@code name}, decided now, at its verdict: its
     *  rows the verdict's own on-demand sides ({@code demand}), read by the run on request ({@code demanded}), the
     *  referee called once, its reports to the caller's listener, its failure the assert's at its step. */
    TypedSide decided(String name, int number, String golden, String ours, boolean textEqual,
            List<TestPlan.Side> demand, java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        return SqlTextRuns.decideAppeal(PlannedAppeals.of(planned, number), golden, ours, textEqual, referee, listener,
                demand, demanded);
    }

    /** legend-pure's words of a caught error (K10 of the edge audit, 2026-11-18): a raise of a planned site worded from
     *  its site's record (stage B's B1, 2026-11-20); any other error its own message -- the edge's one wording of an
     *  error, the pure/v1 routes' too ({@code PureMessages.compile}; the hearing's own since the one-edition program's
     *  L7, C29b, 2026-12-03: until then asked of {@code CompiledPureHostForms}). */
    @Override
    public String caught(RuntimeException error) {
        return com.legend.edge.PureMessages.compile(error);
    }

    // (SPIKE D5 deleted: the held appeals, the reports kept back and their keeping listener, hold, decide,
    // afterFailure, the write marks and the edge's own SideReader -- nothing is decided after the run)
}
