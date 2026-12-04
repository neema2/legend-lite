// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;

/**
 * A BODY'S HEARING AT THE COMPATIBILITY EDGE (census C2, 2026-11-17; P1.2, docs/GOALS_OF_RECORD_2026_11_07.md, G4 and
 * G5): opened for one run of a body's plan, asked at a verdict step to judge an assert a compatibility door handed its
 * edge, from the step's typed sides ({@link #judged}), to print a side a door took a print off ({@link #printed}), and to
 * word a caught error ({@link #caught}). Its reports go to the caller's listener, as they happen.
 *
 * <p>An SQL-text assert is decided at its verdict, in the run (the one-seam program's build 1, 2026-12-04): its rows were
 * planned with the body and read at the step; the referee replays the golden beside them. Until then a failed text was
 * HELD here, the caller's reports kept back, and the held appeals decided after the run as plans of their own on the
 * body's sessions.
 */
final class Appeals implements com.legend.testexec.EdgeHearing {

    private final @Nullable AssertListener listener;
    /** The referee that replays a golden, or none. */
    private final @Nullable SqlReplayReferee referee;

    /** A hearing for one run, its reports to {@code listener}, its goldens replayed by {@code referee}. */
    Appeals(@Nullable AssertListener listener, @Nullable SqlReplayReferee referee) {
        this.listener = listener;
        this.referee = referee;
    }

    // the edge's one printer over the side's own typed rows (the print rule, 2026-11-28), by what the plan states the
    // side answers

    @Override
    public com.legend.testexecutionplan.PrintedAnswer printed(com.legend.testexecutionplan.Extension print,
            TestPlan.Side.Printed.Answers answers, boolean oneValue, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        return PrintedSides.answer(print, answers, oneValue, columns, rows);
    }

    /** An assert a door handed its edge, judged at its verdict over its typed sides: the SQL-text assert the corpus's
     *  door recognised ({@link SqlTextAtTheDoor}), the edge's only judged comparison. */
    @Override
    public TypedSide judged(com.legend.testexecutionplan.HostJudgment.EdgeJudged j, List<TypedSide> sides) {
        if (j.judgment() instanceof SqlTextAtTheDoor.Judged d) {
            return SqlTextAtTheDoor.judged(d, j, sides, referee, listener);
        }
        throw new IllegalStateException("an edge-judged comparison whose record is no door's: "
                + j.judgment().getClass().getName());
    }

    // (join, the agreement judge's database half's second hearing of an appeal, A1 of 2026-11-08: deleted with the
    // database judge's appeal path, A4 of the compatibility program, stage A ratified by the user 2026-11-19)

    /** legend-pure's words of a caught error (K10 of the edge audit, 2026-11-18): a raise of a planned site worded from
     *  its site's record, after the run (stage B's B1, 2026-11-20); any other error its own message -- the edge's one
     *  wording of an error, the pure/v1 routes' too ({@code PureMessages.compile}; the hearing's own since the
     *  one-edition program's L7, C29b, 2026-12-03: until then asked of {@code CompiledPureHostForms}). */
    @Override
    public String caught(RuntimeException error) {
        return com.legend.edge.PureMessages.compile(error);
    }

    // (hold, writing, decide, afterFailure, the kept reports and the keeping listener, the Decider and the edge's reader
    // of a held appeal's sides after the run: deleted with the hold, the one-seam program's build 1, 2026-12-04)
}
