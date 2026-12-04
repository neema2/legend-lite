// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.base.Nullable;
import com.legend.error.NotImplementedException;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexec.EdgeHearing;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;

/**
 * THE RUN OF A LEGEND-ENGINE PROJECT'S OWN TESTS (defect F01 of the one-edition program's code census, 2026-12-02, fixed
 * in its L8; the user's ruling D12, 2026-11-28: "Yes running engine user tests is product"). Such a test's body is
 * admitted at legend-engine's door with each print that is an assert's argument taken off ({@link UpstreamPrints}: the
 * print rule), so its run prints that side at the edge, from the side's typed rows, with the edge's one printer per
 * format ({@link PrintedSides}), and the host judges it by the compatibility host forms ({@link CompiledPureHostForms}).
 * It judges no engine text: an edge-judged comparison is refused by name (the corpus's harness alone has a referee). Until this fix the project's tests ran with lite's run that
 * hears nothing ({@code testexec.NoEdgeRun}, with these host forms), whose hearing refused every printed side, so a
 * project test whose assert printed always failed.
 */
public enum ProjectRun implements com.legend.testexec.EdgeRun {
    INSTANCE;

    private static final String WHY = "a legend-engine project's own tests hear no appeal and judge no engine text"
            + " (compat.ProjectRun): the relational corpus's harness alone has a referee";

    @Override
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers) {
        // (a plan naming the edge's appeals by number refused here: deleted with the plans' appeals, the one-seam
        // program's build 1, 2026-12-04 -- an edge-judged comparison is refused at its verdict, below)
        // a plan the host judge planned, alone (tenet 5 of the six; the one-seam program's build C, 2026-12-04)
        HostJudgeAlone.required(plan, "a legend-engine project test's hearing (compat.ProjectRun)");
        return HEARING;
    }

    private static final Hearing HEARING = new Hearing();

    /** A project test's hearing: each printed side printed at the edge. */
    private record Hearing() implements EdgeHearing {

        @Override
        public TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides) {
            throw new NotImplementedException("an edge-judged comparison: " + WHY);
        }

        // the edge's one printer over the side's own typed rows (the print rule, 2026-11-28), by what the plan states
        // the side answers -- as the corpus's hearing prints (compat.Appeals)

        @Override
        public com.legend.testexecutionplan.PrintedAnswer printed(com.legend.testexecutionplan.Extension print,
                TestPlan.Side.Printed.Answers answers, boolean oneValue, List<ExecutionPlan.Column> columns,
                List<List<Object>> rows) {
            return PrintedSides.answer(print, answers, oneValue, columns, rows);
        }

        @Override
        public String caught(RuntimeException error) {
            // legend-pure's words of a caught error, the edge's one wording (Appeals#caught)
            return com.legend.edge.PureMessages.compile(error);
        }

        // (writing, decide and afterFailure: deleted with the hold, the one-seam program's build 1, 2026-12-04)
    }
}
