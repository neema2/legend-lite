// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.error.NotImplementedException;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;

/**
 * THE PRODUCT'S ANSWER TO THE EDGE'S RUN HOOK (census C2, 2026-11-17; G7, no null): a run hears no compatibility
 * appeal. Its hearing refuses an edge-judged comparison and a printed side BY NAME, pointing to the edge. Every other implementation of
 * {@link EdgeRun} and {@link EdgeHearing} is the edge's.
 */
public final class NoEdgeRun implements EdgeRun {

    /** Lite's runs: no appeal is heard, a caught error in lite's words. */
    public static final NoEdgeRun NONE = new NoEdgeRun();

    private static final String WHY = "needs the compatibility edge's run (com.legend.edge): lite's own rules hear no"
            + " appeal and judge no engine text";

    private NoEdgeRun() {
    }

    // (with(HostForms), a run that heard no appeal with another run's host forms -- a legend-engine project's own tests,
    // step 9's S3: deleted 2026-12-02, the one-edition program's L8, with defect F01: that run refused every printed side,
    // and the project's tests run compat.ProjectRun, which prints them at the edge)

    @Override
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers) {
        // (a plan naming the edge's appeals by number refused here: deleted with the plans' appeals, the one-seam
        // program's build 1, 2026-12-04 -- an edge-judged comparison is refused at its verdict, below)
        return HEARING;
    }

    private static final Hearing HEARING = new Hearing();

    /** A run that hears no appeal. */
    private record Hearing() implements EdgeHearing {

        @Override
        public TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides) {
            throw new NotImplementedException("an edge-judged comparison " + WHY);
        }

        /** Refused by name, whatever the operand holds: a printed side is a door's, and a run with no edge has no
         *  printer (AGENTS.md invariant 4: never answered by default -- until the one-seam program's build C,
         *  2026-12-04, the run answered a one-value print of an empty operand empty without asking). */
        @Override
        public com.legend.testexecutionplan.PrintedAnswer printed(com.legend.testexecutionplan.Extension print,
                TestPlan.Side.Printed.Answers answers, boolean oneValue,
                List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
            throw new NotImplementedException("a side printed at the compatibility edge " + WHY);
        }

        @Override
        public String caught(RuntimeException error) {
            // lite's words of a caught error, the product's one function of them
            return LiteWords.caught(error);
        }

        // (writing, decide and afterFailure: deleted with the hold, the one-seam program's build 1, 2026-12-04)
    }
}
