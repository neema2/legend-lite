// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.error.NotImplementedException;
import com.legend.exec.Sessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;
import java.util.function.Function;

/**
 * THE PRODUCT'S ANSWER TO THE EDGE'S RUN HOOK (census C2, 2026-11-17; G7, no null): a run hears no compatibility
 * appeal. Its hearing tells the caller's listener as it is, and refuses an edge-judged comparison and an appeal BY NAME,
 * pointing to the edge -- as a plan naming an appeal is refused when the run opens. Every other implementation of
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
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers, java.util.UUID execution) {
        if (!plan.extensionsByVerdict().isEmpty()) {
            throw new NotImplementedException("a test plan naming the compatibility edge's appeals " + WHY);
        }
        return new Hearing(callers);
    }

    /** A run that hears no appeal: the caller's listener as it is. */
    private record Hearing(@Nullable AssertListener listener) implements EdgeHearing {

        @Override
        public TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides, boolean messaged,
                SideReader reader, java.util.function.Function<com.legend.executionplan.ExecutionPlan.Target,
                        com.legend.exec.Sessions.Session> sessions) {
            throw new NotImplementedException("an edge-judged comparison " + WHY);
        }

        @Override
        public String printedText(com.legend.testexecutionplan.Extension print,
                List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
            throw new NotImplementedException("a side printed at the compatibility edge " + WHY);
        }

        @Override
        public List<String> printedLines(com.legend.testexecutionplan.Extension print,
                List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
            throw new NotImplementedException("a side printed at the compatibility edge " + WHY);
        }

        @Override
        public long printedInteger(com.legend.testexecutionplan.Extension print,
                List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
            throw new NotImplementedException("a side printed at the compatibility edge " + WHY);
        }

        @Override
        public boolean printedBoolean(com.legend.testexecutionplan.Extension print,
                List<com.legend.executionplan.ExecutionPlan.Column> columns, List<List<Object>> rows) {
            throw new NotImplementedException("a side printed at the compatibility edge " + WHY);
        }

        @Override
        public String caught(RuntimeException error) {
            // lite's words of a caught error: its own message (K10)
            return String.valueOf(error.getMessage());
        }

        @Override
        public void writing() {
            // no appeal is held: nothing a write could stale
        }

        @Override
        public void decide(Sessions.Session session, com.legend.exec.SystemDatabase.Leases systemSessions,
                Function<ExecutionPlan.Target, Sessions.Session> sessions) {
            // nothing held
        }

        @Override
        public RuntimeException afterFailure(RuntimeException runFailed, Sessions.Session session,
                com.legend.exec.SystemDatabase.Leases systemSessions,
                Function<ExecutionPlan.Target, Sessions.Session> sessions) {
            return runFailed;
        }
    }
}
