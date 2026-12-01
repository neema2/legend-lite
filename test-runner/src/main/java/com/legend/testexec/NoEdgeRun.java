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

    /** Lite's runs: no appeal is heard, lite's host forms. */
    public static final NoEdgeRun NONE = new NoEdgeRun(LiteHostForms.STRICT);

    private static final String WHY = "needs the compatibility edge's run (com.legend.edge): lite's own rules hear no"
            + " appeal and judge no engine text";

    /** The host forms the run's asserts are judged by. */
    private final HostForms forms;

    private NoEdgeRun(HostForms forms) {
        this.forms = java.util.Objects.requireNonNull(forms, "the run's host forms");
    }

    /** A run that hears no appeal, its asserts judged by {@code forms} (step 9's S3, 2026-11-30; the plan's section
     *  0d.3): a legend-engine project's own tests run with the compatibility host forms, no referee and no appeal. */
    public static NoEdgeRun with(HostForms forms) {
        return new NoEdgeRun(forms);
    }

    @Override
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers, java.util.UUID execution) {
        if (!plan.extensionsByVerdict().isEmpty()) {
            throw new NotImplementedException("a test plan naming the compatibility edge's appeals " + WHY);
        }
        return new Hearing(callers, forms);
    }

    /** A run that hears no appeal: the caller's listener as it is. */
    private record Hearing(@Nullable AssertListener listener, HostForms forms) implements EdgeHearing {

        @Override
        public TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides, boolean messaged) {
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
        public HostForms hostForms() {
            // the run's: lite's own runs a Float compared exactly (S15), a caught error in lite's words
            return forms;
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
