// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.base.Nullable;
import com.legend.error.NotImplementedException;
import com.legend.exec.Sessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexec.EdgeHearing;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TypedSide;

import java.util.List;
import java.util.function.Function;

/**
 * THE RUN OF A LEGEND-ENGINE PROJECT'S OWN TESTS (defect F01 of the one-edition program's code census, 2026-12-02, fixed
 * in its L8; the user's ruling D12, 2026-11-28: "Yes running engine user tests is product"). Such a test's body is
 * admitted at legend-engine's door with each print that is an assert's argument taken off ({@link UpstreamPrints}: the
 * print rule), so its run prints that side at the edge, from the side's typed rows, with the edge's one printer per
 * format ({@link PrintedSides}), and the host judges it by the compatibility host forms ({@link CompiledPureHostForms}).
 * It hears no appeal and judges no engine text: a plan naming an appeal is refused by name, as is an edge-judged
 * comparison (the corpus's harness alone has a referee). Until this fix the project's tests ran with lite's run that
 * hears nothing ({@code testexec.NoEdgeRun}, with these host forms), whose hearing refused every printed side, so a
 * project test whose assert printed always failed.
 */
public enum ProjectRun implements com.legend.testexec.EdgeRun {
    INSTANCE;

    private static final String WHY = "a legend-engine project's own tests hear no appeal and judge no engine text"
            + " (compat.ProjectRun): the relational corpus's harness alone has a referee";

    @Override
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers, java.util.UUID execution) {
        if (!plan.extensionsByVerdict().isEmpty()) {
            throw new NotImplementedException("a test plan naming the compatibility edge's appeals: " + WHY);
        }
        return new Hearing(callers);
    }

    /** A project test's hearing: the caller's listener as it is, each printed side printed at the edge. */
    private record Hearing(@Nullable AssertListener listener) implements EdgeHearing {

        @Override
        public TypedSide judged(HostJudgment.EdgeJudged j, List<TypedSide> sides, boolean messaged,
                com.legend.testexec.SideReader reader, java.util.function.Function<com.legend.executionplan.ExecutionPlan.Target,
                        com.legend.exec.Sessions.Session> sessions) {
            throw new NotImplementedException("an edge-judged comparison: " + WHY);
        }

        // the edge's one printer over the side's own typed rows (the print rule, 2026-11-28), by what the plan states
        // the side answers -- as the corpus's hearing prints (compat.Appeals)

        @Override
        public String printedText(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
                List<List<Object>> rows) {
            return PrintedSides.text(print, columns, rows);
        }

        @Override
        public List<String> printedLines(com.legend.testexecutionplan.Extension print,
                List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
            return PrintedSides.lines(print, columns, rows);
        }

        @Override
        public long printedInteger(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
                List<List<Object>> rows) {
            return PrintedSides.integer(print, columns, rows);
        }

        @Override
        public boolean printedBoolean(com.legend.testexecutionplan.Extension print,
                List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
            return PrintedSides.truth(print, columns, rows);
        }

        @Override
        public String caught(RuntimeException error) {
            // legend-pure's words of a caught error, the edge's one wording (Appeals#caught)
            return com.legend.edge.PureMessages.compile(error);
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
