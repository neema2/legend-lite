// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureMessages;


import com.legend.base.Nullable;
import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.exec.Sessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TypedSide;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * A BODY'S HELD APPEALS (P1.2, docs/GOALS_OF_RECORD_2026_11_07.md, G4 and G5): a compatibility appeal is the edge's, so
 * it plans and runs its own statements AFTER the body's run, never through the body's reader -- the body's run sends
 * its plan's statements and nothing else.
 *
 * <p>While the body runs, an engine-text comparison that fails under the compatibility rules is HELD here and the
 * assert holds provisionally, as it holds upstream, whose text is the golden; from the first held appeal on, the
 * listener's reports are kept back. When the run ends, each held appeal is decided in body order: its rows -- planned
 * with its assert -- each read as a plan of its own on the body's sessions, and the referee replaying the golden beside
 * them. The first appeal that fails is the body's failure (first-failure sequencing: its assert's report is told as a
 * failure and the reports after it are dropped); where every appeal holds, the kept reports are told and the run's own
 * outcome stands. A body measured on 2026-11-07 (both DuckDB corpus judges): 1,010 bodies appeal, 48 of them after a
 * write of their own and none before a later write, so the rows read after the run are the rows at the assert.
 */
final class Appeals implements com.legend.testexec.EdgeHearing {

    /** An appeal heard at its assert, as the run records it (the plan-as-data design's step 8b, 2026-11-08: data, the
     *  run's output): the appeal's number in the plan, the two texts as read and their equality; {@code at} the kept
     *  reports before it; {@code messaged} whether its assert carries a caller's message. */
    private record Held(String name, int number, String golden, String ours, boolean textEqual, int at,
            boolean messaged, List<TestPlan.Side> demand) {
    }

    /** A report kept back while an appeal is held: told in order once the appeals before it hold. */
    private record Report(Kind kind, String name, boolean pass, @Nullable String detail) {
        enum Kind { VERDICT, DECLINED, UNJUDGED, REFEREED }

        void tell(AssertListener to) {
            switch (kind) {
                case VERDICT -> to.verdict(name, pass, detail);
                case DECLINED -> to.declined(name, String.valueOf(detail));
                case UNJUDGED -> to.unjudged(name, String.valueOf(detail));
                case REFEREED -> to.refereed(name, String.valueOf(detail));
            }
        }
    }

    private final @Nullable AssertListener listener;
    private final @Nullable AssertListener keeping;
    private final List<Held> held = new ArrayList<>();
    private final List<Report> kept = new ArrayList<>();
    /** Deciding: the appeals' own reports go straight to the caller's listener. */
    private boolean deciding;
    /** A write of the body's ran after the first appeal was held: the rows after the run are not the rows at it. */
    private boolean wroteAfterHold;
    /** A write of the body's ran at all: a failed run's rollback undoes it before the appeals are decided. */
    private boolean wrote;

    /** The body's execution, its door's id: an appeal's sides are read after the body's run as the same execution
     *  (they judge its statements; 2026-11-12), every stamp they read bound to it (one id per run, the user's ruling of
     *  2026-11-12). */
    private final java.util.UUID execution;

    /** The plan's appeals by number (its own data, step 8b) and the referee that replays a golden, or none. */
    private final Map<Integer, Appeal> planned;
    private final @Nullable SqlReplayReferee referee;

    /** {@code plan}'s appeals heard for one run, its reports to {@code listener}, decided by {@code referee}. A plan
     *  naming an appeal it does not carry is refused before anything runs (PlannedAppeals.requireCarried). */
    Appeals(TestPlan plan, @Nullable AssertListener listener, java.util.UUID execution,
            @Nullable SqlReplayReferee referee) {
        PlannedAppeals.requireCarried(plan);
        this.planned = PlannedAppeals.byNumber(plan);
        this.referee = referee;
        this.execution = java.util.Objects.requireNonNull(execution, "execution");
        this.listener = listener;
        this.keeping = listener == null ? null : new Keeping(listener);
    }

    /** The listener the body's judges tell: the caller's, its reports kept back from the first held appeal on. */
    @Override
    public @Nullable AssertListener listener() {
        return keeping;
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
            boolean messaged, java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        return SqlTextRuns.judge((EngineTextJudgment) j.judgment(), j.appeal(), sides, this, messaged, j.demand(),
                demanded);
    }

    /** SPIKE D5's stages, measured one by one (throwaway): which appeals are decided at their verdict. 1: the equality
     *  arm's (and every contract appeal); 2: + the root arms (assertSameSQL, the dual golden); 3: + a golden read at the
     *  step; 4: + the plan-text goldens; 5: + the population and in-list temp-table goldens (every appeal). */
    static final int STAGE = 5;

    /** Whether {@code a} is decided at its verdict at this {@link #STAGE}. */
    private static boolean atVerdict(Appeal a, boolean goldenAtStep) {
        Appeal.Rows r = a.rows();
        boolean root = "assertSameSQL".equals(a.name()) || "assertEqualsH2Compatible".equals(a.name());
        boolean plan = r != null && r.goldenPlan() != null;
        boolean temps = r != null && (!r.temps().isEmpty() || r.seed() != null);
        int needs = temps ? 5 : plan ? 4 : goldenAtStep ? 3 : root ? 2 : 1;
        return a.kind() == Appeal.Kind.CONTRACT || STAGE >= needs;
    }

    /** SPIKE D5: the appeal numbered {@code number} heard over the failed text of {@code name} -- decided NOW, in the
     *  run, where {@link #atVerdict} says so: its rows the verdict's own on-demand sides ({@code demand}), read by the
     *  run on request ({@code demanded}), the referee called once, its reports to the run's listener in order, its
     *  failure the assert's at its step; any other held for after the run ({@link #hold}). */
    TypedSide heard(String name, int number, String golden, String ours, boolean textEqual, boolean messaged,
            boolean goldenAtStep, List<TestPlan.Side> demand,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        Appeal a = PlannedAppeals.of(planned, number);
        if (!atVerdict(a, goldenAtStep)) {
            return hold(name, number, golden, ours, textEqual, messaged, demand);
        }
        return SqlTextRuns.decideAppeal(a, golden, ours, textEqual, referee, keeping, demand, demanded);
    }

    /** How each held appeal is decided after the run: from the plan's data by its number, by the referee. */
    private Decider decider() {
        return (n, golden, ours, textEqual, l, demand, demanded) -> SqlTextRuns.decideAppeal(
                PlannedAppeals.of(planned, n), golden, ours, textEqual, referee, l, demand, demanded);
    }

    /** The appeal numbered {@code number} heard over the failed text of {@code name}: recorded for after the run; the
     *  assert holds until then; {@code messaged} whether its assert carries a caller's message (the run record's). */
    TypedSide hold(String name, int number, String golden, String ours, boolean textEqual, boolean messaged,
            List<TestPlan.Side> demand) {
        held.add(new Held(name, number, golden, ours, textEqual, kept.size(), messaged, List.copyOf(demand)));
        return com.legend.testexecutionplan.Verdicts.ok();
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

    /** A step of the body that writes is about to run ({@code PlanRunner.ProgramSink#writing}), told to the body's open
     *  appeals (each body's run holds its own record of them, slice 5). */
    @Override
    public void writing() {
        wrote = true;
        if (!held.isEmpty()) {
            wroteAfterHold = true;
        }
    }

    /** The held appeals of a run that FAILED with {@code runFailed}, decided as {@link #decide} decides them: the error
     *  the body raises -- the first held appeal's failure, which precedes the run's (raised here, the run's failure
     *  suppressed in it), else the run's own, returned for the caller to raise. Where the failed run wrote, its rollback has undone what the appeals would read: they
     *  are refused by name (the milestone audit's 2, 2026-11-07). */
    @Override
    public RuntimeException afterFailure(RuntimeException runFailed, Sessions.Session session,
            com.legend.exec.SystemDatabase.Leases systemSessions,
            Function<ExecutionPlan.Target, Sessions.Session> sessions) {
        if (held.isEmpty()) {
            deciding = true;
            return runFailed;
        }
        if (wrote) {
            deciding = true;
            RuntimeException refused = new IllegalStateException(held.get(0).name() + " (sql-text): an appeal held in"
                    + " a body whose run failed after writing: the rollback undid what its rows read, so it is not"
                    + " decided -- the run's failure: " + runFailed.getMessage(), runFailed);
            failed(held.get(0), told(held.get(0)), refused);
            return refused;
        }
        try {
            decide(session, systemSessions, sessions);
        } catch (com.legend.error.AssertFailed | com.legend.error.DataError appealFailed) {
            // the first held appeal's failure precedes the run's: raised here, the run's suppressed in it
            appealFailed.addSuppressed(runFailed);
            throw appealFailed;
        }
        return runFailed;
    }

    /** The kept reports before {@code h}'s place, told. */
    private int told(Held h) {
        for (int i = 0; i < h.at(); i++) {
            tell(kept.get(i));
        }
        return h.at();
    }

    /** The held appeals decided after the body's run (completed, or failed after them), each reading its rows as plans
     *  of their own on the body's {@code session} and the graph's {@code systemSessions}, the referee the body's
     *  {@code sessions} by target, inside a judging scope that plans nothing ({@code RunScope.judging}): the first that
     *  fails raises its failure; else the kept reports are told and the run's own outcome stands. An appeal held
     *  before a later write of the body's is refused by name: the rows after the run are not the rows at its assert
     *  (the milestone audit's 2, 2026-11-07; the corpus measured none). */
    @Override
    public void decide(Sessions.Session session,
            com.legend.exec.SystemDatabase.Leases systemSessions,
            Function<ExecutionPlan.Target, Sessions.Session> sessions) {
        Decider decider = decider();
        deciding = true;
        if (held.isEmpty()) {
            return;
        }
        if (wroteAfterHold) {
            RuntimeException refused = new IllegalStateException(held.get(0).name() + " (sql-text): an appeal held"
                    + " before a later write of the body's: the rows after the run are not the rows at its assert, so"
                    + " it is not decided");
            failed(held.get(0), told(held.get(0)), refused);
            throw refused;
        }
        // our rows read for the referee: counted under REFEREE_OURS (the reader's own mark, on its sessions)
        PlanSessions.Source source = PlanSessions.marked(PlanSessions.of(session, systemSessions),
                com.legend.exec.StatementOrigin.named("REFEREE_OURS"));
        com.legend.testexec.SideReader own = reader(source, execution);
        int told = 0;
        for (Held h : held) {
            for (; told < h.at(); told++) {
                tell(kept.get(told));
            }
            try (var noPlanning = com.legend.base.RunScope.judging()) {
                decider.decide(h.number(), h.golden(), h.ours(), h.textEqual(), keeping, h.demand(),
                        i -> read(own, h.demand().get(i)));
            } catch (com.legend.error.AssertFailed | com.legend.error.DataError e) {
                failed(h, told, e);
                throw e;
            }
        }
        for (; told < kept.size(); told++) {
            tell(kept.get(told));
        }
    }

    /** {@code h}'s appeal failed with {@code e}: the reports kept before its assert's verdict told, its assert's verdict
     *  told as the failure, the reports after it dropped; counted as raised, as a failure at its step is. */
    private void failed(Held h, int told, RuntimeException e) {
        int verdictAt = -1;
        for (int i = h.at(); i < kept.size(); i++) {
            if (kept.get(i).kind() == Report.Kind.VERDICT) {
                verdictAt = i;
                break;
            }
        }
        if (h.messaged()) {
            // the caller's message is a side of the body's run, unread after it: refused by name, never told without
            // its message (measured 2026-11-07: no DuckDB corpus body, under either judge, holds one)
            throw new IllegalStateException(h.name() + " (sql-text): the appeal failed on an assert with a caller's"
                    + " message, which is read inside the body's run and not after it: " + e.getMessage(), e);
        }
        // (2026-11-08, the slice 3 invariant audit: no "not-attempted ... raised" count here -- the text row was judged,
        // so the assert was attempted, and the count read the family the last planned assert left)
        if (listener == null) {
            return;
        }
        if (verdictAt < 0) {
            throw new IllegalStateException(h.name() + " (sql-text): an appeal held with no verdict told after it");
        }
        for (int i = told; i < verdictAt; i++) {
            tell(kept.get(i));
        }
        // in legend-pure's words, worded from the error's record (stage B's B1, 2026-11-20: a raise's message is lite's)
        listener.verdict(kept.get(verdictAt).name(), false, PureMessages.compile(e));
    }

    private void tell(Report r) {
        r.tell(java.util.Objects.requireNonNull(listener));
    }

    /** How a held appeal is decided after the run: from the plan's data by its number, the texts the run recorded and
     *  the run's listener (the edge's decision; step 8b, 2026-11-08). */
    @FunctionalInterface
    interface Decider {
        TypedSide decide(int number, String golden, String ours, boolean textEqual,
                @Nullable AssertListener listener, List<TestPlan.Side> demand,
                java.util.function.IntFunction<com.legend.testexec.Rows> demanded);
    }

    /** {@code side} read after the run through the edge's own reader. */
    private static com.legend.testexec.Rows read(com.legend.testexec.SideReader own, TestPlan.Side side) {
        try {
            return own.read(side);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** The caller's listener, its reports kept back while an appeal is held and the run goes on. */
    private final class Keeping implements AssertListener {
        private final AssertListener to;

        Keeping(AssertListener to) {
            this.to = to;
        }

        private boolean keep() {
            return !deciding && !held.isEmpty();
        }

        @Override
        public void verdict(String assertName, boolean pass, @Nullable String detail) {
            if (keep()) {
                kept.add(new Report(Report.Kind.VERDICT, assertName, pass, detail));
            } else {
                to.verdict(assertName, pass, detail);
            }
        }

        @Override
        public void declined(String assertName, String reason) {
            if (keep()) {
                kept.add(new Report(Report.Kind.DECLINED, assertName, false, reason));
            } else {
                to.declined(assertName, reason);
            }
        }

        @Override
        public void unjudged(String assertName, String reason) {
            if (keep()) {
                kept.add(new Report(Report.Kind.UNJUDGED, assertName, false, reason));
            } else {
                to.unjudged(assertName, reason);
            }
        }

        @Override
        public void refereed(String assertName, String outcome) {
            if (keep()) {
                kept.add(new Report(Report.Kind.REFEREED, assertName, false, outcome));
            } else {
                to.refereed(assertName, outcome);
            }
        }
    }

    /** The edge's reader: each planned side a plan of its own, run on {@code source} after the body's run, as the
     *  body's {@code execution}: every stamp a side reads bound to it, as the run bound it. */
    static com.legend.testexec.SideReader reader(PlanSessions.Source source, java.util.UUID executions) {
        return side -> switch (side) {
            case TestPlan.Side.Rows r -> com.legend.testexec.Rows.of(ExecutionPlan.reading(List.of(), r.result()), Map.of(),
                    source, executions);
            case TestPlan.Side.KeyedRows k -> com.legend.testexec.Rows.of(ExecutionPlan.reading(List.of(), k.keyed()), Map.of(),
                    source, executions);
            case TestPlan.Side.Constant c -> throw new IllegalStateException("an appeal's side is a constant: its"
                    + " answer is the planned side's own, never read");
            case TestPlan.Side.FusedCell f -> throw new IllegalStateException("an appeal's side is read from a batch"
                    + " row: its answer is the planned side's own, never read again");
            // (the print rule: an appeal never reads a printed side, SqlTextRuns refuses one by name)
            case TestPlan.Side.Printed p -> throw new IllegalStateException("an appeal's side is one a compatibility"
                    + " door took a print off: it is printed where the run shapes it for the host judge");
        };
    }
}
