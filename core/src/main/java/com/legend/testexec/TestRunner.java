// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.testexecutionplan.Edge;

import com.legend.exec.StatementOrigin;
import com.legend.exec.SystemDatabase;
import com.legend.base.Nullable;
import com.legend.error.DataError;
import com.legend.diagnostics.Census;
import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.exec.Sessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TypedSide;
import com.legend.result.Batch;
import com.legend.result.Output;
import com.legend.result.ResultSink;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

public final class TestRunner {

    private TestRunner() {
    }


    /** A test body's answer is written in lite's formats, refused before anything is opened or sent otherwise (the
     *  follow-up audit, 2026-11-09: the engine's answer, which needs a plan's statement and columns, was refused only
     *  when its writer was first asked for -- after the body's writes, where the answer was not sent early). */
    private static void lites(@Nullable Output answer) {
        if (answer instanceof Output.Rows rows && rows.sink().needsAPlan()) {
            throw new IllegalArgumentException("a test body's answer is written in lite's formats (JSON rows, CSV, or "
                    + "the caller's receiver): the engine's answer needs a product plan's statement and columns");
        }
    }

    /**
     * A body's test plan RUN on the session {@code sessions} opens for the plan's own target ({@link TestPlan#session},
     * planned: slice 5, 2026-11-09 -- the door opened it from the model until then), closed when the run ends (a
     * caller's own session, {@code SessionSource.given}, is a view: closing it closes nothing). The test door's
     * {@code runProgram}: no fixture is provided between the body's plan and its run.
     */
    public static void runOpening(TestPlan plan, com.legend.exec.SessionSource sessions,
            com.legend.executionplan.DataStores stores, Edge edge,
            @Nullable AssertListener callers, EdgeRun edgeRun, @Nullable Output answer,
            java.util.UUID execution) {
        lites(answer);
        // both judges isolated: each plan its own run, then compared (IsolatedRun)
        if (plan.steps().size() == 1 && plan.steps().get(0) instanceof com.legend.testexecutionplan.TestPlan.Isolated pair) {
            IsolatedRun.run(pair, sessions, (p, s, l, a) -> run(p, s, stores, edge, l, edgeRun, a,
                    com.legend.exec.StatementOrigin.OTHER, execution), callers, answer);
            return;
        }
        // the caller's session source is called back before the plan's run opens: it plans nothing
        try (var callbacks = com.legend.base.RunScope.callingBack();
                Sessions.Session session = sessions.open(plan.session())) {
            run(plan, session, stores, edge, callers, edgeRun, answer, StatementOrigin.OTHER, execution);
        }
    }

    /**
     * A body's test plan (planned whole, or a program planned ahead: the test planner's) RUN on {@code session}: the
     * plan's data alone decides what is sent and judged, each verdict told to {@code callers} at its turn (the listener
     * is the run's output, never asked for anything: hole 4, 2026-11-08 -- the fixtures the plan's appeals name are
     * the caller's to provide before this, {@code PlannedAppeals.stores}); the appeals held are decided after the run
     * by the {@code referee}; its statements counted under {@code origin} (a fixture's seeding: SEED). No compiled
     * model: the system database's sessions are found by the plan's own targets (hole 2, 2026-11-08) and an appeal's
     * enums are the plan's (hole 1). A plan naming an appeal it does not carry is refused before anything runs,
     * whoever made it (the slice 3 invariant audit, 2026-11-08; the door checked it until slice 5). {@code execution}:
     * the id the test door minted for this run (the body's, or a fixture's: each its own execution; 2026-11-12), which
     * the run and the appeals decided after it name.
     */
    public static void run(TestPlan plan, Sessions.Session session,
            com.legend.executionplan.DataStores stores, com.legend.testexecutionplan.Edge edge,
            @Nullable AssertListener callers, EdgeRun edgeRun,
            @Nullable Output answer, com.legend.exec.StatementOrigin origin, java.util.UUID execution) {
        if (plan.steps().size() == 1 && plan.steps().get(0) instanceof TestPlan.Isolated pair) {
            // both judges isolated on the caller's own session: read-only plans alone (IsolatedRun's refusal)
            lites(answer);
            IsolatedRun.run(pair, com.legend.exec.SessionSource.given(session), (p, s, l, a) -> run(p, s, stores, edge,
                    l, edgeRun, a, origin, execution), callers, answer);
            return;
        }
        lites(answer);
        // the caller's answer sink and listener are called back during the run, and before its plan's run scope opens
        // (the answer's sink is made first): they plan nothing (the full audit's must-fix, 2026-11-09)
        try (var callbacks = com.legend.base.RunScope.callingBack()) {
            // the body's compatibility appeals, held at their asserts and decided after its run (P1.2, 2026-11-07); the
            // judges tell the caller's listener through it, its reports kept back while an appeal is held
            // (the edge's hearing, opened for this run: census C2, 2026-11-17; the product's refuses an appeal by name)
            EdgeHearing appeals = edgeRun.open(plan, callers, execution);
            // (the plan's words against the run hook's, census C1's check: gone with item 3, 2026-11-21 -- one catalog
            // words every assert failure, so a run has no words of its own to match)
            AssertListener listener = appeals.listener();
            ResultSink early = answer != null && plan.answers() && plan.sendsTheAnswer() ? answer.writerFor(plan.answerShape())
                    : null;
            // the graph's system database for a step that names it -- the body's own target when the body is
            // system-routed, else the second, read-only session a statement reading the system store alone runs on
            // (per-statement routing, 2026-11-03) -- found by the plan's target (SystemDatabase: the engine's current
            // one, leased for the run), opened when a step first asks
            try (SystemDatabase.Leases leases = SystemDatabase.leases()) {
                SystemDatabase.Leases systemSessions = leases;
                Moved moved = new Moved(plan, edge, answer, early, listener, appeals);
                PlanSessions.Source sessions = PlanSessions.marked(PlanSessions.of(session, systemSessions), origin);
                try {
                    TestRun.run(plan, Map.of(), sessions, stores, moved::textOrigin, moved, moved, execution);
                } catch (RuntimeException runFailed) {
                    // the run failed after the appeals it held: an appeal precedes the failure, so a failed appeal is
                    // the body's failure (the run's suppressed in it); else the run's failure stands (an Error -- a
                    // wall's refusal, the JVM's -- passes untouched: nothing is decided after it)
                    throw appeals.afterFailure(runFailed, session, systemSessions,
                            sessionsByTarget(session, systemSessions));
                }
                // the run is over: its held appeals decided, each its own plans at the edge -- the first that fails is
                // the body's failure (an answer the run streamed as it ran -- a sent one -- has already gone to the
                // caller)
                appeals.decide(session, systemSessions, sessionsByTarget(session, systemSessions));
                if (answer != null && plan.answersLastVerdict()) {
                    // a body whose last statement is an assert answers its verdict as host rows, as the walk does
                    com.legend.testexec.SideShapes.host(moved.lastVerdict(), answer);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** The run's session for a target: the graph's system database for a target naming it, the body's own session for
     *  every other -- as the run's sessions source maps them ({@link PlanSessions#of}), unviewed: the held appeals'
     *  decision after the run is handed it (the referee's replay; {@code Appeals.decide}, the edge harness's). */
    private static java.util.function.Function<ExecutionPlan.Target, Sessions.Session> sessionsByTarget(
            Sessions.Session session,
            SystemDatabase.Leases systemSessions) {
        return target -> target.database() instanceof ExecutionPlan.Database.System ? systemSessions.sessionFor(target)
                : session;
    }

    /** The run's sink: its answer to the caller's, by the shape of the plan's answer; its effect and seed statements'
     *  ledger texts to the edge as each runs (the referee mirrors the ledger to replay the golden SQL of later bodies),
     *  and an effect's failure named; each assert's verdict judged at its step by the judge the plan names and reported
     *  to the listener. */
    private static final class Moved implements com.legend.exec.ProgramRunner.ProgramSink, TestRun.Judges {
        private final TestPlan planned;
        /** The edge hook the run was handed: the compatibility edge's recorder of the referee's ledger, or the product's
         *  {@code NoEdge.NONE} (lite's rules), which records none. */
        private final com.legend.testexecutionplan.Edge edge;
        private final @Nullable Output answer;
        /** The caller's sink, asked for before the program ran (a sent answer), or null (none, or a constant's). */
        private final @Nullable ResultSink early;
        /** The database judge's segments, read from the plan (step 5, 2026-11-08), or null under another judge. */
        private final com.legend.testexec.RootLoops.@Nullable Runs databaseRuns;
        /** The verdict steps whose engine-text check reads OUR text as a side the step runs, by the origin the walk's
         *  arm marked for it (M10c item 8). */
        private final java.util.Map<Integer, com.legend.exec.StatementOrigin> deferredTextOrigins;
        private final @Nullable AssertListener listener;
        /** The run record (hole 6, 2026-11-09): the held appeals and the caller's-message depth the judges share. */
        private final BodyRun run;
        /** The caller's sink holding the walk's contract, once the answer's columns arrive. */
        private @Nullable ResultSink opened;
        @Override
        public String raisedMessage(TestPlan.Verdict verdict, RuntimeException error) {
            return run.caughtMessage(error);
        }

        /** The last assert's verdict, once judged: a body ending on an assert answers it. */
        private @Nullable TypedSide lastVerdict;

        Moved(TestPlan planned, com.legend.testexecutionplan.Edge edge,
                @Nullable Output answer, @Nullable ResultSink early, @Nullable AssertListener listener,
                EdgeHearing appeals) {
            if (!edge.records() && !planned.extensionsByStep().isEmpty()) {
                // records planned for the edge (the compatibility rules' ledger texts, a raise site's words) with no
                // edge to hand them: the plan was made for another run, refused by name, never run with its records
                // dropped (the slice 3 invariant audit, 2026-11-08)
                throw new IllegalStateException("a test plan carrying the edge's records at steps "
                        + planned.extensionsByStep().keySet() + " run with no edge");
            }
            this.planned = planned;
            // the run record (hole 6, 2026-11-09): what the judges share while the plan runs, handed to each
            // explicitly; it reads the program's reader as this sink holds it
            this.run = new BodyRun(appeals, () -> reader);
            this.edge = edge;
            this.answer = answer;
            this.early = early;
            this.listener = listener;
            // each judge's run read from the plan: its judge, and the segments or pairings its verdict groups carry
            // (the plan-as-data design's steps 5 and 6, 2026-11-08)
            TestPlan.Judge judge = planned.judge();
            this.databaseRuns = judge == TestPlan.Judge.DATABASE
                    ? new com.legend.testexec.RootLoops.Runs(planned.steps()) : null;
            // (a database row's appeal heard by its number, step 8b: deleted with the database judge's appeal path,
            // A4 of the compatibility program, stage A ratified by the user 2026-11-19)
            java.util.Map<Integer, com.legend.exec.StatementOrigin> textOrigins = new java.util.HashMap<>();
            List<TestPlan.TestStep> steps = planned.steps();
            for (int i = 0; i < steps.size(); i++) {
                // a verdict group's or a branch's statements under the database judge go under BODY, as the walk's
                // flush sent them (M7): the plan's judge says so (TestRun.program)
                if (!(steps.get(i) instanceof TestPlan.Verdicts group)) {
                    continue;
                }
                // the host's facts the plan carries (step 4, 2026-11-08): a host judge's one assert's on the group's
                // first verdict
                List<TestPlan.Host> hosts = new java.util.ArrayList<>();
                if (judge == TestPlan.Judge.HOST && group.verdicts().size() == 1
                        && group.verdicts().get(0).host() != null) {
                    hosts.add(group.verdicts().get(0).host());
                }
                String origin = null;
                for (TestPlan.Host p : hosts) {
                    // an engine-text assert whose text is a side the step runs: sent under the origin the walk's arm
                    // marked for it (M10c item 8); the step reads under one origin, two asserts naming two refused
                    String o = com.legend.testexecutionplan.Verdicts.deferredTextOrigin(p.judgment());
                    if (o != null && origin != null && !o.equals(origin)) {
                        throw new IllegalStateException("verdict step " + i + " reads our text under two origins: "
                                + origin + " and " + o);
                    }
                    if (o != null) {
                        origin = o;
                    }
                }
                if (origin != null) {
                    textOrigins.put(i, com.legend.exec.StatementOrigin.valueOf(origin));
                }
            }
            this.deferredTextOrigins = textOrigins;
        }

        TypedSide lastVerdict() {
            return java.util.Objects.requireNonNull(lastVerdict, "a body ending on an assert judged none");
        }

        /** The database judge's row for {@code verdict} (M7): to its segment's batch, judged at the segment's last
         *  verdict by the batch's root loop; a body ending on an assert answers the verdict the walk answers. */
        @Override
        public void verdict(TestPlan.Verdict verdict, @Nullable List<Object> row) {
            com.legend.testexec.RootLoops.Runs runs = databaseRuns;
            if (runs == null) {
                throw new IllegalStateException("a database verdict in a body the host judge planned");
            }
            TestPlan.Host hostStep = verdict.host();
            if (hostStep != null && verdict.wrapper() != null) {
                // an assertError's verdict the database judges (S135): its row is its statement's, judged alone at its
                // step -- the host's facts name the assert it reports under
                com.legend.testexec.AssertRuns.judgedRowAtItsStep(hostStep.assertion(),
                        (com.legend.testexecutionplan.HostJudgment.AssertError) com.legend.testexecutionplan.HostJudgment
                                .core(hostStep.judgment()), java.util.Objects.requireNonNull(row,
                        "an assertError's verdict statement answered no row"), listener);
                lastVerdict = com.legend.testexecutionplan.Verdicts.ok();
                return;
            }
            if (hostStep != null) {
                // an assertError's step under the database judge: judged at its sides (ruling N3) -- or here, at its
                // turn, where it has no side to read (its error caught at planning, or its inner assert decided there):
                // the runner hands no sides for an empty base, and until 2026-11-04 such a step was never judged (a
                // body ending on it failed on its missing verdict, any other passed it silently)
                if (verdict.base().isEmpty()) {
                    judged(hostStep, List::of, null);
                }
                return;
            }
            // a row of a segment: to its root loop, the plan's, judged once the segment's last verdict is in (inside
            // the program's run: a row the loop planned ahead is read through the program's reader, THE WALL)
            com.legend.testexec.RootLoops.Run run = runs.of(verdict);
            run.received(verdict, row);
            // judged at the segment's last verdict (a rejected fused statement's segment is judged at once, in fused)
            if (runs.closes(verdict)) {
                run.judge(listener, reader, true, this::databaseVerdict);
            }
            lastVerdict = com.legend.testexecutionplan.Verdicts.ok();
        }

        /** The database judge's verdict arm over one root's row: a typed row by its report (item 3's S4). */
        private void databaseVerdict(String name, List<Object> row, com.legend.testexecutionplan.RootLoop.Report report) {
            com.legend.testexec.DatabaseVerdicts.typedVerdictOf(name, row, report);
        }

        /** A fused statement's word, counted; a rejected one's segment judged at once on the rejection, handed to the
         *  judging step (the user, 2026-11-20 ~13:10, "Yes remove mutable next": until then held in the segment's run
         *  and read at its next verdict): its later groups are never sent, the roots with rows are judged and the first
         *  without one raises the rejection (the compatibility owner's (b1), 2026-11-19). */
        @Override
        public void fused(TestPlan.Verdicts group, @Nullable DataError rejected) {
            com.legend.testexec.RootLoops.Runs runs = databaseRuns;
            if (runs == null) {
                throw new IllegalStateException("a fused verdict group in a body the host judge planned");
            }
            com.legend.testexec.RootLoops.Run run = runs.of(group.verdicts().get(0));
            run.fused(rejected);
            if (rejected != null) {
                run.judgeRejected(rejected, listener, reader, true, this::databaseVerdict);
            }
        }

        /** The assert {@code verdict} planned, judged over the rows the runner read for it -- counted and reported
         *  as the walk's {@code AssertVerdicts.tryAdjudicate} does: the assert entered, a verdict reported, a
         *  failure (an assert that does not hold) counted as raised and reported; a side the runner could not read
         *  comes to {@link #sidesFailed}, judged by the same path. */
        @Override
        public void sides(TestPlan.Verdict verdict, List<PlanRunner.Rows> rows) {
            TestPlan.Host p = hostOf(verdict);
            java.util.function.Supplier<PlanRunner.Rows> read = messageOf(verdict);
            judged(p, () -> printedThenShaped(p, rows),
                    read == null ? null : com.legend.testexec.HostSideShapes.message(p.shapes(), read));
        }

        /** The program's reader, while it runs (PlanRunner.ProgramSink#reader). */
        private com.legend.testexec.@Nullable SideReader reader;

        @Override
        public void reader(com.legend.testexec.@Nullable SideReader reader) {
            this.reader = reader;
        }

        /** {@code verdict}'s caller's message read on demand (the judge asks only where it fails), or null where the
         *  verdict carries none. */
        private java.util.function.@Nullable Supplier<PlanRunner.Rows> messageOf(TestPlan.Verdict verdict) {
            TestPlan.Side message = verdict.message();
            if (message == null) {
                return null;
            }
            com.legend.testexec.SideReader r = java.util.Objects.requireNonNull(reader,
                    "a verdict's message asked for with no program running");
            return () -> {
                try {
                    return r.read(message);
                } catch (java.io.IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            };
        }

        /** A side of {@code verdict}'s that could not be read (the database refused it, or the read raised): judged as
         *  rows are, the judgment deciding the error (an assertError's answer; any other assert's failure, entered,
         *  counted and reported as the walk counts and reports an assert whose side raised). */
        @Override
        public void sidesFailed(TestPlan.Verdict verdict, RuntimeException failure) {
            judged(hostOf(verdict), () -> {
                throw failure;
            }, null);
        }

        /** The host's facts {@code verdict} carries in the plan (step 4, 2026-11-08): the host judge's assert, or,
         *  under the database judge, an assertError's step (ruling N3: Java compares the error in both judge modes). */
        private TestPlan.Host hostOf(TestPlan.Verdict verdict) {
            TestPlan.Host h = verdict.host();
            if (h == null) {
                throw new IllegalStateException(databaseRuns != null
                        ? "host sides for a verdict the database judge planned: " + verdict.name()
                        : "a verdict's sides in a moved body whose plan carries no host facts for it: "
                                + verdict.name());
            }
            return h;
        }

        /** {@code rows} shaped for the judge, each side a door took a print off printed first by the run's edge from
         *  its typed rows (AGENTS.md, "the print rule", 2026-11-28): the judge then sees the text, its lines, or the
         *  Integer or Boolean the string functions after the print answer, and judges the assert it was given. The
         *  edge prints and compares nothing; a run with no edge refuses such a side by name ({@code NoEdgeRun}). */
        private List<TypedSide> printedThenShaped(TestPlan.Host p, List<PlanRunner.Rows> rows) {
            List<com.legend.testexecutionplan.SideShape> shapes = new java.util.ArrayList<>(p.shapes());
            List<PlanRunner.Rows> read = new java.util.ArrayList<>(rows);
            for (int i = 0; i < read.size(); i++) {
                com.legend.testexecutionplan.SideShape.Print print = shapes.get(i).printed();
                if (print == null) {
                    continue;
                }
                com.legend.testexecutionplan.SideShape planned = shapes.get(i);
                List<List<Object>> fetched = read.get(i).rows();
                if (planned.kind() == com.legend.testexecutionplan.SideShape.Kind.VALUES && planned.scalar()
                        && (fetched.isEmpty() || fetched.get(0).get(0) == null)) {
                    // a value's print whose operand holds no value: nothing to print. The side stays what it is, an
                    // empty side where one value is declared, and the shaping and the judge answer it as they answer
                    // any (a refusal by its record, or an assert that does not hold)
                    read.set(i, new PlanRunner.Rows(List.of(new com.legend.executionplan.ExecutionPlan.Column("value",
                            "String", new com.legend.executionplan.ExecutionPlan.Multiplicity(1, 1), null, null,
                            null)), fetched));
                    shapes.set(i, new com.legend.testexecutionplan.SideShape(
                            com.legend.testexecutionplan.SideShape.Kind.VALUES, "String", List.of(), List.of(), false,
                            true, 1, "[1]", false, false, false));
                    continue;
                }
                List<com.legend.executionplan.ExecutionPlan.Column> columns = read.get(i).columns();
                List<List<Object>> cells = new java.util.ArrayList<>();
                boolean lines = print.answers() == com.legend.testexecutionplan.SideShape.Print.Answers.LINES;
                String type = switch (print.answers()) {
                    case TEXT -> {
                        cells.add(java.util.Collections.singletonList(
                                run.hearing().printedText(print.note(), columns, fetched)));
                        yield "String";
                    }
                    case LINES -> {
                        for (String line : run.hearing().printedLines(print.note(), columns, fetched)) {
                            cells.add(java.util.Collections.singletonList(line));
                        }
                        yield "String";
                    }
                    case INTEGER -> {
                        cells.add(java.util.Collections.singletonList(
                                run.hearing().printedInteger(print.note(), columns, fetched)));
                        yield "Integer";
                    }
                    case BOOLEAN -> {
                        cells.add(java.util.Collections.singletonList(
                                run.hearing().printedBoolean(print.note(), columns, fetched)));
                        yield "Boolean";
                    }
                };
                read.set(i, new PlanRunner.Rows(List.of(new com.legend.executionplan.ExecutionPlan.Column("value",
                        type, new com.legend.executionplan.ExecutionPlan.Multiplicity(lines ? 0 : 1,
                                lines ? null : Integer.valueOf(1)), null, null, null)), cells));
                shapes.set(i, new com.legend.testexecutionplan.SideShape(
                        com.legend.testexecutionplan.SideShape.Kind.VALUES, type, List.of(), List.of(), false,
                        !lines, lines ? 0 : 1, lines ? "[*]" : "[1]", false, false, false));
            }
            return com.legend.testexec.HostSideShapes.shapedBase(p.assertion().name(), shapes, read);
        }

        private void judged(TestPlan.Host p, java.util.function.Supplier<List<TypedSide>> sides,
                java.util.function.@Nullable Supplier<TypedSide> message) {
            com.legend.testexecutionplan.Assertion a = p.assertion();
            TypedSide v = com.legend.testexec.AssertRuns.judgedAtItsStep(p, listener, sides, message, run);
            if (v == null) {
                throw new com.legend.error.NotImplementedException(a.name() + " on the program road: the host"
                        + " judge declined the sides it read (the walk's generic path has no program form)");
            }
            lastVerdict = v;
        }

        /** The origin the verdict step at {@code step} reads our text under: an engine-text verdict step reading our
         *  text as a side, the origin the arm marked for it (M10c item 8); else null. (A frame let's eager run goes
         *  under LET and the database judge's steps under BODY by the plan's own facts: TestRun.program.) */
        com.legend.exec.@Nullable StatementOrigin textOrigin(int step) {
            return deferredTextOrigins.get(step);
        }

        /** Whether the program's step {@code step} is the graph's system store's seed step (the planner's). */
        private boolean systemStore(int step) {
            return planned.steps().get(step) instanceof TestPlan.Run r
                    && r.node() instanceof ExecutionPlan.Load u
                    && u.target().database() instanceof ExecutionPlan.Database.System;
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) throws IOException {
            if (answer != null) {
                ResultSink asked = early != null ? early : answer.writerFor(planned.answerShape());
                ResultSink sink = holdingTheWalksContract(asked, columns);
                opened = sink;
                sink.columns(columns);
            }
        }

        /** {@code sink} holding the cardinality the walk holds on a statement's answer (JudgePlans.streamResult): a
         *  value of at most one row answers no more, a required one at least one, a to-one reader exactly one; a
         *  constant the walk folds and answers as it is. */
        private ResultSink holdingTheWalksContract(ResultSink sink, List<ExecutionPlan.Column> columns) {
            if (!planned.sendsTheAnswer()) {
                return sink;
            }
            return switch (planned.answerShape()) {
                case VALUE -> {
                    ExecutionPlan.Multiplicity m = columns.get(0).multiplicity();
                    Integer upper = m.upper();
                    yield com.legend.testexec.SideShapes.holding(sink, upper != null && upper <= 1, m.lower(),
                            m.text());
                }
                // a relation's toOne() is the database's to check (D2, 2026-11-07: ToOneGuard in the plan's SQL)
                case RELATION -> sink;
                // a graph fetch's objects, one per row (the query program's answer since 2026-11-06, the stress
                // lanes' service queries): the product's streaming graph root, no cardinality the walk held on it
                case OBJECTS -> sink;
            };
        }

        @Override
        public void batch(Batch batch) throws IOException {
            if (opened != null) {
                opened.batch(batch);
            }
        }

        @Override
        public void end() throws IOException {
            if (opened != null) {
                opened.end();
            }
        }

        @Override
        public void seeded(int step, List<Boolean> answeredRows) {
            com.legend.testexecutionplan.Edge e = edge;
            if (!e.records()) {
                return;   // lite's own rules: nothing planned for the edge, no ledger
            }
            List<com.legend.testexecutionplan.Extension> texts = planned.extensionsByStep().get(step);
            if (texts == null && systemStore(step)) {
                // the graph's system store's seeds are no body's: the walk's ledger recorded none of them
                return;
            }
            if (texts == null) {
                throw new IllegalStateException("seed step " + step + " of a moved body ran " + answeredRows.size()
                        + " statement(s) with no ledger texts planned at it");
            }
            e.seeded(texts, answeredRows);
        }

        @Override
        public void writing(int step) {
            run.writing();
        }

        @Override
        public void effectRan(int step) {
            // the census counts the effect's statements from the plan's own step (its script), whatever the rules
            if (!(planned.steps().get(step) instanceof TestPlan.Run r
                    && r.node() instanceof ExecutionPlan.Effect effect && effect.script() != null)) {
                throw new IllegalStateException("effect step " + step + " of a moved body is no scripted effect of the"
                        + " plan");
            }
            for (int i = 0; i < effect.script().statements().size(); i++) {
                Census.inc(Census.Key.EFFECTS_IN_SCRIPT);
            }
            com.legend.testexecutionplan.Edge e = edge;
            if (e.records()) {
                List<com.legend.testexecutionplan.Extension> texts = planned.extensionsByStep().get(step);
                if (texts == null) {
                    throw new IllegalStateException("effect step " + step + " of a moved body ran with no ledger texts"
                            + " planned at it");
                }
                e.effectRan(texts);
            }
        }
    }

}
