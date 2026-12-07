// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testing;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.compiler.element.ModelContext;
import com.legend.testexecutionplan.AssertListener;
import com.legend.exec.Sessions;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

/**
 * A TEST BODY run through the one entry for a program ({@link Execution#runProgram}; the result boundary program's
 * track B, B2) for the tests OF the body driver's judging -- the assert arms, the verdict channel, the effect natives,
 * instance identity (track T, 2026-10-29): the body typed once, run on the caller's connection, every verdict the
 * platform reports kept in order. A test of a VALUE reads the product's output instead ({@link Lean}); a test of a
 * verdict reads what the platform judged, exactly as the corpus runner does: the body typed by the one front door
 * ({@code Compiler.resolveQuery}, then {@code queryResolved}), as the old door and the corpus runner type it. Test
 * code only.
 */
public final class Program {

    private Program() {
    }

    /** One verdict the platform reported: the assert's name, whether it passed, its detail. */
    public record Verdict(String name, boolean pass, @com.legend.base.Nullable String detail) {
    }

    /** What a program left: its verdicts in order, and the last statement's side read through the twin's reader
     *  ({@link Lean#of}); null for a body whose last statement answers nothing. */
    public record Report(List<Verdict> verdicts, Lean.@com.legend.base.Nullable Result last) {

        /** Every verdict passed and there was at least one. */
        public boolean passed() {
            return !verdicts.isEmpty() && verdicts.stream().allMatch(Verdict::pass);
        }

        /** The last statement's side, which must exist. */
        public Lean.Result side() {
            if (last == null) {
                throw new AssertionError("the body's last statement answered nothing");
            }
            return last;
        }
    }

    /** {@code body} (a lambda text: {@code |assertEquals(1, 1)} or {@code {|let x = 1; assert(...);}}) over
     *  {@code model}, on {@code runtime}, on the caller's connection {@code c}, with the platform's default options. */
    public static Report run(String model, String body, @com.legend.base.Nullable String runtime, Connection c) {
        return run(model, body, runtime, c, ExecuteOptions.NONE.withJudgeMode(laneJudge()));
    }

    /** The platform's default options, a body's judge the lane's: the base an edge test sets its plan style on
     *  ({@code testing.EdgeProgram.upstream()}, Phase 7's build half, 2026-11-17: the product's test harness names no
     *  edge class). */
    public static ExecuteOptions defaults() {
        return ExecuteOptions.NONE.withJudgeMode(laneJudge());
    }

    /** The lane's judge for a body whose test names none ({@code -Dlegend.test.judge=HOST|DATABASE|BOTH}; both judges
     *  with no property, the product's default since 2026-12-06 -- the user, "Flip / CI - okay": until then the host's,
     *  and a judge matrix of lanes ran the packages again under DATABASE and BOTH): core's tests of verdicts run under each judge alone and under both, as channel B's suites
     *  do (the core parity program, 2026-11-03: the user's "100% parity on host+database on our core tests"). A test
     *  that passes its own options keeps its own judge. */
    public static com.legend.testplan.PlanningOptions.JudgeMode laneJudge() {
        return com.legend.testplan.PlanningOptions.JudgeMode.valueOf(System.getProperty("legend.test.judge", "BOTH"));
    }

    /** The last statement's side of {@code body} run through the program entry, read through the twin's reader: for
     *  a body only the program entry runs (a read of the system metamodel store, a DDL native, a staged let). */
    public static Lean.Result last(String model, String body, @com.legend.base.Nullable String runtime, Connection c) {
        return run(model, body, runtime, c).side();
    }

    /** {@link #last(String, String, String, Connection)} with the caller's execute {@code options}. */
    public static Lean.Result last(String model, String body, @com.legend.base.Nullable String runtime, Connection c,
            ExecuteOptions options) {
        return run(model, body, runtime, c, options).side();
    }

    /** {@link #run(String, String, String, Connection)} with the caller's execute {@code options} (a judge mode). */
    public static Report run(String model, String body, @com.legend.base.Nullable String runtime, Connection c,
            ExecuteOptions options) {
        return run(model, body, runtime, c, options, com.legend.testexec.NoEdgeRun.NONE);
    }

    /** {@link #run(String, String, String, Connection, ExecuteOptions)} heard by {@code edgeRun}: the product's
     *  {@code NoEdgeRun.NONE}, or the edge's run for a test of the compatibility rules (an edge test, census C1's K14). */
    public static Report run(String model, String body, @com.legend.base.Nullable String runtime, Connection c,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun) {
        return run(model, body, runtime, c, options, edgeRun, liteDoor(options));
    }

    /** {@link #run(String, String, String, Connection, ExecuteOptions, com.legend.testexec.EdgeRun)} with the body
     *  passed through {@code door} once it is typed, before it is planned: the product's harness the body itself, the
     *  edge's ({@link EdgeProgram}) the compatibility edge's test-body door (B3 step 2, 2026-11-24). */
    public static Report run(String model, String body, @com.legend.base.Nullable String runtime, Connection c,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun,
            java.util.function.UnaryOperator<com.legend.TypedQuery> door) {
        return run(Compiler.compileModel(LaneFloor.model(model, c)), body, runtime,
                com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(c)), options, edgeRun, door);
    }

    /** {@code body} run with a session of its own per use, each opened on the platform's database (isolated BOTH: a
     *  connection's declared test data is a load each judge's plan makes on its own session, as JudgesOnPlansTest's;
     *  PR #118 fix round, 2026-11-18). */
    public static Report runFresh(String model, String body, @com.legend.base.Nullable String runtime,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun) {
        return runFresh(model, body, runtime, com.legend.database.Databases.PLATFORM, options, edgeRun);
    }

    /** {@link #runFresh(String, String, String, ExecuteOptions, com.legend.testexec.EdgeRun)} with the body passed
     *  through {@code door} before it is planned ({@link #run(String, String, String, Connection, ExecuteOptions,
     *  com.legend.testexec.EdgeRun, java.util.function.UnaryOperator)}). */
    public static Report runFresh(String model, String body, @com.legend.base.Nullable String runtime,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun,
            java.util.function.UnaryOperator<com.legend.TypedQuery> door) {
        return run(Compiler.compileModel(model), body, runtime, new com.legend.exec.SessionSource.Fresh(
                com.legend.testbackend.TestBackends.of(com.legend.database.Databases.PLATFORM)::open), options, edgeRun,
                door);
    }

    /** {@link #runFresh(String, String, String, ExecuteOptions, com.legend.testexec.EdgeRun)}, each session opened on
     *  {@code database}. */
    public static Report runFresh(String model, String body, @com.legend.base.Nullable String runtime,
            com.legend.model.ConnectionDefinition.DatabaseType database, ExecuteOptions options,
            com.legend.testexec.EdgeRun edgeRun) {
        return run(Compiler.compileModel(model), body, runtime,
                new com.legend.exec.SessionSource.Fresh(com.legend.testbackend.TestBackends.of(database)::open), options,
                edgeRun, liteDoor(options));
    }

    /** {@code body} PLANNED over {@code model}, typed as {@link #run} types it, never run: the test plan, its data. */
    public static com.legend.testexecutionplan.TestPlan plan(String model, String body,
            @com.legend.base.Nullable String runtime, ExecuteOptions options) {
        ModelContext ctx = Compiler.compileModel(model);
        com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(body);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                        ? lf.body() : List.of(parsed);
        return TestExecution.planBody(liteDoor(options).apply(Compiler.queryResolved(ctx,
                Compiler.resolveQuery(statements, new com.legend.model.ImportScope(List.of()), ctx))), runtime, options);
    }

    /** Lite's own door for a run with no door of its own: the body typed in lite's edition, for {@code options} that
     *  plan with the product's connection data. Options with another door's connection data are refused by name: that
     *  door types the body, and its caller hands its admit ({@link #run(String, String, String, Connection,
     *  ExecuteOptions, com.legend.testexec.EdgeRun, java.util.function.UnaryOperator)}). Build 4, 2026-12-04: until
     *  then the edition was read off the options' style, through the planner's {@code Edition}, and the planner refused
     *  a body typed in another door's edition; the style is connection data now, which names no edition. */
    public static java.util.function.UnaryOperator<com.legend.TypedQuery> liteDoor(ExecuteOptions options) {
        if (!options.planning().style().equals(com.legend.database.PlanStyle.PRODUCT)) {
            throw new IllegalArgumentException("a run planned with another door's connection data is typed by that door:"
                    + " hand its admit");
        }
        return Lean.Door.LITE::typed;
    }

    private static Report run(ModelContext ctx, String body, @com.legend.base.Nullable String runtime,
            com.legend.exec.SessionSource sessions, ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun,
            java.util.function.UnaryOperator<com.legend.TypedQuery> door) {
        List<Verdict> verdicts = new ArrayList<>();
        AssertListener listener = new AssertListener() {
            @Override
            public void verdict(String assertName, boolean pass, @com.legend.base.Nullable String detail) {
                verdicts.add(new Verdict(assertName, pass, detail));
            }
        };
        // typed as the old door and the corpus runner type a body (Compiler.resolveQuery: the names, the statement
        // splice, the desugars; then queryResolved), never by Compiler.query alone (the T-b audit's finding 7)
        com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(body);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                        ? lf.body() : List.of(parsed);
        com.legend.protocol.spec.ValueSpecification resolved = Compiler.resolveQuery(statements,
                new com.legend.model.ImportScope(List.of()), ctx);
        // the body's last statement streams to the twin's capturing sink (lite's JSON rows), read back by the one
        // reader a query's answer is read by (the doors, 2026-10-29; until then the collected side re-read here)
        java.io.StringWriter out = new java.io.StringWriter();
        Lean.Capturing sink = new Lean.Capturing(out);
        TestExecution.runProgram(door.apply(Compiler.queryResolved(ctx, resolved)), runtime, sessions, listener, edgeRun,
                options, new com.legend.result.Output.Rows(sink));
        return new Report(List.copyOf(verdicts), sink.answered());
    }
}
