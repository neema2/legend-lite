// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdoor;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.exec.SessionSource;
import com.legend.exec.Sessions;
import com.legend.exec.StatementOrigin;
import com.legend.result.Output;
import com.legend.testexec.EdgeRun;
import com.legend.testexec.TestRunner;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testplan.TestPlanner;

/**
 * THE TEST BODY'S DOOR (the plan-as-data design's slice 5, 2026-11-09; {@code Execution}'s test half until then): a
 * test body planned whole by the test planner ({@link TestPlanner}, which never touches a database), and its test plan
 * run by the test runner ({@link TestRunner}, which plans nothing). The one class that sees both halves
 * ({@code ArchitectureTest.onlyTheDoorSeesBothHalves}); each method is one planning call and one run call, or one of
 * them -- no logic, no state ({@code SystemArchitectureTest.theDoorsOnlyCompose}). Its own library
 * ({@code //test-runner:test_execution}, {@code //core:test_execution} until step 9's S5): the product's door
 * ({@link Execution}) carries none of the test's machinery.
 *
 * <p>EACH CALL IS ONE EXECUTION (a body run, or a fixture run; the user's ruling of 2026-11-12, "Do the exec id as part
 * of C"): the door mints its id ({@code java.util.UUID.randomUUID}) and hands it to exec, which binds it to the
 * statements' stamps and tells it to the listener, and makes no value of its own
 * ({@code SystemArchitectureTest.execMakesNoValueOfItsOwn}). No caller supplies an id.
 */
public final class TestExecution {

    private TestExecution() {
    }

    /**
     * THE ONE ENTRY FOR A PROGRAM (track B's B2, 2026-10-29): a test body -- lets, effects, asserts, a value -- typed
     * once, planned whole ({@link #planBody}), then run ({@link TestRunner#runOpening}) on the session {@code sessions}
     * opens for the target the plan names (its runtime's), every assert's verdict told to {@code listener} at its turn,
     * the run {@code referee} hearing the compatibility appeals (the edge's, or {@code NoEdgeRun.NONE}: census C2, 2026-11-17), the last statement's answer, where
     * a caller wants it, streamed to {@code answer} (a format and a stream, or the caller's receiver: data, 2026-11-09). No fixture is provided between the plan and the run: a
     * caller whose appeals read another package's store plans and runs the two halves itself ({@link #planBody},
     * {@link #runBody}), providing them between.
     */
    public static void runProgram(TypedQuery typed, @Nullable String runtimeFqn, SessionSource sessions,
            @Nullable AssertListener listener, EdgeRun referee, ExecuteOptions options,
            @Nullable Output answer) {
        TestRunner.runOpening(TestPlanner.plan(typed, runtimeFqn, options.planning()), sessions,
                options.stores(), options.edge(), listener, referee, answer, java.util.UUID.randomUUID());
    }

    /** {@link #runProgram(TypedQuery, String, SessionSource, AssertListener, EdgeRun, ExecuteOptions, Output)}
     *  with no answer wanted: the body's last statement answers nothing to anyone (the corpus's bodies, whose verdicts
     *  are the listener's). */
    public static void runProgram(TypedQuery typed, @Nullable String runtimeFqn, SessionSource sessions,
            @Nullable AssertListener listener, EdgeRun referee, ExecuteOptions options) {
        runProgram(typed, runtimeFqn, sessions, listener, referee, options, null);
    }

    /** A test body's FACTS, data, as the test planner states them over the body as given, before any rewrite (C5-J
     *  item 2, 2026-11-15; the C5-J audit's SHOULD 1): the same record the body's plan carries, for a caller that
     *  chooses the body's session before it is planned. Planning only, refused inside a run: the facts planner asks
     *  the run's wall first ({@code TestPlanner.facts}), since a door holds one planning call and no other statement
     *  ({@code SystemArchitectureTest.theDoorsOnlyCompose}). */
    public static com.legend.testexecutionplan.BodyFacts facts(TypedQuery typed) {
        return TestPlanner.facts(typed);
    }

    /** Whether a program's statements carry effects -- store writes, executions, test-data generation: the compiler's
     *  effect scan, statement by statement ({@code Compiler.hasStatementEffects} until step 9's S9, 2026-11-30), for a
     *  runner that runs such a body statement by statement. Planning only: one planning call. */
    public static boolean statementEffects(com.legend.protocol.spec.ValueSpecification resolved,
            com.legend.compiler.element.ModelContext ctx) {
        return com.legend.testplan.ProgramFacts.statementEffects(resolved, ctx);
    }

    /** THE CORPUS'S PRELOAD (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): {@code model}'s own rows
     *  committed, once, in the process's catalog that bodies on {@code runtimeFqn} read -- one planning call (the rows'
     *  registration, the load each such body's plan would place: {@code TestPlanner.catalogRegistration}) and one run
     *  call (exec's {@code SystemDatabase.preload}, which commits it; a model that adds no row to the platform's
     *  preloads none) -- and the proof that it ran, which alone lets a body's options skip the registration
     *  ({@link ExecuteOptions#withPreloadedCatalog}). For a runner made for ONE model whose bodies all read it (the
     *  relational corpus): a second model's preload in the process is refused by name. */
    public static PreloadedCatalog preloadCatalog(com.legend.compiler.element.ModelContext model, String runtimeFqn) {
        com.legend.exec.SystemDatabase.preload(TestPlanner.catalogRegistration(model, runtimeFqn));
        return new PreloadedCatalog(model, runtimeFqn);
    }

    /** A test body PLANNED WHOLE, with no session and nothing told to anyone (hole 4, 2026-11-08): run by
     *  {@link #runBody}. A body the program road does not plan is refused by name. */
    public static TestPlan planBody(TypedQuery typed, @Nullable String runtimeFqn, ExecuteOptions options) {
        return TestPlanner.plan(typed, runtimeFqn, options.planning());
    }

    /** {@code plan} RUN on {@code session} (the run half of {@link #runProgram}): its data alone decides what is sent
     *  and judged; each verdict told to {@code listener} at its turn; a held appeal decided after the run by the
     *  {@code referee}; the last statement's answer, where wanted, streamed to {@code answer} (a format and a stream, or the caller's receiver: data, 2026-11-09). */
    public static void runBody(TestPlan plan, Sessions.Session session, @Nullable AssertListener listener,
            EdgeRun referee, ExecuteOptions options, @Nullable Output answer) {
        TestRunner.run(plan, session, options.stores(), options.edge(), listener, referee, answer,
                StatementOrigin.OTHER, java.util.UUID.randomUUID());
    }

    /** A fixture's {@code plan} (a package's setup, planned by {@link #planBody}) run on {@code session}, its
     *  statements counted as seeding (the census's SEED). */
    public static void runFixture(TestPlan plan, Sessions.Session session, EdgeRun edgeRun, ExecuteOptions options) {
        TestRunner.run(plan, session, options.stores(), options.edge(), null, edgeRun, null, StatementOrigin.SEED,
                java.util.UUID.randomUUID());
    }
}
