// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.test;


import com.legend.Compiler;
import com.legend.testdoor.TestExecution;
import com.legend.testdoor.ExecuteOptions;
import com.legend.compiler.element.ModelContext;
import com.legend.testexecutionplan.AssertListener;
import com.legend.model.ImportScope;
import com.legend.protocol.spec.CBoolean;
import com.legend.protocol.spec.ValueSpecification;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * THE PURE TEST RUNNER — runs a discovered {@link PureTests.TestCase} through
 * the platform and returns one {@link Result}: PASS, FAIL or SKIPPED, the
 * number of verdicts reached, and the reason. Product surface (upstream
 * boundary batch 7a, 2026-09-11): the rules below are the engine's own test
 * framework's, implemented here from the spec; none of them mentions a
 * checkout. The corpus harness is one caller; a user with
 * {@code <<test.Test>>} functions is another.
 *
 * <p>The rules:
 * <ul>
 *   <li>one database SESSION per package ({@link Sessions#open}); the package's
 *       setups — the caller's shared setups, then every {@code BeforePackage}
 *       of a package that prefixes it, outermost first — run once per session,
 *       through the platform; a setup the platform derives as having no
 *       statement effects is INERT and never runs ({@link #inertSetups});</li>
 *   <li>a setup that fails FAILS every test depending on it, named
 *       (the engine's suite scores each BeforePackage as a test case of its own);</li>
 *   <li>a body that seeds its own inline data runs on a PRIVATE workspace, not
 *       the session (the platform's {@link ProgramFacts#seedsInlineCsv});</li>
 *   <li>the body is resolved, typed and executed through the ONE production
 *       entry ({@link Execution#runProgram}); every assert the platform
 *       adjudicates is a verdict; the first failed assert is the reason;</li>
 *   <li>a body that reaches NO verdict function is SKIPPED, with that said —
 *       it proves nothing and is never a pass; a body that calls a verdict
 *       function the platform did not adjudicate is a FAIL.</li>
 * </ul>
 */
public final class PureTestRunner implements AutoCloseable {

    /** How a session is opened (DuckDB in memory, H2, …): a session the runner OWNS -- closing it closes what it
     *  opened ({@code Sessions.owned}; a test backend's {@code openSession}). D68, 2026-10-30: until then a
     *  connection, which the runner closed itself. */
    @FunctionalInterface
    public interface Sessions {
        com.legend.exec.Sessions.Session open();
    }

    public enum Status { PASS, FAIL, SKIPPED }

    /** One adjudicated assert, with what the platform reported BEFORE it
     *  decided: {@code declinedReason} when the rows leg was declined to the
     *  text channel (the arm's own vocabulary), {@code refereeOutcome} when a
     *  referee judged the rows leg (MATCH / DIVERGED / …), {@code
     *  unjudgedReason} when the database judge declined the shape (the
     *  verdict is then a failure) — each may be set; null means the event
     *  did not happen for this assert. */
    public record Verdict(String assertName, boolean pass,
            @com.legend.base.Nullable String declinedReason, @com.legend.base.Nullable String refereeOutcome,
            @com.legend.base.Nullable String unjudgedReason) {
    }

    /** One test's outcome with its reason and its verdict log.
     *  {@code refereeMatched}: a referee reported MATCH at any point of the run
     *  (the differential witness — counted even when the assert it preceded
     *  was then declined, or never followed by a verdict). */
    public record Result(String fqn, Status status, List<Verdict> verdicts, String reason,
            boolean refereeMatched) {
        public Result(String fqn, Status status, List<Verdict> verdicts, String reason) {
            this(fqn, status, verdicts, reason, false);
        }

        public Result {
            verdicts = List.copyOf(verdicts);
        }

        public boolean pass() {
            return status == Status.PASS;
        }

        public int verdictCount() {
            return verdicts.size();
        }
    }

    private static final ValueSpecification INERT_SETUP = new CBoolean(true);

    private final ModelContext ctx;
    private final String runtimeFqn;
    private final Sessions sessions;
    private final List<String> sharedSetups;
    private final Map<String, List<String>> setupsByPackage;
    private final TestObserver observer;

    private com.legend.exec.Sessions.@com.legend.base.Nullable Session sessionConn;
    private @com.legend.base.Nullable String sessionPkg;
    private final Set<String> setupsDone = new LinkedHashSet<>();
    /** Each setup's resolved program (or {@link #INERT_SETUP}) — derived once. */
    private final Map<String, ValueSpecification> setupPrograms = new HashMap<>();
    private final Set<String> inertSetups = new LinkedHashSet<>();
    /** The setups whose effects were read and found (once per setup: B1a's audit, N4). */
    private final Set<String> effectfulSetups = new LinkedHashSet<>();

    /**
     * @param ctx            the compiled model the tests live in (with its execution overlay)
     * @param runtimeFqn     the runtime the bodies execute against: a test executes on its declared
     *                       connection, as any query does (a storeless model's: the tests' {@code testbackend.StorelessRuntime})
     * @param sessions       how a package session opens (a session the runner owns)
     * @param sharedSetups   zero-parameter functions every package's session runs first
     *                       (a corpus-wide fixture); may be empty
     * @param setupsByPackage {@code BeforePackage} functions by package ({@link PureTests.Discovery})
     * @param observer       the caller's instruments, or {@link TestObserver#NONE}
     */
    public PureTestRunner(ModelContext ctx, String runtimeFqn, Sessions sessions,
            List<String> sharedSetups, Map<String, List<String>> setupsByPackage, TestObserver observer) {
        this(ctx, runtimeFqn, sessions, sharedSetups, setupsByPackage, observer, ExecuteOptions.NONE);
    }

    /** @param judging the run's assert judge, as the door's options carry it: every test's own options take its judge
     *                 mode (one mode per run; the runner names no planning type, B4: 2026-11-09) */
    public PureTestRunner(ModelContext ctx, String runtimeFqn, Sessions sessions,
            List<String> sharedSetups, Map<String, List<String>> setupsByPackage, TestObserver observer,
            ExecuteOptions judging) {
        this.ctx = ctx;
        this.runtimeFqn = runtimeFqn;
        this.sessions = sessions;
        this.sharedSetups = List.copyOf(sharedSetups);
        this.setupsByPackage = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(setupsByPackage));
        this.observer = observer;
        this.judging = judging;
    }

    private final ExecuteOptions judging;

    /** {@code options} as this runner's bodies are planned: over the preloaded catalog where the run's options say so
     *  ({@code judging}: the corpus's, 2026-12-01, {@code TestExecution.preloadCatalog}). */
    private ExecuteOptions overCatalog(ExecuteOptions options) {
        return judging.catalogPreloaded() ? options.withCatalogPreloaded() : options;
    }

    /** The setups the platform derived as INERT (no statement effects) and
     *  so never ran — a caller pins the count: an effect analysis that wrongly
     *  reads a seeding setup as inert would silently unseed its package. */
    public Set<String> inertSetups() {
        return Collections.unmodifiableSet(inertSetups);
    }

    /** A setup program the caller derived itself (the corpus's shared fixture
     *  units are typed apart, before discovery); the runner takes it as-is. */
    public void registerSetup(String fqn, ValueSpecification resolved) {
        setupPrograms.put(fqn, resolved);
    }

    // ---- SESSION + SEED ---------------------------------------------------

    private void beginSession(String pkg) {
        endSession();
        sessionConn = sessions.open();
        observer.sessionBegan(pkg, sessionConn);
        sessionPkg = pkg;
        setupsDone.clear();
        deriveSetups(pkg);
    }

    /** Close the current package session, if any. */
    public void endSession() {
        observer.sessionEnding();
        if (sessionConn != null) {
            try {
                sessionConn.close();
            } catch (com.legend.error.DataError ignored) {
                // a session that fails to close cannot poison the next
            }
        }
        sessionConn = null;
        sessionPkg = null;
    }

    @Override
    public void close() {
        endSession();
    }

    /** The setups a package inherits: the shared fixture units and every
     * BeforePackage of a package that prefixes it, outermost first. */
    private List<String> setupCandidates(String pkg) {
        List<String> candidates = new ArrayList<>(sharedSetups);
        List<String> pkgs = new ArrayList<>(setupsByPackage.keySet());
        pkgs.sort(java.util.Comparator.comparingInt(String::length));
        for (String p : pkgs) {
            if (pkg.equals(p) || pkg.startsWith(p + "::")) {
                candidates.addAll(setupsByPackage.get(p));
            }
        }
        return new ArrayList<>(new LinkedHashSet<>(candidates));
    }

    /** A setup's resolved program is a fact about the MODEL: resolved once per setup, at session start -- so nothing
     * resolves between a test's own resolution and its execution. Its effect verdict is read once, where its door first
     * admits it, in its code's edition ({@link #runSetups}; B1a of the one-edition program, 2026-12-06). */
    private void deriveSetups(String pkg) {
        for (String fqn : setupCandidates(pkg)) {
            deriveSetup(fqn);
        }
    }

    private ValueSpecification deriveSetup(String fqn) {
        return setupPrograms.computeIfAbsent(fqn, f ->
            // A SETUP'S ANSWER IS READ BY NOBODY (piece 2(b), the user's decision 4, 2026-12-06: a connection or runtime
            // is refused wherever its answer is read): the fixture's program calls the setup as a statement before its
            // last, a literal, so a setup returning its Runtime plans no answer. Written through the parser, as any
            // program is (no protocol node built by hand). The resolved program alone: whether it is inert is read where
            // its door admits it, in its code's edition (runSetups; B1a of the one-edition program, 2026-12-06: until
            // then here, typed with no edition's reading, SpecCompiler.unchecked, deleted)
            Compiler.resolveQuery(
                    ((com.legend.protocol.spec.LambdaFunction) Compiler.parseQuery("{|" + spelled(f) + "(); true;}"))
                            .body(),
                    new ImportScope(List.of()), ctx));
    }

    /** {@code fqn} as Pure's grammar spells it: each element of its path that is no plain identifier quoted
     *  ({@code 'a name'}, its quotes and backslashes escaped), so a setup whose name needs quoting still parses. */
    static String spelled(String fqn) {
        StringBuilder out = new StringBuilder();
        for (String element : fqn.split("::", -1)) {
            if (out.length() > 0) {
                out.append("::");
            }
            out.append(element.matches("[A-Za-z_][A-Za-z0-9_$]*") ? element
                    : "'" + element.replace("\\", "\\\\").replace("'", "\\'") + "'");
        }
        return out.toString();
    }

    /** The setup {@code call} run on {@code target} as a fixture (track C, 2026-10-29: the setup's body typed once):
     *  planned whole, then run with its statements counted as seeding (slice 5, 2026-11-09: the run's origin is passed,
     *  where a thread-scoped SEED mark around the program counted them until then). */
    private void runSetup(com.legend.TypedQuery admitted, com.legend.exec.Sessions.Session target,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun) {
        // a setup asserts nothing, so it hears no appeal; it is heard by the body's own hook, which goes with the run's
        // style (census C1, the orchestrator's ruling of 2026-11-17: one choice per run)
        TestExecution.runFixture(TestExecution.planBody(admitted, runtimeFqn, options), target, edgeRun, options);
    }

    private List<String> runSetups(PureTests.TestCase t, com.legend.exec.Sessions.Session conn, boolean shared,
            ExecuteOptions options, com.legend.testexec.EdgeRun edgeRun, Audience audience) {
        List<String> failures = new ArrayList<>();
        for (String fqn : setupCandidates(t.pkg())) {
            if (shared && setupsDone.contains(fqn)) {
                continue;
            }
            ValueSpecification call = java.util.Objects.requireNonNull(
                    setupPrograms.get(fqn), "setup derived at session start");
            if (call == INERT_SETUP) {
                continue;
            }
            try {
                // admitted by the test's door, in its code's edition; a setup with no statement effects is INERT and
                // never runs, read once on the admitted program (B1a, 2026-12-06: until then at session start, with no
                // edition's reading)
                com.legend.TypedQuery admitted = audience.admitted(Compiler.queryResolved(ctx, call));
                // read once per setup (B1a's audit, N4): an effectful setup's verdict kept for the tests after
                if (!effectfulSetups.contains(fqn)) {
                    if (!com.legend.testdoor.TestExecution.statementEffects(admitted)) {
                        setupPrograms.put(fqn, INERT_SETUP);
                        inertSetups.add(fqn);
                        continue;
                    }
                    effectfulSetups.add(fqn);
                }
                // the fixture's statements counted under SEED: the program's own mark (TestExecution.runFixture's
                // origin); a package-start fixture keeps the engine's own rule -- the later one wins the name
                runSetup(admitted, conn, options, edgeRun);
                if (shared) {
                    setupsDone.add(fqn);
                }
            } catch (RuntimeException e) {
                failures.add("setup " + fqn + "() => " + whole(e.getMessage()));
            }
        }
        return failures;
    }

    // ---- RUN + JUDGE --------------------------------------------------------

    /** CENSUS (block-compiler homework 2026-09-21): every run body's shape
     * ({@link ProgramFacts#shape()}) by test — read by the corpus lanes. */
    private final java.util.Map<String, String> bodyShapes = new java.util.HashMap<>();

    public @com.legend.base.Nullable String bodyShape(String fqn) {
        return bodyShapes.get(fqn);
    }

    /** Run one test: its package session (opened on demand), its setups once,
     *  its body through the platform, one result. */
    public Result run(PureTests.TestCase t) {
        observer.testStarted(t);
        // the test's audience: its options, its run hook and its door together (B3 step 2b, 2026-11-24)
        Audience audience = observer.audience(t);
        if (!t.pkg().equals(sessionPkg)) {
            beginSession(t.pkg());
        }
        List<ValueSpecification> body = t.fn().body();
        // the platform's facts about the program decide the session: a test
        // that seeds inline CSV data gets a private workspace
        ValueSpecification resolved;
        com.legend.TypedQuery admitted;
        com.legend.testexecutionplan.BodyFacts facts;
        try {
            resolved = Compiler.resolveQuery(List.copyOf(body), t.imports(), ctx);
        } catch (RuntimeException e) {
            return new Result(t.fqn(), Status.FAIL, List.of(), "resolve: " + whole(e.getMessage()));
        }
        try {
            // the body's facts as the test planner states them, data: the record its plan carries (C5-J item 2,
            // 2026-11-15: until then the planner's ProgramFacts, read here)
            // (the body as the observer's audience reads it: B3 step 2, 2026-11-24, the edge's test-body door) -- typed
            // and admitted ONCE, its facts and its plan both read off it (2026-12-01: each was typed and admitted again,
            // and a compatibility door's admission reads through the body's helpers, B8: about half the corpus's time)
            admitted = audience.admitted(Compiler.queryResolved(ctx, resolved));
            facts = TestExecution.facts(admitted);
        } catch (RuntimeException e) {
            if (System.getenv("LEGEND_LITE_STACKS") != null) {
                e.printStackTrace();   // the typing phase, under the same flag as execution
            }
            return new Result(t.fqn(), Status.FAIL, List.of(), "type: " + whole(e.getMessage()));
        }
        bodyShapes.put(t.fqn(), facts.shape());
        boolean shared = !facts.seedsInlineCsv();
        observer.privateWorkspace(!shared);
        com.legend.exec.Sessions.Session conn = shared ? java.util.Objects.requireNonNull(sessionConn, "session") : sessions.open();
        ExecuteOptions options = overCatalog(audience.options(shared).judgedAs(judging));
        com.legend.testexec.EdgeRun referee = audience.edgeRun();
        try {
            // a setup that fails FAILS every test depending on it: the engine's
            // suite scores each BeforePackage function as a test case of its own,
            // so a failure there is scored, never tolerated; a body judged on a
            // half-seeded session is no verdict
            List<String> setupFailures = runSetups(t, conn, shared, options, referee, audience);
            if (!setupFailures.isEmpty()) {
                return new Result(t.fqn(), Status.FAIL, List.of(),
                        "setup failed: " + String.join("; ", setupFailures));
            }
            return judge(t, admitted, facts, conn, options, referee, audience);
        } finally {
            observer.privateWorkspace(false);
            observer.bodyFinished(t, shared, options);
            if (!shared) {
                try {
                    conn.close();
                } catch (com.legend.error.DataError ignored) {
                    // private workspace; nothing depends on it after this
                }
            }
        }
    }

    private Result judge(PureTests.TestCase t, com.legend.TypedQuery admitted,
            com.legend.testexecutionplan.BodyFacts facts,
            com.legend.exec.Sessions.Session conn, ExecuteOptions options, com.legend.testexec.EdgeRun referee,
            Audience audience) {
        boolean effectful = facts.effects();
        List<Verdict> verdicts = new ArrayList<>();
        List<String> failedAsserts = new ArrayList<>();
        // the arm reports a decline/referee BEFORE it decides: the mark applies
        // to the upcoming verdict (index verdicts.size())
        Map<Integer, String> declinedAhead = new HashMap<>();
        Map<Integer, String> refereedAhead = new HashMap<>();
        Map<Integer, String> unjudgedAhead = new HashMap<>();
        boolean[] refereeMatched = {false};
        observer.bodyStarting(conn, effectful);
        boolean passed = false;
        try {
            String failure = null;
            com.legend.testexecutionplan.TestPlan planned = null;
            try {
                // the body planned whole, nothing told to anyone; then run, its listener told each verdict at its
                // turn (2026-11-10: no fixture is provided between the halves -- the corpus's and the stress lanes'
                // verdicts measured unmoved without one, census M9)
                // (the audience's reads before the body, B3 step 2b: deleted 2026-11-28 with the print rule -- a
                // printed side is fetched by the body's own statement and printed where the judge is handed it)
                planned = TestExecution.planBody(admitted, runtimeFqn, options);
                TestExecution.runBody(planned, conn,
                        new AssertListener() {
                            @Override
                            public void verdict(String name, boolean pass, @com.legend.base.Nullable String detail) {
                                int i = verdicts.size();
                                verdicts.add(new Verdict(name, pass,
                                        declinedAhead.get(i), refereedAhead.get(i),
                                        unjudgedAhead.get(i)));
                                if (!pass) {
                                    failedAsserts.add("#" + verdicts.size() + " " + name
                                            + (detail == null ? "" : ": " + whole(detail)));
                                }
                                observer.verdict(name, pass, detail);
                            }

                            @Override
                            public void declined(String name, String reason) {
                                declinedAhead.put(verdicts.size(), reason);
                                observer.declined(name, reason);
                            }

                            @Override
                            public void unjudged(String name, String reason) {
                                unjudgedAhead.put(verdicts.size(), reason);
                            }

                            @Override
                            public void refereed(String name, String outcome) {
                                refereedAhead.put(verdicts.size(), outcome);
                                if ("MATCH".equals(outcome)) {
                                    refereeMatched[0] = true;
                                }
                                observer.refereed(name, outcome);
                            }

                        },
                        referee, options, null);
            } catch (RuntimeException e) {
                if (System.getenv("LEGEND_LITE_STACKS") != null) {
                    e.printStackTrace();
                }
                failure = e.getClass().getSimpleName() + ": " + whole(e.getMessage());
            }
            if (failure == null && !failedAsserts.isEmpty()) {
                failure = "assert " + failedAsserts.get(0);
            }
            // whether the body reaches a verdict: the plan's own fact (planned, since nothing failed)
            if (failure == null && verdicts.isEmpty() && java.util.Objects.requireNonNull(planned).facts().verdicts()) {
                failure = "no verdict: the body calls an assert the platform did not adjudicate";
            }
            if (failure != null) {
                return new Result(t.fqn(), Status.FAIL, verdicts, failure, refereeMatched[0]);
            }
            passed = true;
            observer.bodyPassed(conn, effectful);
            if (verdicts.isEmpty()) {
                // the plan's facts().verdicts() is false here: the program reaches no
                // verdict function — nothing was proved
                return new Result(t.fqn(), Status.SKIPPED, verdicts,
                        "no assertion reachable (the program calls no verdict function)", refereeMatched[0]);
            }
            return new Result(t.fqn(), Status.PASS, verdicts, verdicts.size() + " verdict(s)", refereeMatched[0]);
        } finally {
            if (!passed) {
                observer.bodyFailed(conn, effectful);
            }
        }
    }

    /** The platform's message, WHOLE, on one line: a runner never truncates
     * what the platform said; lines join with {@code " | "} so every failure
     * stays one greppable line. */
    public static String whole(@com.legend.base.Nullable String s) {
        if (s == null) {
            return "null";
        }
        return s.strip().replaceAll("\\s*\\R\\s*", " | ");
    }
}
