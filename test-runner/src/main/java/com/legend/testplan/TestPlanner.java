// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;


import com.legend.testexecutionplan.TestCensus;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.TestPlan;
import com.legend.sql.dialect.SqlDialect;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

/**
 * THE TEST PLANNER (the plan-as-data design's slice 5, 2026-11-09: the planning half of the body router of the
 * test-is-the-product plan's R16, M5): a test body of a class the program road admits ({@link BodyClass}, a named rule
 * over its typed shape) PLANNED WHOLE into a test plan -- its asserts by its judge's planner, the whole by the test
 * door -- with no session opened and no statement sent (THE WALL's rule 2, {@code RunScope.plans}). A body no class
 * admits is refused by name (R14); there is no walk to fall back to (deleted 2026-11-06). The test door
 * ({@code TestExecution}) is its one caller; the plan's run is {@code testexec.TestRunner}'s.
 */
public final class TestPlanner {

    private TestPlanner() {
    }

    /** {@code typed} PLANNED whole for a session of its runtime's database (the door's {@code planBody}): the
     *  runtime's dialect chosen, an unread let made the statement it binds (the user's ruling, 2026-11-02), then
     *  {@link #plan(TypedQuery, String, SqlDialect, PlanningOptions)}. */
    public static TestPlan plan(TypedQuery typed, @Nullable String given, PlanningOptions options) {
        if (options.judgeMode() == PlanningOptions.JudgeMode.BOTH) {
            // both judges ISOLATED (the user's judge model, 2026-11-17): each plans the body alone, and their verdicts and
            // messages agree. Lite's own door alone chooses BOTH: a compatibility door's judge is the host's (A4 of the
            // compatibility program, stage A ratified by the user 2026-11-19; the reviewer's S3), held by the door
            // definition since the one-edition program's L8 (below)
            return planIsolated(typed, given, options);
        }
        // the body's facts over the body as given, BEFORE any rewrite below (the generator's planning, the unread lets
        // made statements, the lift): the record the test door's facts state, carried by the plan (the C5-J audit's
        // SHOULD 1, 2026-11-15: until then stated over the rewritten body, so an unread let or a generator's effect
        // read differently at the door and in the plan)
        com.legend.testexecutionplan.BodyFacts facts = facts(typed);
        // none given: the one runtime the body's from()s name (A5, PlanMaker.runtimeOf)
        String runtimeFqn = com.legend.planner.PlanMaker.runtimeOf(typed, given);
        // the dialect of the body's connection, on the session settings its door's connection data declares (2026-12-06:
        // the door hands them with the body's connections, TypedQuery.withConnectionData; a planning option until then)
        SqlDialect dialect = com.legend.database.Databases.dialect(com.legend.Compiler.executesOn(typed.context(),
                runtimeFqn));
        // (the run's plan text's check of the body, UpstreamPlans#check, which on lite's test door refused any plan handle
        // -- the plan an execute runs included -- and on the compatibility doors refused none: deleted 2026-12-04, the audit of build 3 of the one-edition program, its fix F1;
        // the planner's refusal, StepAfterInlining.checked, and the resolver refuse every handle the plan-execute
        // normalization does not consume, the same on every door)
        // a test-data generator the body binds planned first (B2d.2, 2026-11-11): its reads the values they are, so the
        // body is classed and planned as any other; its texts print a timestamp as its code's edition means (C13, the
        // one-edition program's L7, 2026-12-03: a fact on the generator's node; the style's two-form printing until then)
        return plan(withUnreadLets(GeneratedTestData.planned(typed, dialect, runtimeFqn)), runtimeFqn,
                dialect, options, facts);
    }

    // THE HOST JUDGE IS THE ONLY JUDGE IN COMPATIBILITY (rule 4 of the compatibility program's rules of record, the user's
    // words of 2026-11-19: "Host judge is only judge in compatibility, database and host both in product with carve out
    // that host is allowed to compare"; A4 of the compatibility program, stage A ratified by the user 2026-11-19). Until
    // 2026-12-02 this planner held it by asking the run's style who it was (refuseTheDatabaseJudgeInCompatibility: any
    // style but the product's refused a DATABASE or BOTH judge). The one-edition program's L8 (census C26, its link to the
    // audience) moved it onto the run's options: they carry the judges their door allows (PlanningOptions.judges, set by
    // the door that makes them -- compat.HarnessDoor, compat.EngineProjectAudience -- the host's alone at a compatibility
    // door), and options asking another are refused by name wherever they are made, a test runner's own judge included
    // (the independent audit of L8, finding 1). The rule's guards: HostOnlyCompatibilityTest (the options), compatibility's
    // HookRulingTest.theHostIsTheOnlyJudgeAtACompatibilityDoor and EngineProjectAudienceTest (the doors); this planner
    // plans the judge it is given, whatever the style.

    /** {@code typed} with each unread let the statement it binds: it runs at its turn, on every road. */
    private static TypedQuery withUnreadLets(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> program = com.legend.planner.LetPlanner.unreadAsStatements(body, typed.resolved(),
                typed.context());
        return program != body ? typed.withBody(program) : typed;
    }

    /**
     * BOTH JUDGES, ISOLATED (the user's judge model, 2026-11-17; (b')): the body planned by each judge alone, exactly as
     * that judge plans it by itself, the two plans held by one step at which the runner compares their verdicts and
     * messages. Neither plan sees the other: no host column in a database statement, no fused agreement. The planner's
     * answer under BOTH with lite's own rules.
     */
    static TestPlan planIsolated(TypedQuery typed, @Nullable String given, PlanningOptions options) {
        TestPlan host = plan(typed, given, options.withJudgeMode(PlanningOptions.JudgeMode.HOST));
        if (host.judge() != TestPlan.Judge.HOST || !host.facts().verdicts()) {
            // a body with no assert has nothing two judges could disagree on: planned once
            return host;
        }
        TestPlan database = plan(typed, given, options.withJudgeMode(PlanningOptions.JudgeMode.DATABASE));
        if (database.judge() != TestPlan.Judge.DATABASE) {
            // a body whose only asserts raise in the product's own statements (an in-body guard, a fail): the database
            // judge plans what the host plans, so there is one plan (the audit of e13a9c6d, 2026-11-23: such a body
            // was refused, an agreement of two host plans)
            return host;
        }
        TestPlan both = new TestPlan(List.of(), List.of(new TestPlan.Isolated(host, database)),
                TestPlan.Judge.AGREEMENT, java.util.Map.of(), host.answersLastVerdict(),
                host.session(), host.facts());
        // run as read back from its JSON (F1), as each half was
        return com.legend.testexecutionplan.TestPlanJson.readBack(both);
    }

    /**
     * {@code given} PLANNED WHOLE by the test door, its asserts by its judge's planner: lifted, classed, its environment
     * made -- with no run started, no session opened, no statement sent, and nothing told to anyone (hole 4,
     * 2026-11-08: planning is handed no listener and no referee, so what it decides reaches the caller only as the
     * plan's data, at its turn in the run). A body the program road does not plan is refused by name.
     */
    static TestPlan plan(TypedQuery given, @Nullable String runtimeFqn, SqlDialect dialect,
            PlanningOptions options, com.legend.testexecutionplan.BodyFacts facts) {
        PlanningOptions.JudgeMode mode = options.judgeMode();
        TypedQuery typed;
        BodyClass bodyClass;
        boolean systemRouted;
        HostAsserts host = null;
        // THE WALL's rule 2 (2026-11-06): the body is PLANNED -- lifted, classed, its environment made, its asserts
        // planned -- with no run started, no session opened and no statement sent, each refused by name (until then
        // only the asserts' planning was scoped, and the system database's session was opened just before it)
        try (var planning = com.legend.base.RunScope.plans("a test body")) {
            typed = lifted(given, options);
            // every judge plans its asserts on the program road, so the classes are one judge's rules whatever the mode
            bodyClass = runtimeFqn == null ? null : BodyClass.of(typed, runtimeFqn, true);
            // an assert program's asserts, planned by its judge before the program is (M6 the host's, M7 the
            // database's): a body holding an assert of a shape the judge's planner does not plan yet has none, and is
            // refused by name below (the walk that ran it is deleted; a named rule over its shape:
            // AssertVerdicts.planHost; the database arms answering null)
            boolean assertsPlanned = bodyClass == BodyClass.ASSERT_PROGRAM || bodyClass == BodyClass.FRAME_PROGRAM;
            // a SYSTEM-ROUTED assert program (M10a): every store it reads is the graph's system metamodel store, so
            // its asserts are planned on the system database's TARGET and its program's target is that database, whose
            // session the run's sessions source opens -- one per graph, which the plan's own seed step writes
            // (SystemRoutes.seeds; nothing is sent before the plan runs, and planning names no session: I3)
            systemRouted = bodyClass == BodyClass.ASSERT_PROGRAM
                    && BodyClass.systemRouted(typed, java.util.Objects.requireNonNull(runtimeFqn));
            BodyDriver.ExecEnv bodyEnv = runtimeFqn == null ? null
                    : BodyDriver.bodyEnv(typed, runtimeFqn, dialect, options);
            BodyDriver.ExecEnv env = bodyEnv;
            // (the check that a body was typed in its style's edition, C16a: deleted by build 4 of the one-edition
            // program, 2026-12-04 -- the style is connection data and carries no edition; the door that admits the
            // body sets it, TypedQuery.inEdition)
            if (systemRouted && carriesRows(typed)) {
                // a deliberate limit (the one-seam program's build 1 and its audit, 2026-12-04, the orchestrator's
                // ruling): an assert judged at the edge reads the rows it carries on the user's tables, and a verdict
                // step's sides run on one database, the system store's here -- refused by name, nothing sent
                throw new com.legend.error.NotImplementedException("the program road does not plan this body: an"
                        + " assert judged at the edge in a body routed to the system store is not judged -- the rows it"
                        + " reads are the user's tables");
            }
            if (systemRouted) {
                BodyDriver.ExecEnv on = java.util.Objects.requireNonNull(bodyEnv);
                com.legend.planner.SystemRoutes.Route route = BodyDriver.systemRouteOf(typed.context(),
                        java.util.Objects.requireNonNull(runtimeFqn));
                // named, never opened at planning: the run opens the catalog's session, and the program's seed step
                // registers the model's rows; the body written in the catalog's dialect (B4, 2026-11-11: DuckDB's for a
                // body on a server, whose engine-text appeals still read the user's tables on the body's own
                // environment, bodyEnv)
                env = on.onCatalogBody(route);
            }
            if (assertsPlanned) {
                // the body's own environment, the walk's: an engine-text assert of a system-routed body has its ARM
                // planned on it -- its appeal reads the user's tables on the body's session -- and its sides on the
                // program's (M10c item 10)
                BodyDriver.ExecEnv on = java.util.Objects.requireNonNull(env);
                String runtime = java.util.Objects.requireNonNull(runtimeFqn);
                // a frame program with no assert judges nothing: under the database judge ALONE it is refused by name
                // (census F2, 2026-12-06; AGENTS.md invariant 4) -- the database judge's planner composes frames into
                // verdict statements and splices none into an answer, and until then the host's planner planned it in
                // the database judge's place (2026-11-04, the core program). Under BOTH an assert-less body is the
                // host's plan (planIsolated); under the host's, the host's
                if (mode == PlanningOptions.JudgeMode.DATABASE && bodyClass == BodyClass.FRAME_PROGRAM
                        && !BodyClass.anAssert(typed, runtime)) {
                    throw new com.legend.error.NotImplementedException("a frame program with no assert under the"
                            + " database judge alone: the database judge's planner splices no frame into an answer;"
                            + " refused by name (run it under both judges or the host's)");
                }
                switch (mode) {
                    case HOST -> host = HostAsserts.plan(typed, runtime, on, systemRouted);
                    // the database judge plans as the host does, each assert the product's own statement (the
                    // assert-as-product spike, 2026-12-07: DatabaseAsserts' verdict rows until then)
                    case DATABASE -> host = HostAsserts.plan(typed, runtime, on, systemRouted,
                            TestPlan.Judge.DATABASE);
                    // both judges are planned ISOLATED, each alone (planIsolated): the fused agreement is deleted
                    // (the orchestrator's (b), 2026-11-17)
                    case BOTH -> throw new IllegalStateException("BOTH is planned isolated, each judge alone");
                }
            }
        }
        boolean assertsPlanned = bodyClass == BodyClass.ASSERT_PROGRAM || bodyClass == BodyClass.FRAME_PROGRAM;
        TestDoor.Asserts asserts = host;
        if (runtimeFqn == null || bodyClass == null || assertsPlanned && asserts == null) {
            String queryRule = runtimeFqn == null || bodyClass != null ? null : BodyClass.queryRuleRefusal(typed, runtimeFqn);
            String why = (runtimeFqn == null ? "no runtime" : bodyClass == null ? "no class admits the body"
                    : mode.name().toLowerCase(java.util.Locale.ROOT) + " judge's planner refused an assert")
                    + (runtimeFqn == null ? "" : " [" + BodyKinds.of(typed, runtimeFqn, null) + "]")
                    + (queryRule != null ? " {query rule: " + queryRule + "}" : "");
            // the walk is deleted (2026-11-06): a body the program road does not plan is refused by name
            throw new com.legend.error.NotImplementedException("the program road does not plan this body: " + why);
        }
        // the census of the bodies the test door plans whole (a measurement: counted where the class admits the body)
        TestCensus.inc(TestCensus.Key.BODIES_MOVED);
        TestPlan plan;
        try (var p = com.legend.base.RunScope.plans("a test body's program")) {
            TestDoor.Asserts placed = asserts == null ? TestDoor.Asserts.NONE : asserts;
            // the body as the test planner writes it for the product planner: the host judge's asserts as statements
            // whose answers their verdicts read (piece 2's spike)
            plan = TestDoor.planned(typed, runtimeFqn, options.features(), placed, systemRouted, options.stores(),
                    options.edge(), facts, options.catalogPreloaded());
        }
        // the caller's sink for an answer a statement sends is asked for before anything is sent, as the walk asks
        // for it before its last statement runs (M5f's audit S1: a caller may refuse the shape); a constant's when the
        // program has run, as the walk answers a folded value at the body's end
        // G11 (the goals of record, 2026-11-07): every test body's plan is portable data -- it survives its JSON
        // (the appeals the plan's verdicts named, attached here by number: deleted with the old SQL-text arm and the
        // hold, the one-seam program's build 1, 2026-12-04)
        // guard 3, hard everywhere (docs/PLAN_AS_DATA_2026_11_07.md 2.10; step 8's F1, done by step 9, 2026-11-30): the
        // run reads the plan READ BACK from its JSON, never the planner's objects -- on every lane, where it had been the
        // corpus lanes' switch (-Dlegend.diagnostics=decoded-plan) and every other run read the planner's objects
        plan = com.legend.testexecutionplan.TestPlanJson.readBack(plan);
        if (com.legend.diagnostics.Diagnostics.on("plan-json")) {
            // the plan as data, printed whole (the plan-as-data design, 2026-11-07: what the run reads)
            System.out.println("[plan-json] " + com.legend.testexecutionplan.TestPlanJson.write(plan));
        }
        return plan;
    }

    /** The body's facts as data (C5-J item 2, 2026-11-15): the planner's {@link ProgramFacts}
     *  over the body as its caller gave it, before any rewrite -- a test-data generator's planning, an unread let made
     *  the statement it binds, an assert lifted -- what a test runner reads of a body. {@link #plan(TypedQuery,
     *  String, PlanningOptions)} states them first and the test plan carries that record
     *  ({@link com.legend.testexecutionplan.TestPlan#facts}), so a runner choosing the body's session before it is
     *  planned reads the same record here (the C5-J audit's SHOULD 1, 2026-11-15). */
    public static com.legend.testexecutionplan.BodyFacts facts(TypedQuery given) {
        // planning, refused inside a run on its own -- never by the typing it happens to start (the C5-J audit's nit)
        com.legend.base.RunScope.planning("state a test body's facts");
        ProgramFacts f = ProgramFacts.of(given.body(), given.specs());
        // the equality function the body's code compares by, which the host judge implements (P7, reworked in L3)
        return new com.legend.testexecutionplan.BodyFacts(f.effects(), f.seedsInlineCsv(), f.verdicts(), f.shape(),
                given.specs().equalityFunction().qualified());
    }

    /** THE CORPUS'S PRELOAD, PLANNED (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): the target of
     *  the catalog a body on {@code runtimeFqn} reads when it is planned over the preload -- named for {@code model}'s
     *  own rows ({@code SystemCatalog.preloaded}) -- with the loads that make it, the platform's and the model's own
     *  rows, both ONCE ({@code SystemCatalog.preload}). Opening a session for it is the preload: exec runs those loads
     *  once, when it first opens the catalog, and keeps them. Its route is every body's ({@link BodyDriver#systemRouteOf}).
     *  A model that adds no row to the platform's has nothing to preload, refused by name. Planning only. */
    public static com.legend.executionplan.ExecutionPlan.Target catalogPreload(
            com.legend.compiler.element.ModelContext model, String runtimeFqn) {
        com.legend.base.RunScope.planning("plan a model's catalog preload");
        return com.legend.planner.SystemCatalog.preload(model, BodyDriver.systemRouteOf(model, runtimeFqn).engine());
    }

    /** {@code given} as every road sees it: the lift (the asserts-as-plan-nodes program, step 4: an assert in a value's
     *  position is a statement of its own at its place, true where it stood), and register S137 (the user's ruling,
     *  2026-11-05: a relation passed to a size or an emptiness assert, the row's four, is ONE value upstream -- the planner
     *  refuses it by name; upstream's count is the compatibility edge's test-body door's, a body rewritten before it is
     *  planned, compat.UpstreamTestBodies: B3 step 2, 2026-11-24, until then the plan style's two-form asked here). */
    private static TypedQuery lifted(TypedQuery given, PlanningOptions options) {
        List<com.legend.compiler.spec.typed.TypedSpec> lifted = com.legend.compiler.spec.AssertLift.lift(given.body());
        RelationCountAsserts.refuse(lifted);
        com.legend.compiler.spec.OrderedAsserts.refuse(lifted);
        com.legend.compiler.spec.CrossTypeComparisons.refuse(lifted);
        TypedQuery out = lifted == given.body() ? given : given.withBody(lifted);
        // the run's planning options reach the body's own statements (its lets, checks and answer, which
        // ProductStatements plans by the query's options) as they reach its asserts (the planner's env): the final
        // review of PR #81, 2026-11-09 -- DETERMINISTIC_AS_OF had reached only the asserts
        if (out.options().containsAll(options.options())) {
            return out;
        }
        java.util.Set<com.legend.platform.PlanOption> all = java.util.EnumSet.noneOf(com.legend.platform.PlanOption.class);
        all.addAll(out.options());
        all.addAll(options.options());
        return out.withOptions(all);
    }

    // (afterInlining(options), the step the body's statements were handed to after inlining, census C07b of the
    // one-edition program, 2026-12-03: deleted with the step, build 3 of the one-edition program's commit Z, 2026-12-04)

    /** Whether a statement of {@code typed}'s body is an assert judged at the edge that carries rows beside its compared
     *  sides ({@code TypedJudgedAtEdge}'s carried sides): the reads a body routed to the system store cannot make. */
    private static boolean carriesRows(TypedQuery typed) {
        for (com.legend.compiler.spec.typed.TypedSpec statement : typed.body()) {
            if (com.legend.compiler.spec.typed.Lets.bare(statement)
                    instanceof com.legend.compiler.spec.typed.TypedJudgedAtEdge j && !j.carried().isEmpty()) {
                return true;
            }
        }
        return false;
    }
}
