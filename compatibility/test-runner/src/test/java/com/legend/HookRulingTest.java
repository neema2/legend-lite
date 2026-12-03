// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.database.PlanStyle;
import com.legend.error.NotImplementedException;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * HOOKS ARE TERMINAL (the orchestrator's ruling of 2026-11-17, on the user's "the edge's typed extension point",
 * docs/PLAN_AS_DATA_2026_11_07.md, 2026-11-08). A product hook is the separation, not a leak, when ALL of these hold:
 * (a) an interface in the product, types and signatures only, no compatibility logic or text; (b) the PRODUCT style's
 * answer refuses it by name; (c) every non-refusing implementation lives in {@code com.legend.edge}; (d) a test pins
 * its implementers -- this one. Each hook listed here is {@code EdgeSeparationTest.HOOKS_RULED}'s, and stops counting
 * as an open line; a hook that fails a criterion stays open, the criterion named beside its entry there.
 */
@Tag("guardrail")
class HookRulingTest {

    /** The ruled hooks, each with the PRODUCT style's calls that would hand one out. */
    static final Map<Class<?>, List<Executable>> RULED = Map.ofEntries(
            // K2's server half, 2026-11-18 (the user's ruling: "Product root, edge opt-in"; the orchestrator's addition
            // (a)): the server's opt-in module, types only, implemented at the edge alone (edge.EngineMount). The
            // product hands none out: it has no implementation to refuse with, and an engine no module answers is
            // refused by name at boot (LegendHttpServer.configured, ServerBootTest) -- so no product call is listed
            Map.entry(com.legend.server.MountProvider.class, List.of()),
            // census C2, 2026-11-17 (the orchestrator's ruling that day: NoEdgeRun is the product's refusal, by name):
            // the edge's run hook, and the hearing it opens
            Map.entry(com.legend.testexec.EdgeRun.class, List.of(
                    () -> com.legend.testexec.NoEdgeRun.NONE.open(planNaming(), null, java.util.UUID.randomUUID()))),
            Map.entry(com.legend.testexec.EdgeHearing.class, List.of(
                    () -> productHearing().judged(null, List.of(), false),
                    // a side a door took a print off, printed by the edge from the side's typed rows (AGENTS.md, "the
                    // print rule"; the edition program's step 8): four members, one per answer the plan states for the
                    // side, each typed in and out. WIDENS A HOOK THE USER RULED, on the user's word of 2026-11-29, put
                    // to them as "the one new member on the ruled hook testexec/EdgeHearing (printed)": "A9 okay makes
                    // sense at least make it all strongly typed both ways in and out, yeah?" The print is the edge's typed
                    // record since 2026-11-30 (a text note until then; the user: "Have to fix this properly in A").
                    // The product refuses each
                    () -> productHearing().printedText(anyPrint(), List.of(), List.of()),
                    () -> productHearing().printedLines(anyPrint(), List.of(), List.of()),
                    () -> productHearing().printedInteger(anyPrint(), List.of(), List.of()),
                    () -> productHearing().printedBoolean(anyPrint(), List.of(), List.of()))),
                    // (rowAppealed, the database judge's row appeal: the member deleted with its path, NARROWS A HOOK
                    // THE USER RULED -- A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved
                    // down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"))
                    // (raisedWords, legend-pure's words of a planned raise site looked up in the plan's edge records,
                    // K10b of 2026-11-17: the member deleted 2026-11-20 with stage B's B1 -- the edge words a raise
                    // from its site's record after the run; NARROWS A HOOK, a down move, the user's ~20:45 ruling)
            // (com.legend.testexec.PureWords, C5's step B's hook: deleted 2026-11-18, census J29 -- the host judge's
            // words are the run's HostWords, lite's form the product's and legend-pure's the edge's, never refused)
            // census C1, 2026-11-17 (the orchestrator's ruling that day: the edge hook typed, the product's refusal
            // where a null selected lite's rules): the ledger's recorder, each ask refused by the product's NoEdge
            Map.entry(com.legend.testexecutionplan.Edge.class, List.of(
                    () -> com.legend.testexecutionplan.NoEdge.NONE.effect(List.of(), List.of()),
                    () -> com.legend.testexecutionplan.NoEdge.NONE.seed(List.of(), Map.of()),
                    () -> com.legend.testexecutionplan.NoEdge.NONE.seeded(List.of(), List.of()),
                    () -> com.legend.testexecutionplan.NoEdge.NONE.effectRan(List.of()))),
                    // (siteWords, a raise site's words planned by the edge, K10 of 2026-11-18: the member deleted
                    // 2026-11-20 with stage B's B1, NARROWS A HOOK, a down move)
            // census B3 and B1 (EngineTextDialect and PlanStyle's signatures naming it): CLOSED 2026-11-17 by Phase 6 --
            // the interface is com.legend.edge's and the style names no engine text; its entry gone
            // census B2, 2026-11-17 (Phase 6): upstream's plan text, the planner's facet -- signatures only since its
            // routine table moved to planner.PlanTextRoutines. A hook of the tests' harness since the one-edition
            // program's L7 (2026-12-03, census C07b; the user, "3/ okay"): its answers installed in the test planner's
            // options by the harness's door, the planner's half PlanTexts (planner.UpstreamPlans and the style's facet
            // deleted); every query door's planning environment refuses each function by name, as legend-engine refuses
            // a query that calls one (S427), and so do the test planner's options where the harness installed none
            Map.entry(com.legend.planner.PlanTexts.class, List.of(
                    () -> com.legend.planner.NoPlanTexts.NONE.routineText(null, null, List.of(), null, null),
                    () -> com.legend.planner.NoPlanTexts.NONE.ddlText(null, null),
                    () -> com.legend.planner.NoPlanTexts.NONE.planRows("plan", null, null, null, List.of(), null,
                            null))),
            Map.entry(com.legend.testplan.UpstreamPlans.class, List.of(
                    () -> com.legend.testdoor.ExecuteOptions.NONE.planning().requireUpstreamPlans())),
            // (census B5, 2026-11-17 (Phase 6), lowering.ResultEnvelopes, legend-engine's result envelope composed at
            // lowering: gone 2026-11-30 with the facet, part B's B8a -- printed at the edge where a test reads it; a shrink)
            // (census B8 (i), 2026-11-17, lowering.PureOnlyTexts, the texts only legend-pure writes composed at
            // lowering through the style's facet: gone 2026-12-02 with the facet, L4 of the one-edition program, census
            // C08 -- reached in legend-pure's and legend-engine's editions, the core's lowering.PureTexts, and refused
            // by name in lite's at the type-checker, compiler.spec.edition.PureOnlyTexts; a shrink)
            // (census B17, 2026-11-17, lowering.RelationTexts: gone 2026-11-25 with the facet, stage B's B2b S5c; a shrink)
            // census C4, 2026-11-17: the engine-text assert's arm, and the hook only its answers hand out (the
            // collector): each reached through the facet the product refuses. (Since 2026-12-02, the one-edition
            // program's L8, census C09, the arm is installed in a run's options by the tests' harness's door and never
            // asked of a style; every style's facet refuses it: onlyTheHarnessesDoorInstallsTheSqlTextArm below.) (The database judge's batch, BatchTexts,
            // the second such hook: deleted, NARROWS A HOOK THE USER RULED -- A4 of the compatibility program, stage A
            // ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move
            // guards down"))
            // The product hands neither out since L7 (2026-12-03, census C07b: the style's facet, which refused them,
            // deleted): its options carry no arm, the test planner takes the ordinary path (as the server's mount, no
            // product call is listed; onlyTheHarnessesDoorInstallsTheSqlTextArm pins the options)
            Map.entry(com.legend.testplan.EngineTestText.class, List.of()),
            Map.entry(com.legend.testplan.TextCollector.class, List.of()));

    /** The words a ruled hook's product refusal says, where they are not the edge's pointer
     *  ({@link #theProductRefusesEachRuledHookByName}): the plan-text functions are refused as legend-engine refuses
     *  them, by their names (S427; C07b, 2026-12-03). */
    static final Map<Class<?>, List<String>> REFUSED_AS = Map.of(
            com.legend.planner.PlanTexts.class, List.of("legend-engine's plan-text functions", "Function does not exist"),
            com.legend.testplan.UpstreamPlans.class, List.of("legend-engine's plan-text functions",
                    "Function does not exist"));

    /** C4's CAPABILITY (the orchestrator's ruling of 2026-11-17), census C09 since the one-edition program's L8
     *  (2026-12-02): the product's options carry no arm for legend-engine's SQL text -- the test planner takes the
     *  ordinary path -- and the tests' harness's door installs it exactly for a harness whose tests assert that text, at
     *  every door that harness runs at (each a compatibility door). Until L8 the arm was a facet of the harness's styles,
     *  asked of the style ({@code PlanStyle.answers}, deleted), and its appeal asked the style who it was. */
    @Test
    void onlyTheHarnessesDoorInstallsTheSqlTextArm() {
        assertEquals(null, com.legend.testdoor.ExecuteOptions.NONE.planning().sqlTextArm());
        for (com.legend.compat.Harness harness : com.legend.compat.Harness.values()) {
            for (com.legend.compat.HarnessDoor door : harness.doors()) {
                boolean armed = door.dressed(com.legend.testdoor.ExecuteOptions.NONE, harness).planning()
                        .sqlTextArm() != null;
                assertEquals(harness.assertsUpstreamsSqlText(), armed, harness + " at " + door.value() + "'s door");
            }
        }
    }

    /** RULE 4 OF THE COMPATIBILITY PROGRAM'S RULES OF RECORD, held where a judge is chosen (the user's words of
     *  2026-11-19: "Host judge is only judge in compatibility, database and host both in product with carve out that
     *  host is allowed to compare"; A4, ratified by the user the same day). Until the one-edition program's L8
     *  (2026-12-02, census C26: its link to the audience) the test planner held it by asking the run's style who it
     *  was; the doors' one definition holds it now: a door whose options record the compatibility edge judges by the
     *  host alone -- its {@code judge} refuses another by name, and the options it makes carry the judges it allows, so
     *  options asking another are refused wherever they are made, a test runner's own judge included (the independent
     *  audit of L8, finding 1: until the options carried them, a runner's judgedAs replaced the door's judge unchecked) --
     *  and lite's own door plans any. */
    @Test
    void theHostIsTheOnlyJudgeAtACompatibilityDoor() {
        for (com.legend.compat.HarnessDoor door : com.legend.compat.HarnessDoor.values()) {
            boolean compatibility = door.options(com.legend.compat.Harness.PCT_CASES,
                    new com.legend.compat.RawLedger.Recorder(), com.legend.executionplan.DataStores.none()).edge()
                    .records();
            for (com.legend.testplan.PlanningOptions.JudgeMode judge
                    : com.legend.testplan.PlanningOptions.JudgeMode.values()) {
                if (!compatibility) {
                    assertEquals(judge, door.judge(judge.name()), door.value() + "'s door plans every judge");
                } else if (judge == com.legend.testplan.PlanningOptions.JudgeMode.HOST) {
                    assertEquals(judge, door.judge(judge.name()));
                } else {
                    IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                            () -> door.judge(judge.name()), door.value() + "'s door allowed the " + judge + " judge");
                    assertTrue(refused.getMessage().contains("the host judge is compatibility's only judge"),
                            refused.getMessage());
                }
            }
            if (compatibility) {
                assertEquals(com.legend.testplan.PlanningOptions.JudgeMode.HOST, door.judge(null),
                        door.value() + "'s door's own judge");
                // and the options the door makes refuse any other, however the judge is asked for afterwards -- a test
                // runner's own judge included (judgedAs; the independent audit of L8, finding 1)
                for (com.legend.compat.Harness harness : com.legend.compat.Harness.values()) {
                    com.legend.testdoor.ExecuteOptions options = door.dressed(com.legend.testdoor.ExecuteOptions.NONE,
                            harness);
                    for (com.legend.testplan.PlanningOptions.JudgeMode judge : java.util.List.of(
                            com.legend.testplan.PlanningOptions.JudgeMode.DATABASE,
                            com.legend.testplan.PlanningOptions.JudgeMode.BOTH)) {
                        IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                                () -> options.withJudgeMode(judge), door.value() + "'s options took the " + judge
                                        + " judge for " + harness);
                        assertTrue(refused.getMessage().contains("the host judge is compatibility's only judge"),
                                refused.getMessage());
                    }
                }
            }
        }
    }

    /** THE HOOK ENTRIES (the orchestrator's ruling of 2026-11-18, (6)): a product method that differs only by taking a
     *  hook type -- a PlanStyle or a facet -- and runs the product's own pipeline with it is the designed hook entry, not
     *  edge work in the product (EdgeOnlyMembersTest reads this list; its members are not counted). Each checked to hold
     *  no legend-engine logic in its body, and pinned with its reason. */
    static final Map<String, String> HOOK_ENTRIES = Map.ofEntries(
            Map.entry("com.legend.Execution#runOnProjectDatabases(com.legend.TypedQuery, java.lang.String, java.lang.String, com.legend.database.PlanStyle, com.legend.result.Output)",
                    "2026-11-18: a hook entry -- the product's own pipeline handed a PlanStyle, no legend-engine logic in its body (the orchestrator's ruling (6))"),
            Map.entry("com.legend.TypedQuery#projectPlan(java.lang.String, com.legend.database.PlanStyle)",
                    "2026-11-18: a hook entry -- the product's own pipeline handed a PlanStyle, no legend-engine logic in its body (the orchestrator's ruling (6))"));
            // (PlanStyle$TraceCell's constructor, a hook's own result type: gone 2026-12-03 with the trace cell, C05 of
            // the one-edition program -- legend-engine's words are its edition's, the type-checker's)
            // (the ResultEnvelopes facet's argument types, lowering.EnvelopeParts and RelationParts, HOOK_ENTRIES by the
            // orchestrator's ruling of 2026-11-18: gone 2026-11-30 with the facet, part B's B8a; a shrink)
            // (lowering.ExistsSites#alias() and #keysWhere(), the argument type of the LoweringForms two-form kind's
            // existsJoin: deleted 2026-12-02, the one-edition program's L2, census C12e/C12f: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended by the user's word); a down move)

    /** The hooks: PlanStyle, the facet kinds and the two-form kinds. */
    static List<Class<?>> hooks() {
        List<Class<?>> hooks = new java.util.ArrayList<>(List.of(com.legend.database.PlanStyle.class));
        // every facet kind, the tests' harness's SQL-text arm included (step 9's S3, 2026-11-30: off the shipped
        // edge's list, still a hook; SystemArchitectureTest.FACET_KINDS)
        hooks.addAll(SystemArchitectureTest.FACET_KINDS);
        hooks.addAll(com.legend.edge.PlanStyleFacets.TWO_FORMS);
        return hooks;
    }

    /** A hook's ARGUMENT types declared beside it -- in the hook's own package -- and the types their methods return,
     *  also beside it (the orchestrator's ruling of 2026-11-18 on the ResultEnvelopes facet's parts, which went with the
     *  facet on 2026-11-30): the product fills
     *  them and hands them to the hook. A general type (Type, SqlExpr, String) is in another package and is none. */
    static Set<Class<?>> hookArgumentTypes(List<Class<?>> hooks) {
        Set<Class<?>> out = new java.util.HashSet<>();
        for (Class<?> h : hooks) {
            for (java.lang.reflect.Method m : h.getDeclaredMethods()) {
                for (Class<?> p : m.getParameterTypes()) {
                    if (p.getPackageName().equals(h.getPackageName()) && !hooks.contains(p)) {
                        out.add(p);
                        for (java.lang.reflect.Method pm : p.getMethods()) {
                            if (pm.getReturnType().getPackageName().equals(h.getPackageName())) {
                                out.add(pm.getReturnType());
                            }
                        }
                    }
                }
            }
        }
        return out;
    }

    /** The types a hook's method returns: PlanStyle's, the facet kinds' and the two-form kinds'. */
    static Set<Class<?>> hookResultTypes() {
        List<Class<?>> hooks = hooks();
        Set<Class<?>> out = new java.util.HashSet<>();
        for (Class<?> h : hooks) {
            for (java.lang.reflect.Method m : h.getMethods()) {
                out.add(m.getReturnType());
            }
        }
        return out;
    }

    /** Each hook entry takes a PlanStyle, or constructs a hook's own result type (the orchestrator's ruling on E-SQL's
     *  five, 2026-11-18: PlanStyle$TraceCell, gone 2026-12-03): it is a hook entry by its signature, not by its
     *  name. */
    @Test
    void eachHookEntryTakesAHookType() throws ClassNotFoundException {
        for (String entry : HOOK_ENTRIES.keySet()) {
            Class<?> owner = Class.forName(entry.substring(0, entry.indexOf('#')));
            String name = entry.substring(entry.indexOf('#') + 1, entry.indexOf('('));
            String params = entry.substring(entry.indexOf('(') + 1, entry.length() - 1);
            if (name.equals("<init>")) {
                boolean ctor = java.util.Arrays.stream(owner.getConstructors()).anyMatch(c -> java.util.Arrays
                        .stream(c.getParameterTypes()).map(Class::getName)
                        .collect(java.util.stream.Collectors.joining(", ")).equals(params));
                org.junit.jupiter.api.Assertions.assertTrue(ctor && hookResultTypes().contains(owner), entry
                        + " is a public constructor of a type a hook's method returns");
                continue;
            }
            boolean found = false;
            if (hookArgumentTypes(hooks()).contains(owner)) {
                found = java.util.Arrays.stream(owner.getMethods()).anyMatch(m -> m.getName().equals(name)
                        && java.util.Arrays.stream(m.getParameterTypes()).map(Class::getName)
                        .collect(java.util.stream.Collectors.joining(", ")).equals(params));
                org.junit.jupiter.api.Assertions.assertTrue(found, entry + " is a public method of a hook's argument"
                        + " type, declared beside the hook");
                continue;
            }
            for (java.lang.reflect.Method m : owner.getMethods()) {
                String sig = java.util.Arrays.stream(m.getParameterTypes()).map(Class::getName)
                        .collect(java.util.stream.Collectors.joining(", "));
                if (m.getName().equals(name) && sig.equals(params)) {
                    found = java.util.Arrays.asList(m.getParameterTypes())
                            .contains(com.legend.database.PlanStyle.class);
                }
            }
            org.junit.jupiter.api.Assertions.assertTrue(found, entry + " is a public method taking a PlanStyle");
        }
    }

    /** The argument-type shape is tight: a general type in a hook's signature is not admitted (the forms' sites,
     *  lowering.ExistsSites, checked present here until 2026-12-02: deleted with existsJoin, the one-edition program's
     *  L2, so its check went with it; the result-envelope facet's parts: gone 2026-11-30 with the facet, part B's B8a). */
    @Test
    void aHooksArgumentTypesAreThoseBesideIt() {
        Set<Class<?>> args = hookArgumentTypes(hooks());
        org.junit.jupiter.api.Assertions.assertFalse(args.contains(com.legend.compiler.element.type.Type.class)
                || args.contains(String.class) || args.contains(com.legend.sql.SqlExpr.class), "a general type is no"
                + " hook argument type: " + args);
        Set<String> names = new java.util.TreeSet<>();
        args.forEach(c -> names.add(c.getName()));
        assertEquals(HOOK_ARGUMENT_TYPES, names, "a hook's argument types beside it moved: shrink-only, a new one is"
                + " seen (HookRulingTest.HOOK_ARGUMENT_TYPES)");
    }

    /** The hooks' argument types beside them, pinned exactly (the independent audit of the one-edition program's L2,
     *  its L1, 2026-12-02: until then the guard asserted only that no general type was one, after L2's first cut had
     *  asserted the set empty while ten stood). Shrink-only: a type leaves with the hook that takes it; a new one is
     *  seen here and needs its hook's ruling. */
    static final Set<String> HOOK_ARGUMENT_TYPES = new java.util.TreeSet<>(Set.of(
            "com.legend.planner.Edition", "com.legend.planner.PlanEnv",
            // (com.legend.lowering.EditionTable: gone 2026-12-02 with the class, the one-edition program's L4; a shrink)
            "com.legend.lowering.ListTexts", "com.legend.lowering.DateTimeTexts",
            "com.legend.lowering.Styled", "com.legend.lowering.LoweringForms",
            // (com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers: no hook's argument since 2026-12-03, the
            // one-edition program's L7, census C13 (i) -- Printing is no style's two-form kind; a shrink)
            "com.legend.testplan.HostSides$Check", "com.legend.testplan.TextAsk"));

    /** A ruled hook's static FORWARDERS (the orchestrator's facade rule, 2026-11-17): each forwards one call to a
     *  helper the product itself uses, and the set is pinned exactly -- shrink-only, a new one is seen. Every other
     *  method of a ruled hook is a bare signature. */
    static final Map<Class<?>, java.util.Set<String>> FACADES = Map.of(
            // (lowering.RelationTexts' pureToString and kindType: gone 2026-11-25 with the facet, stage B's B2b S5c; a
            // shrink -- its dateTimeText went 2026-11-17, census B9)
            );

    /** The product's refusals of a ruled hook (criterion (b)): its own implementations, which refuse by name, pinned. */
    static final java.util.Set<String> PRODUCT_REFUSALS = java.util.Set.of(
            "com.legend.testexec.NoEdgeRun", "com.legend.testexec.NoEdgeRun$Hearing",
            // C07b, 2026-12-03: the planner's refusal of the plan-text functions, every query door's
            com.legend.planner.NoPlanTexts.class.getName(),
            // census C1, 2026-11-17: the product's edge hook, which records no ledger
            "com.legend.testexecutionplan.NoEdge");

    /** A test plan naming one appeal, by its verdict's number: what the product's run refuses to open. */
    private static com.legend.testexecutionplan.TestPlan planNaming() {
        return plan(Map.of(1, List.of(new com.legend.compat.EffectTexts(List.of()))));
    }

    /** The product's hearing, opened on a plan naming no appeal. */
    private static com.legend.testexec.EdgeHearing productHearing() {
        return com.legend.testexec.NoEdgeRun.NONE.open(plan(Map.of()), null, java.util.UUID.randomUUID());
    }

    private static com.legend.testexecutionplan.TestPlan plan(
            Map<Integer, List<com.legend.testexecutionplan.Extension>> byVerdict) {
        var target = new com.legend.executionplan.ExecutionPlan.Target(
                new com.legend.executionplan.ExecutionPlan.Database.Platform(
                        com.legend.planner.ConnectionPlans.type(com.legend.database.Databases.PLATFORM), null),
                List.of(), List.of(), null, null, null);
        var verdict = new com.legend.testexecutionplan.TestPlan.Verdict(1, "assert", "assert", List.of(), null, null,
                false);
        var step = new com.legend.testexecutionplan.TestPlan.Verdicts(List.of(verdict), null, null);
        return new com.legend.testexecutionplan.TestPlan(List.of(), List.of(step),
                com.legend.testexecutionplan.TestPlan.Judge.HOST, Map.of(), byVerdict, false, target,
                new com.legend.testexecutionplan.BodyFacts(false, false, true, "A", "meta::pure::functions::boolean::equal_Any_MANY__Any_MANY__Boolean_1_"));
    }


    /** (a): an interface declaring signatures only -- no static method, no default method, no field. */
    @Test
    void eachRuledHookIsAnInterfaceOfSignaturesOnly() {
        for (Class<?> hook : RULED.keySet()) {
            assertTrue(hook.isInterface(), hook + " is no interface");
            java.util.Set<String> forwarders = new java.util.TreeSet<>();
            for (Method m : hook.getDeclaredMethods()) {
                if (m.isSynthetic()) {
                    continue;   // a lambda's body (a forwarder's style answering the edge's texts), no member
                }
                if (Modifier.isStatic(m.getModifiers())) {
                    forwarders.add(m.getName());
                    continue;
                }
                assertTrue(Modifier.isAbstract(m.getModifiers()) && !m.isDefault(),
                        hook.getSimpleName() + "." + m.getName() + " is not a bare signature");
            }
            assertEquals(new java.util.TreeSet<>(FACADES.getOrDefault(hook, java.util.Set.of())), forwarders,
                    hook.getSimpleName() + "'s static forwarders are not its pinned product-helper set");
            assertEquals(0, hook.getDeclaredFields().length, hook + " declares a field");
            assertEquals(0, hook.getDeclaredClasses().length, hook + " declares a nested type");
        }
    }

    /** The closed list of the plan style's kinds (the orchestrator's ruling of 2026-11-17: a registry meets (a) when it
     *  holds only the kinds' class literals): a private constructor and its list of interfaces, TWO_FORMS (since
     *  2026-11-17, census B9: PlanStyle.twoForm's closed list, the orchestrator's ruling; the facet kinds' KINDS beside
     *  it until 2026-12-03, L7's C07b); no method, no nested type. */
    @Test
    void theFacetRegistryHoldsNothingButItsList() {
        Class<?> registry = com.legend.edge.PlanStyleFacets.class;
        assertEquals(0, registry.getDeclaredMethods().length, "PlanStyleFacets declares a method");
        assertEquals(0, registry.getDeclaredClasses().length, "PlanStyleFacets declares a nested type");
        // KINDS deleted 2026-12-03 with the style's facet (the one-edition program's L7, census C07b): TWO_FORMS alone
        assertEquals(List.of("TWO_FORMS"), java.util.Arrays.stream(registry.getDeclaredFields())
                .filter(f -> !f.isSynthetic()).map(java.lang.reflect.Field::getName).toList());
        for (java.lang.reflect.Constructor<?> c : registry.getDeclaredConstructors()) {
            assertTrue(Modifier.isPrivate(c.getModifiers()) && c.getParameterCount() == 0, c.toString());
        }
        for (Class<?> kind : SystemArchitectureTest.FACET_KINDS) {
            assertTrue(kind.isInterface(), kind + " is no interface");
        }
        for (Class<?> kind : com.legend.edge.PlanStyleFacets.TWO_FORMS) {
            assertTrue(kind.isInterface(), kind + " is no interface");
        }
    }

    /** A TWO-FORM HOOK (the orchestrator's ruling of 2026-11-17, B8 (ii)): the product's style answers its own lite
     *  form, holding no upstream knowledge; the upstream form is in the edge's override alone. An execution's trace
     *  text: the product's the id itself, the edge's legend-engine's comment around it. */
    @Test
    void theTwoFormHooksAnswerTheProductsOwnFormAndTheEdgesUpstreamOne() {
        // (the trace cell: gone 2026-12-03, C05 -- an activity's comment in legend-engine's words is its edition's,
        // compiler.spec.edition.TraceComments, EngineEditionRows.traceWords)
        // the raises a plan writes plain (B7, 2026-11-17; the door's edition's table from the edition program's step 3,
        // 2026-11-26, the two-form LoweringForms until then; since the one-edition program's L4, 2026-12-02, functions of
        // their own the type-checker writes for legend-engine's code, each lowered with no check, and given Pure's own
        // function outside a store query): the product's none (lite's code has no edition rows), PCT's and the corpus's
        // none (legend-pure keeps its guarded words), legend-engine's census class A (2026-11-26, the user's ruling of
        // 2026-11-25 on acos and asin, register S119 reopened: the product raises out of [-1, 1] as legend-pure does,
        // and legend-engine's SQL is the bare function). (CAST_IMPOSSIBLE: legend-engine's cast-as-the-database since
        // the one-edition proof's P1. TEXT_NOT_DATE was in the table's set and never asked of it: no parse of a date is
        // a row.)
        java.util.List<com.legend.model.FunctionId> classA = new java.util.ArrayList<>();
        classA.add(com.legend.model.FunctionId.of(com.legend.builtin.Pure.DIVIDE__NUMBER_1__NUMBER_1));
        classA.addAll(com.legend.builtin.Pure.AT_MATH_REM);
        classA.addAll(com.legend.builtin.Pure.AT_MATH_SQRT);
        classA.addAll(com.legend.builtin.Pure.AT_MATH_ASIN);
        classA.addAll(com.legend.builtin.Pure.AT_MATH_ACOS);
        classA.addAll(com.legend.builtin.Pure.AT_MATH_BIT_SHIFT_LEFT);
        classA.addAll(com.legend.builtin.Pure.AT_MATH_BIT_SHIFT_RIGHT);
        classA.add(com.legend.model.FunctionId.of(com.legend.builtin.Pure.RANGE__INTEGER_1__INTEGER_1__INTEGER_1));
        classA.add(com.legend.model.FunctionId.of(com.legend.builtin.Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1));
        classA.addAll(com.legend.builtin.Pure.AT_STRING_PARSE_INTEGER);
        classA.addAll(com.legend.builtin.Pure.AT_STRING_PARSE_FLOAT);
        com.legend.compiler.spec.edition.EditionRows engines = new com.legend.edge.EngineEditionRows();
        com.legend.compiler.spec.edition.EditionRows pures = new com.legend.edge.PureEditionRows();
        for (com.legend.model.FunctionId f : classA) {
            assertTrue(engines.calledFunctions().containsKey(f), "legend-engine's " + f + " is its own function");
            assertFalse(pures.calledFunctions().containsKey(f) || pures.typedFunctions().containsKey(f),
                    "legend-pure's " + f + " keeps its check");
        }
        // toOne of an operand that holds no value or one, and of one always empty: no check (its SIZE_NOT_MULTIPLICITY)
        assertTrue(engines.typedFunctions().containsKey(com.legend.model.FunctionId.of(
                com.legend.builtin.Pure.TO_ONE__T_MANY)), "legend-engine's toOne is its own function where it holds one");
        assertFalse(pures.typedFunctions().containsKey(com.legend.model.FunctionId.of(
                com.legend.builtin.Pure.TO_ONE__T_MANY)), "legend-pure's toOne keeps its check");
    }

    // (theRaiseSitesWordsAreTheProductsNoneAndTheEdgesRecordersAlone, the product's and the edge's answers to
    // PlanStyle.siteWords and the edge's recorder: deleted 2026-11-20 with the hook, stage B's B1 -- no words are
    // recorded at planning; the edge words a raise after the run, PureMessagesWordedTest)

    /** PlanStyle.twoForm (the orchestrator's ruling of 2026-11-17, census B9): its kinds are a CLOSED list, pinned here
     *  as an exact set (empty until the first family adds its kind, with a dated reason); the product's style answers the
     *  caller's own product form, whatever the kind; the edge's refuses a kind outside the list by name. */
    @Test
    void theTwoFormKindsAreAClosedListTheProductAnswersItsOwnForm() {
        // the two-form kinds, an exact set; each added with its family and its dated reason:
        // DateTimeTexts (census B9, 2026-11-17: a DateTime's text in a message); ListTexts (census B8, 2026-11-17,
        // TEXT_FORMS: a list's text, the product's JSON form, the edge's legend-pure one); JsonGrammar (census C1,
        // 2026-11-17, register S144: a judge's JSON grammar, the product's strict JSON, the edge's json-simple);
        // (RelationCounting, census C1, 2026-11-17, register S137: left 2026-11-24, B3 step 2 -- the planner refuses a
        // relation counted as one, upstream's count a body rewritten by the edge's test-body door before planning)
        assertEquals(List.of(com.legend.lowering.DateTimeTexts.class, com.legend.lowering.ListTexts.class,
                // A4 of the compatibility program (stage A ratified by the user 2026-11-19; moved down by the user's
                // ruling of 2026-11-19 ~20:45 ("Approved to move guards down"); rule 4 of the rules of record):
                // JsonGrammar, CrossKindNumbers, VerdictNumbers, RenderedTextRule, DateLiteralTexts and GoldenNullWord
                // left with the database judge's compatibility arms (each was asked by the database judge alone)
                // (TestDataPlanner.Printing, census C1, 2026-11-17, L9, a test-data timestamp's text: left 2026-12-03, C13
                // of the one-edition program -- a fact of the generator's code's edition, LitePrinting.TO_THE_SECOND)
                // (ExecutedValues, train 17 item 2, 2026-11-18, a serialized root's string-entry value: gone 2026-11-30,
                // part B's B8b -- legend-engine's json-builder envelope printed at the edge where a test reads it; a
                // shrink)
                // RoutedQueries (J5 of the edge audit, 2026-11-17: an execute's routing activity, none in the product,
                // legend-engine's AggregationAwareActivity at the edge)
                com.legend.planner.RoutedQueries.class,
                // (ActivityTexts, an execute's activity SQL: gone 2026-12-03, C14 of the one-edition program -- every
                // door's activity reports lite's own SQL; a shrink)
                // LoweringForms (the audit's K5, 2026-11-17: the lowering's two-form choices, a raise among them)
                com.legend.lowering.LoweringForms.class,
                // (VerdictWords, census J29's: left 2026-11-21, item 3's S3 -- one catalog words every assert failure)
                // (DatabaseSettingsForm, a database's settings: the door's connection data since P8 of the one-edition
                // proof, 2026-12-02, no style's kind; a shrink)
                // Edition (the edition program's step 2, 2026-11-25;
                // docs/records/edition-plan-to-finish-stage-b-2026-11-25.md sections 2.2 and 2.3: per native, the product
                // rule a door's audience means, and where the audience's own code runs; the product's has no row and
                // stamps nothing. The kind the other lowering forms fold into. 2026-11-26: the planner's Edition in the
                // lowering's EditionTable's place -- it makes the table for the statement's database, which the
                // lowering must not see: one kind before and after)
                com.legend.planner.Edition.class),
                com.legend.edge.PlanStyleFacets.TWO_FORMS,
                "the two-form kinds, an exact set: a kind is added here with its family and its dated reason");
        com.legend.planner.RoutedQueries noRouting = (chain, ctx, specs) -> null;
        assertTrue(PlanStyle.PRODUCT.twoForm(com.legend.planner.RoutedQueries.class, noRouting) == noRouting,
                "the product records no routing activity");
        Object edgeRouted = com.legend.edge.PureText.UPSTREAM.twoForm(com.legend.planner.RoutedQueries.class, noRouting);
        assertTrue(edgeRouted != noRouting && edgeRouted.getClass().getPackageName().equals("com.legend.edge"),
                "the edge answers legend-engine's routed query: " + edgeRouted.getClass());
        assertTrue(PlanStyle.PRODUCT.twoForm(com.legend.lowering.DateTimeTexts.class,
                com.legend.lowering.Styled.LITE_DATE_TIMES) == com.legend.lowering.Styled.LITE_DATE_TIMES,
                "the product's DateTime text is lite's");
        Object edgeDateTimes = com.legend.edge.PureText.UPSTREAM.twoForm(com.legend.lowering.DateTimeTexts.class,
                com.legend.lowering.Styled.LITE_DATE_TIMES);
        assertTrue(edgeDateTimes != com.legend.lowering.Styled.LITE_DATE_TIMES
                && edgeDateTimes.getClass().getPackageName().equals("com.legend.edge"),
                "the edge answers its own DateTime text: " + edgeDateTimes.getClass());
        assertTrue(PlanStyle.PRODUCT.twoForm(com.legend.lowering.ListTexts.class,
                com.legend.lowering.ProductListTexts.INSTANCE) == com.legend.lowering.ProductListTexts.INSTANCE,
                "the product answers its own list text");
        assertTrue(com.legend.edge.PureText.UPSTREAM.twoForm(com.legend.lowering.ListTexts.class,
                com.legend.lowering.ProductListTexts.INSTANCE) != com.legend.lowering.ProductListTexts.INSTANCE,
                "the edge answers legend-pure's list text");
        // Printing (J7/K12 of the edge audit, 2026-11-17): no style answers it since C13 (2026-12-03) -- a generator's
        // timestamp is a fact of its code's edition (LitePrinting.of); the server routes' layout is the edge's own form
        // (edge.TestDataRoutes.ROUTE), passed by the route, never a boolean in the product
        assertTrue(!com.legend.edge.PlanStyleFacets.TWO_FORMS.contains(com.legend.testdatagen.TestDataPlanner.Printing.class),
                "no style answers the generator's text: it is no two-form kind");
        assertTrue(com.legend.edge.TestDataRoutes.ROUTE.getClass().getPackageName().equals("com.legend.edge"),
                "the server routes' form is the edge's");
        assertTrue(PlanStyle.PRODUCT.twoForm(com.legend.lowering.LoweringForms.class,
                com.legend.lowering.ProductLoweringForms.INSTANCE) == com.legend.lowering.ProductLoweringForms.INSTANCE,
                "the product lowers in its own forms");
        // (a database's settings: the connection's data since P8 of the one-edition proof, 2026-12-02, no two-form kind)
        Object edgeForms = com.legend.edge.PureText.UPSTREAM.twoForm(com.legend.lowering.LoweringForms.class,
                com.legend.lowering.ProductLoweringForms.INSTANCE);
        assertTrue(edgeForms != com.legend.lowering.ProductLoweringForms.INSTANCE
                && edgeForms.getClass().getPackageName().equals("com.legend.edge"),
                "the edge answers its own lowering forms: " + edgeForms.getClass());
        // (VerdictWords' two forms -- lite's for the product, legend-pure's for the edge, one name in the plan -- went
        // 2026-11-21, item 3's S3: one catalog words every assert failure, so the style answers no words)
        // census J29's reads() went with A4 of the compatibility program (stage A ratified by the user 2026-11-19;
        // moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down")): the database judge
        // plans for the product alone, so it reads each side WRITTEN, as lite's sentences do
        Runnable productForm = () -> { };
        assertTrue(PlanStyle.PRODUCT.twoForm(Runnable.class, productForm) == productForm,
                "the product answers the caller's own form");
        NotImplementedException refused = assertThrows(NotImplementedException.class,
                () -> com.legend.edge.PureText.UPSTREAM.twoForm(Runnable.class, productForm));
        assertTrue(refused.getMessage().contains("none of the declared kinds"), refused.getMessage());
        assertThrows(NullPointerException.class, () -> PlanStyle.PRODUCT.twoForm(Runnable.class, null),
                "no default: the caller passes the product form");
    }

    /** The hooks' capabilities decide, never a null or the rules (census C1, the orchestrator's ruling of 2026-11-17):
     *  the product's edge hook records no ledger and the edge's does. */
    @Test
    void theHooksCapabilitiesAreTheProductsAndTheEdges() {
        assertFalse(com.legend.testexecutionplan.NoEdge.NONE.records(), "the product records no ledger");
        assertTrue(new com.legend.compat.CompatEdge(new com.legend.compat.RawLedger.Recorder(),
                com.legend.executionplan.DataStores.none()).records(), "the edge's recorder records the ledger");
        // (EdgeRun.wordsAlike, whose two answers -- lite's judges alike, the edge's words the host's alone -- were
        // asserted here: deleted, NARROWS A HOOK THE USER RULED, A4 of the compatibility program, stage A ratified by
        // the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"):
        // the host judge is the only judge in compatibility, so no compatibility body runs both judges isolated)
        // (renderedTexts, lite's runs holding two differing strings as differing: the hook deleted 2026-11-24, B3 step
        // 2b -- the two texts are the verdict on every route)
        // (productHearing().hostForms() == LiteHostForms.STRICT: the hook type deleted 2026-12-03, the one-edition
        // program's L7, census C29b; lite's hearing words a caught error as its own message)
        assertEquals("raised", productHearing().caught(new IllegalStateException("raised")),
                "lite's runs word a caught error as its own message");
        assertTrue(com.legend.testdoor.ExecuteOptions.NONE.edge() == com.legend.testexecutionplan.NoEdge.NONE,
                "the product's options carry the product's edge hook, never a null");
    }

    /**
     * NO PRODUCT DOOR IS PLANNED IN THE EDGE'S STYLE (census C1's 2c handover, the orchestrator's ruling of 2026-11-17).
     * Where each door's style is chosen:
     * <ul>
     * <li>{@code Execution.run}/{@code runOnProjectDatabases} and {@code TypedQuery.executionPlan}/{@code projectPlan}:
     * the overloads without a style plan with {@code PlanStyle.PRODUCT}; those taking one are called from the edge alone
     * ({@code ArchitectureTest.onlyTheEdgeCallsTheSpellingDoors}, bitten by a planted caller);</li>
     * <li>{@code TestExecution}'s doors: the style the caller's {@code ExecuteOptions} carry -- {@code NONE}'s is the
     * product's, every derivation but {@code withStyle} keeps it (pinned here), and {@code withStyle} is a spelling door
     * the edge alone calls (the same rule);</li>
     * <li>the hosts (the server's runner, {@code ConnectionResolver}; the test runner {@code PureTestRunner}, whose
     * options the caller hands it): no product class can name an edge style at all
     * ({@code ArchitectureTest.noProductClassReachesTheEdge}, G5, and {@code theHostsDoorsReachNoEdge...}); the
     * product's one style is {@code PlanStyle.PRODUCT}, every other implementer the edge's (pinned here).</li>
     * </ul>
     */
    @Test
    void noProductDoorIsPlannedInTheEdgesStyle() {
        JavaClasses all = classes("legend.product.jars", "legend.edge.jars");
        TreeSet<String> outsideTheEdge = new TreeSet<>();
        for (JavaClass c : all) {
            if (!c.isInterface() && c.isAssignableTo(PlanStyle.class.getName())
                    && !inEdge(c.getPackageName())) {
                outsideTheEdge.add(c.getName());
            }
        }
        // the product's one style, PlanStyle.PRODUCT (an anonymous class of the interface)
        assertEquals(new TreeSet<>(List.of(PlanStyle.PRODUCT.getClass().getName())), outsideTheEdge,
                "a style outside the edge other than the product's own");
        com.legend.testdoor.ExecuteOptions none = com.legend.testdoor.ExecuteOptions.NONE;
        for (com.legend.testdoor.ExecuteOptions derived : List.of(none,
                none.withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.DATABASE),
                none.withFeatures(java.util.Set.of()), none.withOptions(java.util.Set.of()),
                none.judgedAs(none))) {
            assertTrue(derived.planning().style() == PlanStyle.PRODUCT, "a derivation left the product's style");
        }
    }

    /** (b): the product refuses each way of reaching the hook, by name: pointing to the edge, or in the words
     *  {@link #REFUSED_AS} names. Each product way to a hook of the tests' harness is a pinned forwarder of what a door
     *  installed in a run's options ({@code HookLambdasTest.FACET_FORWARDERS}; no product class or lambda implements
     *  one, {@code CLASS_HOOKS}, {@code LAMBDA_HOOKS}); until the one-edition program's L7 (2026-12-03, census C07b) an
     *  ask of a style's facet too, which the product's style refused alike. */
    @Test
    void theProductRefusesEachRuledHookByName() {
        RULED.forEach((hook, calls) -> calls.forEach(call -> {
            NotImplementedException e = assertThrows(NotImplementedException.class, call, hook.getName());
            List<String> words = REFUSED_AS.getOrDefault(hook, List.of("compatibility edge", "com.legend.edge"));
            assertTrue(words.stream().allMatch(String.valueOf(e.getMessage())::contains), hook + ": " + e.getMessage());
        }));
    }

    // (theProductStyleRefusesEveryFacetAsk, (b) for a facet hook (J16, 2026-11-18): the product's style refused every
    // facet hook's ask by name. Deleted 2026-12-03 with the style's facet, the one-edition program's L7, census C07b: no
    // style hands out a hook; theProductRefusesEachRuledHookByName holds the plan-text hook's refusal.)

    /** (c) and (d): every implementer of a ruled hook, in the product's and the edge's jars, is an edge class -- pinned
     *  by name, so a new one is seen. */
    @Test
    void everyImplementerOfARuledHookIsTheEdges() {
        JavaClasses all = classes("legend.product.jars", "legend.edge.jars");
        TreeSet<String> implementers = new TreeSet<>();
        for (Class<?> hook : RULED.keySet()) {
            for (JavaClass c : all) {
                if (!c.getName().equals(hook.getName()) && c.isAssignableTo(hook.getName())
                        && !PRODUCT_REFUSALS.contains(c.getName())) {
                    assertTrue(inEdge(c.getPackageName()),
                            c.getName() + " implements " + hook.getName() + " outside the edge");
                    implementers.add(hook.getSimpleName() + " <- " + c.getName());
                }
            }
        }
        assertEquals(new TreeSet<>(List.of(
                "EdgeHearing <- com.legend.compat.Appeals",
                "EdgeRun <- com.legend.compat.AppealRun",
                // a legend-engine project's own tests' run (the one-edition program's L8, defect F01, 2026-12-02): prints
                // a side at the edge, hears no appeal; until then lite's run, which refused every printed side
                "EdgeHearing <- com.legend.compat.ProjectRun$Hearing",
                "EdgeRun <- com.legend.compat.ProjectRun",
                "Edge <- com.legend.compat.CompatEdge",
                // (PureOnlyTexts <- com.legend.edge.EdgePureOnlyTexts: gone 2026-12-02 with the facet, L4 of the
                // one-edition program, census C08)
                // (ResultEnvelopes <- com.legend.edge.EngineResultEnvelopes: gone 2026-11-30, part B's B8a)
                // legend-engine's plan text (C07b, 2026-12-03: the style's facet, UpstreamPlans <- EnginePlans$1, until
                // then): the edge's text, and the harness's answers its door installs, forwarding to it
                "PlanTexts <- com.legend.edge.EnginePlans$1",
                "PlanTexts <- com.legend.compat.EnginePlanTexts",
                "UpstreamPlans <- com.legend.compat.EnginePlanTexts",
                "EngineTestText <- com.legend.compat.EdgeEngineTestText",
                "TextCollector <- com.legend.compat.SqlTextVerdicts$Deferring",
                "TextCollector <- com.legend.compat.SqlTextVerdicts$Collecting",
                // (SqlTextVerdicts' database-judge collector, a TextCollector and a BatchTexts: deleted with the hook,
                // NARROWS A HOOK THE USER RULED -- A4 of the compatibility program, stage A ratified by the user
                // 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"))
                // K2's server half, 2026-11-18: legend-engine's opt-in module of the shipped server
                "MountProvider <- com.legend.edge.EngineMount")), implementers);
        assertFalse(implementers.isEmpty());
        // the product's refusals are the ones named, and each implements a ruled hook
        for (String refusal : PRODUCT_REFUSALS) {
            JavaClass c = all.get(refusal);
            assertTrue(RULED.keySet().stream().anyMatch(h -> c.isAssignableTo(h.getName())), refusal);
        }
    }

    /** THE RENDERER'S SPELLING HOOKS (census B9, ruling (d) of 2026-11-17): a product dialect's protected method the
     *  compatibility edge's dialects override to spell upstream's text, each declared once in the product
     *  ({@code com.legend.sql.dialect}) with lite's own default. A spelling hook is terminal when its product default is
     *  pinned ({@link #eachSpellingHooksProductDefault}) and every override outside its declaring class is an edge
     *  class ({@link #onlyTheEdgeOverridesASpellingHook}). Named by method; each one's product declarer is found. */
    // (spellingPasses: gone 2026-11-28, a shrink -- the edition program's step 8: its last overriders, the edge's
    // twelve dialects running legend-engine's TDSNull pass, are deleted with the pass, edge.PurePrintForms; the word
    // is a row of the doors' tables, written at lowering)
    // (scanOrderPasses, DuckDB's hook for legend-engine's H2 scan order on the corpus lanes, its one overrider the tests'
    // harness's DuckDB running StableScanOrder: 2026-11-30, step 8's part B's B9, carried by step 9 (the user: "okay lets fail that test - seems like a bad test to depend on without ordering"): the scan-order imitation deleted, the hook with it; a shrink)
    static final List<String> SPELLING_HOOKS = List.of("raw", "raiseMessage");
    // ("dateTimeFormat", MongoDB's $dateToString format of a date-time: a spelling hook no more, 2026-11-26, a shrink
    // -- the edge's MongoDB, its one overrider (legend-pure's +0000 text), no longer overrides it: the edition
    // program's step 8, the user's ruling of that day, "go with lite in the middle"; the product's format is a private
    // constant of its dialect)

    /** (c) for the spelling hooks: every class of the product's and the edge's jars that overrides one, other than its
     *  one product declarer, is an edge class. */
    @Test
    void onlyTheEdgeOverridesASpellingHook() {
        JavaClasses all = classes("legend.product.jars", "legend.edge.jars");
        TreeSet<String> overriders = new TreeSet<>();
        for (String name : SPELLING_HOOKS) {
            List<JavaClass> declarers = new java.util.ArrayList<>();
            for (JavaClass c : all) {
                boolean declares = c.getMethods().stream().anyMatch(m -> m.getOwner().equals(c)
                        && m.getName().equals(name) && m.isAnnotatedWith(com.legend.sql.dialect.SpellingArm.class));
                if (declares && c.getPackageName().equals("com.legend.sql.dialect")) {
                    declarers.add(c);
                }
            }
            assertEquals(1, declarers.size(), name + " is declared once in the product: " + declarers);
            JavaClass declarer = declarers.get(0);
            for (JavaClass c : all) {
                if (c.equals(declarer) || !c.isAssignableTo(declarer.getName())) {
                    continue;
                }
                if (c.getMethods().stream().anyMatch(m -> m.getOwner().equals(c) && m.getName().equals(name))) {
                    assertTrue(inEdge(c.getPackageName()),
                            c.getName() + " overrides the spelling hook " + name + " outside the edge");
                    overriders.add(name + " <- " + c.getName());
                }
            }
        }
        assertFalse(overriders.isEmpty());
    }

    /** THE PRODUCT'S DUCKDB AND POSTGRES ARE SUBCLASSED BY THE EDGE'S AND THE TESTS' HARNESS'S ALONE (2026-11-26, the
     *  edition program's step 9, slice 2; the outside audit's finding 2; step 9's S11, 2026-11-30, the user: "Can we put
     *  the dialect extensions in the test side instead and not make them public?"). The harness's two corpus dialects
     *  ({@code compat.HarnessText.DuckDb}, {@code .Postgres}) subclass the product's own, in the harness's own jar, and
     *  the core opens nothing for them: the edge's DuckDB and Postgres are final like its every other dialect (open to
     *  the harness's subclasses until this slice, which sharing the edge's package allowed, and a first cut of it gave
     *  the edge a public door for the hooks). Every class of the product's, the edge's and the harness's jars that
     *  extends one of the two is listed here with its jar -- a shipped class extending one fails here, where
     *  {@link #onlyTheEdgeOverridesASpellingHook} would pass it for its package. */
    @Test
    void theHarnesssTwoBaseDialectsAreSubclassedByTheEdgeAndTheHarnessAlone() throws ClassNotFoundException {
        List<String> opened = List.of("com.legend.sql.dialect.DuckDb", "com.legend.sql.dialect.Postgres");
        Map<String, String> subclasses = new java.util.TreeMap<>();
        for (JavaClass c : classes("legend.product.jars", "legend.edge.jars")) {
            String jar = c.getSource().map(x -> x.getUri().toString()).orElse("?");
            jar = jar.contains("!") ? jar.substring(0, jar.indexOf('!')) : jar;
            jar = jar.substring(jar.lastIndexOf('/') + 1);
            for (String open : opened) {
                if (!c.getName().equals(open) && c.isAssignableTo(open)) {
                    subclasses.put(c.getName(), open + " in " + jar);
                }
            }
        }
        // (the edge's own DuckDB and Postgres, PureText$DuckDb and $Postgres: deleted 2026-12-02, the one-edition
        // program's L2 -- empty since A2, the door plans both in the product's dialects)
        assertEquals(Map.of(
                "com.legend.compat.HarnessText$DuckDb", "com.legend.sql.dialect.DuckDb in libtest_harness.jar",
                "com.legend.compat.HarnessText$Postgres", "com.legend.sql.dialect.Postgres in libtest_harness.jar"),
                subclasses, "a subclass of the product's DuckDB or Postgres outside the tests' harness");
        for (String harness : List.of("com.legend.compat.HarnessText$DuckDb", "com.legend.compat.HarnessText$Postgres")) {
            assertTrue(Modifier.isFinal(Class.forName(harness).getModifiers()), harness + " is final");
        }
    }

    /** Where a planned raise stands in a statement: the projection, a CASE's ELSE branch, an operand of AND (the review
     *  of dd5deb781f, 2026-11-18, SHOULD: the projection alone was pinned). A raise the renderer builds itself -- the
     *  guarded parseFloat's, written through raiseAs -- has no reference to swap in; named, not pinned. */
    enum RaisePosition { PROJECTION, CASE_BRANCH, AND_OPERAND }

    /** A statement raising {@code kind} at {@code at}, the raise's message {@code ERROR}'s first argument, as the
     *  lowering writes one. */
    private static com.legend.sql.SqlSelect raising(com.legend.sql.RaiseKind kind, RaisePosition at) {
        return raisingWith(new com.legend.sql.SqlExpr.RaiseText(kind, List.of()), at);
    }

    /** The same statement with {@code message} as the raise's first argument: with the site's bare token as a string
     *  literal it is the reference the product's raise must equal, character for character. */
    private static com.legend.sql.SqlSelect raisingWith(com.legend.sql.SqlExpr message, RaisePosition at) {
        com.legend.sql.OutputCol v = new com.legend.sql.OutputCol("v", at == RaisePosition.AND_OPERAND
                ? com.legend.sql.SqlType.Scalar.BOOLEAN : com.legend.sql.SqlType.Scalar.VARCHAR, true,
                com.legend.sql.OutputCol.Origin.DERIVED);
        com.legend.sql.SqlExpr raise = com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.ERROR, message,
                new com.legend.sql.SqlExpr.StringLit("3:7"));
        com.legend.sql.SqlExpr placed = switch (at) {
            case PROJECTION -> raise;
            case CASE_BRANCH -> new com.legend.sql.SqlExpr.Case(List.of(new com.legend.sql.SqlExpr.Case.When(
                    new com.legend.sql.SqlExpr.BoolLit(false), new com.legend.sql.SqlExpr.StringLit("x"))), raise,
                    com.legend.sql.SqlExpr.Reason.USER);
            case AND_OPERAND -> com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.AND,
                    new com.legend.sql.SqlExpr.BoolLit(true), raise);
        };
        return new com.legend.sql.SqlSelect(List.of(new com.legend.sql.SqlSelect.Projection(placed, "v", v)), false,
                new com.legend.sql.SqlSource.Dual(), null, List.of(), null, null, List.of(), null, null, List.of(v));
    }

    /** The token alone, quoted as a literal (a string's quotes, any of the dialects'): nothing else in the message. */
    private static final java.util.regex.Pattern QUOTED_TOKEN = java.util.regex.Pattern.compile("(['\"`])"
            // the token's mark as each dialect spells it inside a literal (raw, or its escape: BigQuery's \x1c)
            + "(?:" + java.util.regex.Pattern.quote(String.valueOf(com.legend.sql.RaiseKind.MARK))
            + "|\\\\x1[cC]|\\\\u001[cC]|\\\\034)" + java.util.regex.Pattern.quote("LG#1") + "\\1");

    /** What differs from the product's raise in {@code d}'s statement raising each kind but a user's fail (the edge
     *  audit's K16, 2026-11-17: raiseMessage was the one spelling hook whose product default no test pinned; the review of
     *  11de9ae229, 2026-11-18: every kind, the message exactly the token): the product writes its site's bare token
     *  ({@code LG#1}) as the whole literal, and words nothing upstream's way in its site ({@code upstream} null). A
     *  refusal is put to {@code refused} ("dialect kind"), never dropped. */
    static List<String> productRaiseDiffers(java.util.function.Supplier<com.legend.sql.dialect.SqlDialect> dialect,
            java.util.Set<String> refused) {
        java.util.Set<com.legend.sql.RaiseKind> kinds = java.util.EnumSet.allOf(com.legend.sql.RaiseKind.class);
        kinds.remove(com.legend.sql.RaiseKind.USER_FAIL);
        return productRaiseDiffers(dialect, refused, kinds);
    }

    /** {@link #productRaiseDiffers(java.util.function.Supplier, java.util.Set)} over {@code kinds}. Each statement is
     *  rendered on a fresh dialect: a dialect may number what it writes per instance (ClickHouse's {@code rand(n)}), so
     *  two renders on one instance differ by that number alone. */
    static List<String> productRaiseDiffers(java.util.function.Supplier<com.legend.sql.dialect.SqlDialect> dialect,
            java.util.Set<String> refused, java.util.Set<com.legend.sql.RaiseKind> kinds) {
        List<String> out = new java.util.ArrayList<>();
        for (com.legend.sql.RaiseKind kind : kinds) {
          for (RaisePosition at : RaisePosition.values()) {
            com.legend.sql.dialect.SqlDialect d = dialect.get();
            com.legend.sql.dialect.RenderedStatement s;
            try {
                s = d.renderStatement(raising(kind, at));
            } catch (com.legend.sql.DialectCapability | NotImplementedException | UnsupportedOperationException e) {
                refused.add(d.getClass().getName() + " " + kind + " " + at);
                continue;
            }
            // the statement exactly as with the site's bare token as a string literal (the review of 091b9bde36,
            // 2026-11-18, SHOULD-FIX 5: the token found somewhere passed concat(token, ' words') and a comment holding
            // it); the reference itself holds the quoted token, so it is no empty comparison
            com.legend.sql.dialect.RenderedStatement reference = dialect.get().renderStatement(raisingWith(
                    new com.legend.sql.SqlExpr.StringLit(com.legend.sql.RaiseKind.token(1)), at));
            if (!QUOTED_TOKEN.matcher(reference.sql()).find()) {
                throw new IllegalStateException(d.getClass().getName() + " writes the reference without its token: "
                        + reference.sql());
            }
            // the text, and what it binds (the review of dd5deb781f, 2026-11-18, MUST-FIX 4: words bound at a ? the
            // reference binds empty read as the bare token's)
            if (!s.sql().equals(reference.sql()) || !s.binds().equals(reference.binds())
                    || !s.regions().equals(reference.regions())) {
                out.add(d.getClass().getName() + " " + kind + " " + at + " writes " + s.sql() + " binding " + s.binds());
            // (a site's upstream words: gone from the plan with K10, 2026-11-18 -- the edge hook's records hold them)
            } else if (s.sites().size() != 1) {
                out.add(d.getClass().getName() + " " + kind + " " + at + " words its site " + s.sites());
            }
          }
        }
        return out;
    }

    /** The product's default of each spelling hook, pinned on every product dialect that has it: a raw statement as
     *  written, no spelling pass, and a raise its site's bare token, worded nowhere upstream's way (raiseMessage: the
     *  edge audit's K16, 2026-11-17). (MongoDB's DateTime format was the fifth until 2026-11-26, and DuckDB's scan
     *  order, no scan-order pass, another until 2026-11-30: the notes at SPELLING_HOOKS.) */
    @Test
    void eachSpellingHooksProductDefault() throws Exception {
        for (com.legend.model.ConnectionDefinition.DatabaseType t : com.legend.database.Databases.implemented()) {
            com.legend.sql.dialect.SqlDialect d = com.legend.database.Databases.dialect(t);
            java.util.Set<String> refused = new java.util.TreeSet<>();
            assertEquals(List.of(), productRaiseDiffers(() -> com.legend.database.Databases.dialect(t), refused),
                    t + ": the product raises its site's token");
            // no product dialect refuses a raise today (measured 2026-11-18): one that does is pinned here, by kind
            assertEquals(java.util.Set.of(), refused, t + ": a product dialect refuses a raise");
            assertEquals("Create Table f(x FLOAT)", d.raw("Create Table f(x FLOAT)", "ENGINE_TEXT"),
                    t + ": the product runs a raw statement as written");
            // (the pin that the product's scanOrderPasses adds none: 2026-11-30, step 8's part B's B9, carried by step 9, the scan-order
            // imitation deleted, the hook with it)
        }
    }

    /** The raise pin bites a product dialect writing words beside its token ({@code CONCAT(token, ' Division by
     *  zero')}, the review of 091b9bde36, 2026-11-18): the token is there, quoted, and the statement is not the bare
     *  token's. */
    @Test
    void theRaisePinBitesWordsBesideTheToken() {
        java.util.function.Supplier<com.legend.sql.dialect.SqlDialect> worded =
                com.legend.sql.dialect.PlantedWordedRaise::new;
        List<String> found = productRaiseDiffers(worded, new java.util.TreeSet<>(),
                java.util.Set.of(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO));
        // named at each position the raise is placed (the projection, a CASE branch, an AND operand)
        assertEquals(RaisePosition.values().length, found.size(), found.toString());
        found.forEach(f -> assertTrue(f.contains("Division by zero"), f));
        // the same text as the bare token's, the words bound (the review of dd5deb781f, 2026-11-18, MUST-FIX 4)
        List<String> bound = productRaiseDiffers(com.legend.sql.dialect.PlantedBoundRaise::new, new java.util.TreeSet<>(),
                java.util.Set.of(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO));
        assertEquals(RaisePosition.values().length, bound.size(), bound.toString());
        bound.forEach(f -> assertTrue(f.contains("Division by zero"), f));
        assertEquals(List.of(), productRaiseDiffers(com.legend.sql.dialect.PlantedWordedRaise::plain,
                new java.util.TreeSet<>(),
                java.util.Set.of(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO)), "the product's own raise is the token's");
    }

    /** Since K10 the edge's dialects raise as the product does: no edge dialect words a raise upstream's way, in its SQL
     *  or its site -- legend-pure's words are the edge's recorder's own data (K10b of the edge audit, the orchestrator's
     *  ruling (A) of 2026-11-17). Until train 19 this test was the pin's bite on the real edge dialects (each named, at
     *  least three); K10 removed what it bit on, so it now holds K10's outcome, and the pin's bite is the planted
     *  dialects' (theRaisePinBitesWordsBesideTheToken). Re-cut 2026-11-18 for train 19 by the GUARD stream. */
    @Test
    void theEdgesDialectsRaiseAsTheProductSinceK10() {
        List<String> worded = new java.util.ArrayList<>();
        for (com.legend.model.ConnectionDefinition.DatabaseType t : com.legend.database.Databases.implemented()) {
            // a division by zero, which the edge worded without operands before K10 (its other kinds' sentences read theirs)
            worded.addAll(productRaiseDiffers(() -> com.legend.edge.PureText.dialect(t), new java.util.TreeSet<>(),
                    java.util.Set.of(com.legend.sql.RaiseKind.DIVIDE_BY_ZERO)));
        }
        assertEquals(List.of(), worded, "an edge dialect words a raise in its SQL or its site: K10 moved legend-pure's"
                + " words to the edge's recorder");
    }

    /** What {@code dialects} gives each database type that is not the product's own dialect for it: "type -> class"; a
     *  refusal by name holds (the product refuses the same type by name). */
    static List<String> notTheProducts(java.util.function.Function<com.legend.model.ConnectionDefinition.DatabaseType,
            com.legend.sql.dialect.SqlDialect> dialects) {
        List<String> out = new java.util.ArrayList<>();
        for (com.legend.model.ConnectionDefinition.DatabaseType t
                : com.legend.model.ConnectionDefinition.DatabaseType.values()) {
            com.legend.sql.dialect.SqlDialect d;
            try {
                d = dialects.apply(t);
            } catch (NotImplementedException refused) {
                continue;
            }
            if (d.getClass() != com.legend.database.Databases.dialect(t).getClass()) {
                out.add(t + " -> " + d.getClass().getName());
            }
        }
        return out;
    }

    /** EVERY DOOR PLANS WITH THE PRODUCT'S DIALECT (the one-edition program's L2, 2026-12-02; the user: "why would we not
     *  use product dialect that feels like a weird thing we put in - shouldn't they always use the product now"). The
     *  reverse of the edge audit's K16 (2026-11-17: the edge never planned with the product's dialect), which dated from
     *  when the edge's dialects printed legend-engine's SQL text; since A2 (2026-11-19, CP-4) every door prints lite's own.
     *  No exception is left: H2's subclass went with P8, ported in L3, 2026-12-02 (legend-engine's session settings are
     *  the connection's data, given to the product's own H2 dialect, census C03), and SQLite's, the last, with L4 the
     *  same day (census C02, defect F05: a Decimal's arithmetic exact or refused by name at every door, the user's
     *  "for sqlite try to be consistent with other dbs"). A new one fails. */
    @Test
    void everyDoorPlansWithTheProductsDialect() {
        assertEquals(List.of(),
                notTheProducts(com.legend.edge.PureText::dialect), "a door's dialect that is not the product's: a"
                        + " mechanism of its own, which goes to its home (the edition, connection data), never a dialect");
        assertTrue(notTheProducts(com.legend.compat.HarnessText::dialect).size() >= 2,
                "the check bites: the tests' harness's own DuckDB and Postgres are named");
    }

    /** Whether {@code pkg} is the edge's package or one under it -- its prefix with its dot (the GUARD stream's C.14,
     *  2026-11-17: "com.legend.edgecase" is no edge). */
    /** The compatibility edge's packages: the edge's ({@code com.legend.edge}) and, since step 9's S11 (2026-11-30),
     *  compatibility's own ({@code com.legend.compat}: the tests' harness and legend-engine's test runner, the edge's
     *  package until then). */
    private static boolean inEdge(String pkg) {
        return pkg.equals("com.legend.edge") || pkg.startsWith("com.legend.edge.")
                || pkg.equals("com.legend.compat") || pkg.startsWith("com.legend.compat.");
    }

    private static JavaClasses classes(String... properties) {
        List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (String property : properties) {
                for (java.nio.file.Path jar : com.legend.testing.Runfile.listed(property)) {
                    jars.add(new java.util.jar.JarFile(jar.toFile()));
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars.toArray(new java.util.jar.JarFile[0]));
    }

    /** A print record for the product's hearing to refuse: it reads none, so none is given (a type of the test's own
     *  that implemented the plan's extension would be a type a plan could hold, PlanTypesAreDataTest). */
    private static com.legend.testexecutionplan.@com.legend.base.Nullable Extension anyPrint() {
        return null;
    }
}
