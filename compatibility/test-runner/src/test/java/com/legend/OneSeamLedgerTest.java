// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * THE ONE-SEAM GOAL'S GUARD (AGENTS.md, "The one-seam goal"; the user, 2026-12-03: "shouldnt we only have exactly one
 * hook per blessed seam and that hook should only be used exactly once at that seam? each hook is just a glorified if
 * statement is it not?", and "yes lets do it" to the goal's wording). It answers "are we consolidating?" with numbers,
 * never with a description: how many hooks there are, and how many places the product and the test runner call them.
 *
 * <p>Measured from the compiled classes, never from a list a session keeps (the guards before it measured names a
 * session chose, and missed the pattern):
 * <ul>
 *   <li><b>A hook</b> is a type of {@code com.legend}, outside the edge's and compatibility's packages, that a class or a
 *       lambda of those packages implements: a place where the edge's behaviour stands in for the product's.</li>
 *   <li><b>A call site</b> of a hook is a call, written in a class outside those packages (the core, the test runner),
 *       to a method of the hook's own type: each one a place where behaviour differs by who is asking.</li>
 *   <li><b>A "what am I" method</b> is a hook's method with no parameter that answers a boolean or an enumeration: a
 *       flag in disguise, which a caller branches on.</li>
 * </ul>
 * Each is pinned, shrink-only: a new hook, a new call site or a new "what am I" method fails here, and one that went is
 * pinned down in its change; a pin moves up only on the user's word. The finish line is the goal's table: four seams, one
 * hook each, each called once (the edition rows from the type-checker's one reader). The limits, said plainly: a hook
 * held as a {@code java.util.function} value (a door's parts) is not a {@code com.legend} type and is not counted here;
 * a call through a method reference is not counted as a call; a wrapper is followed one level, and only a static one
 * (an instance method that calls a hook hides its callers). Each is a next measure to add, not an exemption.
 */
class OneSeamLedgerTest {

    /** The packages whose classes are the edge's and compatibility's (the harness's included). */
    static final List<String> EDGE_PACKAGES = List.of("com.legend.edge.", "com.legend.compat.");

    static boolean inEdge(String name) {
        return EDGE_PACKAGES.stream().anyMatch(name::startsWith);
    }

    /** Every hook of {@code classes}: a {@code com.legend} type outside the edge that a class of the edge implements or
     *  extends, or that a lambda or method reference written in the edge stands for. */
    static Set<String> hooks(JavaClasses classes, Map<String, ConstantPools.Pool> pools) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!inEdge(c.getName())) {
                continue;
            }
            for (JavaClass sup : c.getAllRawInterfaces()) {
                if (sup.getName().startsWith("com.legend.") && !inEdge(sup.getName())) {
                    out.add(sup.getName());
                }
            }
            for (JavaClass sup : c.getAllRawSuperclasses()) {
                if (sup.getName().startsWith("com.legend.") && !inEdge(sup.getName())
                        && sup.getModifiers().contains(JavaModifier.ABSTRACT)) {
                    out.add(sup.getName());
                }
            }
        }
        pools.forEach((name, pool) -> {
            if (inEdge(name)) {
                pool.indySites().keySet().forEach(type -> {
                    if (type.startsWith("com.legend.") && !inEdge(type)) {
                        out.add(type);
                    }
                });
            }
        });
        return out;
    }

    /** Each hook's call sites in {@code classes}: the calls written outside the edge to a method of the hook's own type,
     *  and -- one level through a wrapper -- the calls from another class to a static method that calls one (a gate
     *  like {@code EngineTextGates.isRoot} or {@code StepAfterInlining.handed} (until build 3's commit Z): its callers are where behaviour differs,
     *  not the one line inside it); each by its caller, method and line. */
    static Map<String, Set<String>> callSites(JavaClasses classes, Set<String> hooks) {
        Map<String, Set<String>> out = new TreeMap<>();
        for (String hook : hooks) {
            out.put(hook, new TreeSet<>());
        }
        // the static wrappers: a static method outside the edge whose body calls a hook's method
        Map<String, Set<String>> wrappers = new TreeMap<>();
        for (JavaClass c : classes) {
            if (inEdge(c.getName())) {
                continue;
            }
            for (JavaMethodCall call : c.getMethodCallsFromSelf()) {
                String owner = call.getTargetOwner().getName();
                if (hooks.contains(owner) && !c.getName().equals(owner) && !c.isAssignableTo(owner)) {
                    out.get(owner).add(c.getName() + "#" + call.getOrigin().getName() + ":" + call.getLineNumber()
                            + " -> " + call.getName());
                    if (call.getOrigin() instanceof JavaMethod m && m.getModifiers().contains(JavaModifier.STATIC)) {
                        wrappers.computeIfAbsent(m.getFullName(), k -> new TreeSet<>()).add(owner);
                    }
                }
            }
        }
        for (JavaClass c : classes) {
            if (inEdge(c.getName())) {
                continue;
            }
            for (JavaMethodCall call : c.getMethodCallsFromSelf()) {
                Set<String> through = wrappers.get(call.getTarget().getFullName());
                if (through == null || call.getTargetOwner().getName().equals(c.getName())) {
                    continue;
                }
                for (String hook : through) {
                    out.get(hook).add(c.getName() + "#" + call.getOrigin().getName() + ":" + call.getLineNumber()
                            + " -> " + call.getTargetOwner().getSimpleName() + "." + call.getName() + " (a wrapper)");
                }
            }
        }
        return out;
    }

    /** Each hook's "what am I" methods: declared with no parameter, answering a boolean or an enumeration. */
    static Set<String> whatAmI(JavaClasses classes, Set<String> hooks) {
        Set<String> out = new TreeSet<>();
        for (String hook : hooks) {
            if (!classes.contain(hook)) {
                continue;
            }
            for (JavaMethod m : classes.get(hook).getMethods()) {
                JavaClass ret = m.getRawReturnType();
                if (m.getRawParameterTypes().isEmpty() && !m.getModifiers().contains(JavaModifier.STATIC)
                        && (ret.getName().equals("boolean") || ret.getName().equals("java.lang.Boolean") || ret.isEnum())) {
                    out.add(hook + "#" + m.getName());
                }
            }
        }
        return out;
    }

    /** The measured call sites per hook, written as the pins are. */
    private static String asPinned(Map<String, Set<String>> sites) {
        StringBuilder b = new StringBuilder();
        sites.forEach((hook, s) -> b.append("            Map.entry(\"").append(hook).append("\", ").append(s.size())
                .append("),\n"));
        return b.toString();
    }

    // ---- the pins (measured 2026-12-03 on batch A, the one-seam goal's first reading; shrink-only, up only on the
    // user's word). The goal's finish line: the four seams' hooks, each called once.

    /** Each hook, and how many call sites the product and the test runner have into it. */
    static final Map<String, Integer> HOOK_CALL_SITES = Map.ofEntries(
            // the first reading, 2026-12-03 (batch A, one level of static wrappers followed): 33 hooks, 297 call sites.
            // The four seams' hooks are among them (the edition rows; the door's input and presenter, ResultSink among
            // the presenter's; the harness's door table, whose parts are function values this measure does not see yet);
            // every other row is a hook to delete or fold into a seam, and every count above one is call sites to
            // collapse (the plan of record, section 0a)
            // 10 -> 9 (the placement-pass build's option 2, corrected, 2026-12-07 (the user's "Okay", relayed by the orchestrator): the placement pass's call, OutsideAStoreQuery ->
            // CrossTypeRule.inBody, deleted; a door's comparison outside a store query is lite's own never-equal rule)
            Map.entry("com.legend.compiler.spec.CrossTypeRule", 9),
            // (com.legend.compiler.spec.NativeDispatch$Routine, 1: the hook type deleted 2026-12-04, the one-edition
            // program's build 3, the user's "Okay we can delete the second PlanGen" -- no routine's value is staged; a
            // shrink)
            // (3 until piece 2A's build, 2026-12-05, a shrink: a helper's assert root refused by OrderedAsserts.refuse (the body's own refusal),
            // where BodyDriver handed the walk its refusal itself)
            // (com.legend.compiler.spec.OrderedAsserts$AtAssert, 2: gone 2026-12-07, the one-seam goal's deletes build, item 5 (ordered-asserts-as-data): OrderedAsserts.found answers the order-dependent asserts as data (OrderedAsserts$Found); the product refuses them, the door (compat.UpstreamTestBodies) rewrites them with a generic typed-tree replace; a shrink)
            // 26 -> 25 (the placement pass's audit fixes, 2026-12-07, a shrink: the pass decides a call and a slice through
            // OutsideAStoreQuery.node alone, and asks Pure's cross-type rule once, through crossTypes)
            Map.entry("com.legend.compiler.spec.edition.EditionRows", 25),
            // NEW, RULED by the user 2026-12-04, "Hmm okay" (piece 1's batch 2, B1, B6, B7, said after "Sounds like we didn't build the referee correctly?"; the referee is one item of the list of record) (2026-12-04, the one-seam program's build 1): the record a compatibility door
            // writes on an assert it hands its edge (compiler.spec.typed.TypedJudgedAtEdge's Judgment, implemented by the
            // corpus's door, compat.SqlTextAtTheDoor$Judged) -- a hook type of the door's input, to be listed as such on
            // the user's word; carried by the planners and never called (0 call sites: the test planner checks it is the
            // plan's Extension, JudgePlans.edgeRecord, by instanceof alone)
            Map.entry("com.legend.compiler.spec.typed.TypedJudgedAtEdge$Judgment", 0),
            Map.entry("com.legend.compiler.spec.typed.TypedPrinted$Print", 5),
            // (com.legend.database.PlanStyle, 17: gone with build 4 of the one-edition program, 2026-12-04 -- the style is a record of connection data no door
            // implements; a down move)
            // (com.legend.database.PlanStyle$Writers, 1 -- 7 honestly counted, the planner's seven askers through
            // PlanStyle#dialect: grown with build 4 of the one-edition program, 2026-12-04, pending the user's word, and
            // gone with the setup-SQL build, 2026-12-05; a down move. The seven still ask for a database's dialect, PlanStyle#dialect, now a plain
            // call of the product's owner, Databases.dialect, which no door supplies)
            // (com.legend.error.ErrorRecord$Words, 1: gone 2026-12-07, the one-seam goal's deletes build, item 1 (error-words-as-data): ErrorRecord.sentence() words lite's code directly and ErrorRecord.wrapped(sentence) places any code sentence in the frames and after the position, data; edge.PureMessages words legend-engine's and legend-pure's from the record's code and values; a shrink)
            // (com.legend.planner.AfterInlining: 6 -> 5 (2026-12-04, the one-edition program's build 3, the user's ruling
            // "Okay we can delete the second PlanGen": PlanAllocations.registerPlanRows, which handed a plan handle's
            // bound query to the step, deleted), then 5 -> gone (the same day, build 3's commit Z: the step deleted
            // whole -- a deprecated toDDL generator's text is answered at the compatibility door's input,
            // compat.UpstreamDdlTexts, and every plan-text function is refused by name on every door by the planner's
            // one check, StepAfterInlining.checked, no hook); a shrink)
            // (com.legend.planner.Edition, 1: deleted build 4 of the one-edition program, 2026-12-04 with PlanEnv's check -- the edition the type-checker's alone;
            // a down move)
            Map.entry("com.legend.result.ResultSink", 5),
            Map.entry("com.legend.server.LegendHttpServer$Mount", 1),
            // 3 -> 2 (2026-12-07, the one-seam goal's deletes build, item 3: the server's read of the rawPath flag deleted
            // with it; a shrink)
            // 2 -> 1 (2026-12-07, build G2, ruling 6: a module's prefix is data, its mount's key; the call asking it deleted)
            Map.entry("com.legend.server.LegendHttpServer$Routes", 1),
            Map.entry("com.legend.server.LiteV1Api$Models", 6),
            Map.entry("com.legend.server.LiteV1Api$Runner", 0),
            Map.entry("com.legend.server.LiteV1Planning$Runner", 2),
            // 3 -> 1 (2026-12-07, build G2, ruling 6: the provider asked once, engines(); its name and its mount, two
            // calls, deleted)
            Map.entry("com.legend.server.MountProvider", 1),
            // (com.legend.sql.SqlRewriter, 1: no longer a hook, 2026-12-04, the one-edition program's build 3, the user's ruling "Okay we can delete the second PlanGen" -- the edge's
            // classes that implemented it, legend-engine's in-list protocol and plan variables, deleted; the product's
            // rewriters keep it; a shrink)
            // (com.legend.sql.dialect.AnsiSqlRenderer, 10, and com.legend.sql.dialect.SqlDialect, 110: no longer hooks with
            // the setup-SQL build, 2026-12-05, a down move measured by this guard -- the tests' harness's DuckDB and Postgres,
            // compat.HarnessText, the last classes outside the product that subclassed a dialect, deleted; the product's
            // own DuckDB and Postgres adapt text written for H2, and no class outside com.legend.sql.dialect may extend
            // a dialect (ArchitectureTest.noDialectIsExtendedOutsideItsPackage). The planner still asks a database's
            // dialect those 120 times: calls into the product's own SQL layer, which no door or harness supplies)
            Map.entry("com.legend.test.Audience", 4),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Queries", 2),
            Map.entry("com.legend.testdatagen.TestDataPlanner$Views", 1),
            // 13 -> 10 (2026-12-04, the one-seam program's build C, a shrink: the run's four printed sides, one member
            // each, are one call, TestRunner$Moved#printed; an error's words stay one call, BodyRun#caughtMessage)
            // 10 -> 3 (2026-12-04, the one-seam program's build 1, a shrink: the hold deleted -- listener, writing, decide
            // and afterFailure, and their seven call sites in BodyRun and TestRunner; judged, printed and caught remain)
            Map.entry("com.legend.testexec.EdgeHearing", 3),
            Map.entry("com.legend.testexec.EdgeRun", 3),
            // (com.legend.testexec.SideReader, 5, and com.legend.testexecutionplan.AssertListener, 10: no longer hooks,
            // 2026-12-04, the one-seam program's build 1, a shrink -- the edge implemented them only for the hold, the
            // held appeals' reader after the run, Appeals.reader, and the listener that kept reports back,
            // Appeals.Keeping)
            // (9 until piece 2A's build, 2026-12-05, a shrink: a host judge's assert sides written as statements of
            // the body's program, one call site of the edge's fewer)
            Map.entry("com.legend.testexecutionplan.Edge", 8),
            Map.entry("com.legend.testexecutionplan.Extension", 2),
            Map.entry("com.legend.testexecutionplan.ExtensionCodec", 4),
            // (com.legend.testexecutionplan.Failure$Kinded, 2, com.legend.testplan.EngineTestText, 15, and
            // com.legend.testplan.TextCollector, 9: deleted 2026-12-04 with the old SQL-text arm, the one-seam program's
            // build 1, a shrink -- the corpus's door recognises such an assert, the generic node carries it)
            // 7 -> 5 (2026-12-04, build 3 of the one-edition program's commit Z, the user's ruling "Okay we can delete the second PlanGen", a shrink: the step after inlining it handed out, afterInlining(),
            // deleted -- TestPlanner.afterInlining and its two callers through the test door gone; the seed SQL's two and the
            // body's check remain)
            // 5 -> 2 (2026-12-04, build 3 of the one-edition program's audit, its fix F1, a shrink measured by this guard:
            // the body's check, UpstreamPlans#check, deleted, and three call sites with it; the seed SQL's two remain,
            // SeedSqlForms.assertForm)
            Map.entry("com.legend.testplan.UpstreamPlans", 2));

    /** Each hook's "what am I" methods (each a flag in disguise, to delete). */
    static final Set<String> WHAT_AM_I = Set.of(
            // measured 2026-12-03 (the guard's first reading): the dialects' capability questions (a hook while the
            // harness subclasses a dialect, compat.HarnessText, until C04), the run's recorder's records(), the
            // comparison rule's and the edition rows' own questions, the interim planner.Edition
            "com.legend.compiler.spec.CrossTypeRule#answersAKeptComparisonByItsTypes",
            "com.legend.compiler.spec.CrossTypeRule#readsBodies",
            "com.legend.compiler.spec.edition.EditionRows#edition",
            "com.legend.compiler.spec.edition.EditionRows#impossibleCastIsTheDatabases",
            // (com.legend.planner.Edition#typedIn: deleted build 4 of the one-edition program, 2026-12-04 with the interface; a down move)
            // (com.legend.server.LegendHttpServer$Routes#rawPath: gone 2026-12-07, the one-seam goal's deletes build, item 3 (server-rawpath-flag): every module is handed the request's URI and reads the raw or the decoded path it needs, Routes#answer(method, uri, body); the flag the server branched on is deleted; a shrink)
            // (the dialects' twelve capability questions, AnsiSqlRenderer's four and SqlDialect's eight: no longer a
            // hook's with the setup-SQL build, 2026-12-05, the dialects no hook since the harness's subclasses went; a down move.
            // They are each database's own facts, asked of the product's dialect)
            "com.legend.testexecutionplan.Edge#records");
            // (com.legend.testexecutionplan.Failure$Kinded#failureKind and com.legend.testplan.TextCollector#planning:
            // deleted 2026-12-04 with their hooks, the one-seam program's build 1, a shrink)

    @Test
    void theHooksAndTheirCallSitesAreThePinnedOnes_shrinkOnly() {
        JavaClasses classes = OneEditionFinishLineTest.imported();
        Map<String, Set<String>> sites = callSites(classes, hooks(classes, OneEditionFinishLineTest.pools()));
        Map<String, Integer> measured = new TreeMap<>();
        sites.forEach((hook, s) -> measured.put(hook, s.size()));
        int hooks = measured.size();
        int calls = measured.values().stream().mapToInt(Integer::intValue).sum();
        StringBuilder detail = new StringBuilder();
        sites.forEach((hook, s) -> {
            Integer pin = HOOK_CALL_SITES.get(hook);
            if (pin == null || s.size() != pin) {
                detail.append("\n  ").append(hook).append(": ").append(s.size()).append(" (pinned ")
                        .append(pin == null ? "none: a NEW hook" : pin).append(")");
                s.forEach(site -> detail.append("\n      ").append(site));
            }
        });
        HOOK_CALL_SITES.keySet().stream().filter(h -> !measured.containsKey(h))
                .forEach(h -> detail.append("\n  ").append(h).append(": gone (unpin it)"));
        assertEquals(new TreeMap<>(HOOK_CALL_SITES), measured, "THE ONE-SEAM GOAL (AGENTS.md): hooks " + hooks
                + " (target 4), call sites " + calls + " (target 4). A new hook or call site is refused (a glorified if,"
                + " the user, 2026-12-03); fewer is pinned down in its change. The moves:" + detail
                + "\nThe measure, as pinned:\n" + asPinned(sites));
    }

    @Test
    void theWhatAmIMethodsAreThePinnedOnes_shrinkOnly() {
        JavaClasses classes = OneEditionFinishLineTest.imported();
        Set<String> measured = whatAmI(classes, hooks(classes, OneEditionFinishLineTest.pools()));
        assertEquals(new TreeSet<>(WHAT_AM_I), measured, "a hook's method that answers what it is (a flag in disguise,"
                + " the one-seam goal): a new one is refused; one that went is unpinned in its change");
    }

    /** The guard bites: a planted hook implemented in compatibility's package is found, its two planted call sites are
     *  counted, and its planted "what am I" method is listed. */
    @Test
    void theGuardSeesAPlantedHookItsCallsAndItsFlag() {
        JavaClasses planted = new ClassFileImporter().importClasses(com.legend.testplan.PlantedSeamHook.class,
                com.legend.compat.PlantedSeamHookImpl.class, com.legend.testexec.PlantedSeamCaller.class);
        Set<String> hooks = hooks(planted, Map.of());
        assertTrue(hooks.contains("com.legend.testplan.PlantedSeamHook"), "the planted hook unseen: " + hooks);
        // two direct calls, each in a static method (so each a wrapper too), and one call to a wrapper from another
        // class (PlantedSeamWrapperCaller): three
        assertEquals(3, callSites(new ClassFileImporter().importClasses(com.legend.testplan.PlantedSeamHook.class,
                com.legend.compat.PlantedSeamHookImpl.class, com.legend.testexec.PlantedSeamCaller.class,
                com.legend.testexec.PlantedSeamWrapperCaller.class), hooks).get("com.legend.testplan.PlantedSeamHook")
                .size(), "the planted call sites miscounted");
        assertEquals(Set.of("com.legend.testplan.PlantedSeamHook#isTheEdges"), whatAmI(planted, hooks),
                "the planted flag unseen");
    }
}
