// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.protocol.TypeExpression;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.legend.ArchitectureTest.*;

/**
 * THE SYSTEM'S ARCHITECTURE RULES (step 9's S6, count 8, 2026-11-30): the rules of {@link ArchitectureTest} whose subject
 * or rows span the core, the test runner and compatibility -- the test runner's own rules, compatibility's, and each rule
 * that judges the core together with them (the planners' listed entries, the doors, the run side, static state, the
 * edge's SQL writers, ...). They moved out of the core's tests unchanged and read what they read there: the product's
 * jars (the core and the test runner) and the edge's (the core's shipped edge and compatibility), here
 * //compatibility/test-runner:guardrails's {@code -Dlegend.product.jars} and {@code -Dlegend.edge.jars}. The core's
 * ArchitectureTest keeps the rules whose subject is the core alone, and the rules that hold of every class (run again
 * here over every module's jars, selected by method); the helpers and the rules both read are its, reached through the
 * static import above.
 */
@Tag("guardrail")
class SystemArchitectureTest {

    /** THE THREE MODULES' MAIN TREES (step 9's S11, 2026-11-30): the module, then each root its main code stands under. */
    static final java.util.List<java.util.Map.Entry<String, String>> MAIN_TREES = java.util.List.of(
            java.util.Map.entry("core", "core/src/main"),
            java.util.Map.entry("test-runner", "test-runner/src/main"),
            java.util.Map.entry("compatibility", "compatibility/test-harness/src/main"),
            java.util.Map.entry("compatibility", "compatibility/test-runner/src/main"));

    private static final java.util.regex.Pattern PACKAGE =
            java.util.regex.Pattern.compile("^package\\s+([\\w.]+)\\s*;", java.util.regex.Pattern.MULTILINE);

    /** Each package that two modules' main code declares, "package [modules]", from {@code declared} (a module -> the
     *  texts of its main sources). */
    static java.util.List<String> splitPackages(java.util.Map<String, java.util.List<String>> declared) {
        java.util.Map<String, java.util.Set<String>> homes = new java.util.TreeMap<>();
        declared.forEach((module, texts) -> texts.forEach(text -> {
            java.util.regex.Matcher m = PACKAGE.matcher(JavaText.code(text)[0]);
            if (m.find()) {
                homes.computeIfAbsent(m.group(1), k -> new java.util.TreeSet<>()).add(module);
            }
        }));
        return homes.entrySet().stream().filter(e -> e.getValue().size() > 1)
                .map(e -> e.getKey() + " " + e.getValue()).toList();
    }

    /**
     * THE LOCK: NO PACKAGE IS IN BOTH THE CORE AND ANOTHER MODULE (step 9's S11, 2026-11-30; the plan's section 2.2: "a
     * package shared across the wall lets the outer module read the core's package-private members"). Every package
     * the main code of the core, the test runner or compatibility declares is declared by one of the three alone. The
     * three split packages the move left are closed: the root package's test doors went to the test runner's own
     * ({@code com.legend.testdoor}), the tests' harness and legend-engine's test runner left the edge's package for
     * compatibility's ({@code com.legend.compat}), and spec's probe left the test planner's ({@code rcorpus}). Main
     * code alone: a test of another module may stand in a core package -- a planted class must stand in the package
     * the rule it bites judges.
     */
    @Test
    void noPackageIsInBothTheCoreAndAnotherModule() {
        java.util.Map<String, java.util.List<String>> declared = new java.util.TreeMap<>();
        for (java.util.Map.Entry<String, String> tree : MAIN_TREES) {
            for (java.nio.file.Path p : com.legend.testing.SourceFiles.under(tree.getValue())) {
                if (p.toString().endsWith(".java")) {
                    try {
                        declared.computeIfAbsent(tree.getKey(), k -> new java.util.ArrayList<>())
                                .add(java.nio.file.Files.readString(p));
                    } catch (java.io.IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(declared.getOrDefault("core", java.util.List.of()).size() > 1000
                && declared.getOrDefault("test-runner", java.util.List.of()).size() > 50
                && declared.getOrDefault("compatibility", java.util.List.of()).size() > 20,
                "the three modules' main trees are read: " + declared.entrySet().stream()
                        .map(e -> e.getKey() + "=" + e.getValue().size()).toList());
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), splitPackages(declared),
                "a package two modules' main code declares: the outer one reads the other's package-private members");
    }

    /**
     * THE LOCK ON THE OTHER MODULES' TESTS (step 9's S11, 2026-11-30; the user: "yes fix the real tests and add guard").
     * A test class of the test runner or of compatibility may stand in a core package -- a planted class must, to be
     * judged by the rule it bites -- but it reaches no class or member of the core's main code (the core's jars and its
     * edge's) that is not public: none package-private, none private, and none protected from outside a subclass. Four
     * tests did until this slice (the edge's EngineTable.DOOR, a plan template's maker -- deleted 2026-12-04 with the
     * plan text for tests --, PureV1Routes.asLegendEngine and UpstreamTies.rule; exec's PlanRunner.executionsBound),
     * each moved to a public entry or into the core's own tests.
     * What a bytecode read cannot see, and this does not claim: a compile-time constant (javac inlines it) and
     * reflection. Their tests reading the core's own test helpers (the guards' twins, the shared fixtures) are test code
     * sharing test code, outside this rule.
     */
    @Test
    void noOuterTestReachesTheCoresPackagePrivateCode() {
        java.util.List<String> reaches = outerReaches(false);
        org.junit.jupiter.api.Assertions.assertTrue(OUTER_CLASSES_READ[0] > 200, "the outer modules' test classes are"
                + " read: " + OUTER_CLASSES_READ[0]);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), reaches, "a test of the test runner or of"
                + " compatibility reaches a part of the core's main code that is not public: go through a public entry,"
                + " or move the check into the core's own tests");
    }

    /** The rule bites: the planted class reaching {@code PureMessages.noRowIdentifiers} (package-private) is named
     *  (2026-12-04, build 3 of the one-edition program: the planted member moved off the deleted plan-template class,
     *  the user's ruling "Okay we can delete the second PlanGen"; the rule is unchanged). */
    @Test
    void theOuterTestsLockBites() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("com.legend.edge.PlantedCoreInternalsReach ->"
                + " the member com.legend.edge.PureMessages.noRowIdentifiers("
                + "com.legend.testdatagen.TestDataPlanner$NoRowIdentifiers)"), outerReaches(true));
    }

    /** The other modules' test trees, whose classes the rule above reads from {@code :outer_test_jars}. */
    private static final java.util.List<String> OUTER_TEST_TREES = java.util.List.of("test-runner/src/test/java",
            "compatibility/test-runner/src/test/java", "compatibility/test-harness/src/test/java");

    /**
     * WHAT THE OUTER-TEST RULE DOES NOT READ CANNOT REACH (the audit of step 9's S11, 2026-11-30, S4: the jar list is
     * written by hand, and tests compiled inline in their own target -- DataDeliveryMatrixPostgresTest, the equality
     * measure -- are in none of its libraries). Every class of the outer modules' test trees is either read by the rule
     * above (a class of {@code :outer_test_jars}) or stands in a package the core's main code does not declare, where it
     * can reach nothing of the core that is not public. A class whose simple name starts with "Planted" is the rule's
     * own bite, read by {@link #theOuterTestsLockBites} and left out of the real run.
     */
    @Test
    void anOuterTestTheRuleDoesNotReadStandsInNoCorePackage() {
        java.util.Set<String> corePackages = new java.util.HashSet<>();
        importJars("legend.core.jars", "legend.core_edge.jars").forEach(c -> corePackages.add(c.getPackageName()));
        java.util.Set<String> read = new java.util.HashSet<>();
        importJars("legend.outer_test.jars").forEach(c -> read.add(c.getName()));
        java.util.List<String> unread = new java.util.ArrayList<>();
        int sources = 0;
        for (String tree : OUTER_TEST_TREES) {
            for (java.nio.file.Path p : com.legend.testing.SourceFiles.under(tree)) {
                String path = com.legend.testing.SourceFiles.path(p);
                if (!path.endsWith(".java")) {
                    continue;
                }
                sources++;
                String name = path.substring(path.indexOf(tree) + tree.length() + 1, path.length() - ".java".length())
                        .replace('/', '.');
                String pkg = name.substring(0, name.lastIndexOf('.'));
                if (!read.contains(name) && corePackages.contains(pkg)) {
                    unread.add(name);
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(sources > 120, "the outer modules' test sources are declared: "
                + sources);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), unread, "an outer test class in a package of"
                + " the core's main code that the outer-test rule does not read: add its library to :outer_test_jars");
    }

    /** How many outer test classes the last read imported (a floor, so an empty jar list fails). */
    private static final int[] OUTER_CLASSES_READ = new int[1];

    /** Each reach of an outer test class into a part of the core's main code that is not public, "top class -> what";
     *  the planted classes alone where {@code planted}, every other class otherwise. */
    static java.util.List<String> outerReaches(boolean planted) {
        java.util.Set<String> core = new java.util.HashSet<>();
        importJars("legend.core.jars", "legend.core_edge.jars").forEach(c -> core.add(c.getName()));
        JavaClasses all = importJars("legend.core.jars", "legend.core_edge.jars", "legend.outer_test.jars");
        java.util.Set<String> out = new java.util.TreeSet<>();
        int read = 0;
        for (com.tngtech.archunit.core.domain.JavaClass c : all) {
            if (core.contains(c.getName())) {
                continue;
            }
            read++;
            String top = c.getName().replaceAll("\\$.*$", "");
            if (top.substring(top.lastIndexOf('.') + 1).startsWith("Planted") != planted) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaAccess<?> a : c.getAccessesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass owner = a.getTargetOwner();
                if (!core.contains(owner.getName())) {
                    continue;
                }
                if (!visible(owner)) {
                    out.add(top + " -> the class " + owner.getName());
                    continue;
                }
                java.util.Optional<? extends com.tngtech.archunit.core.domain.JavaMember> m = a.getTarget().resolveMember();
                if (m.isPresent() && !reachable(m.get(), c)) {
                    out.add(top + " -> the member " + m.get().getFullName());
                }
            }
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass t = d.getTargetClass().getBaseComponentType();
                if (core.contains(t.getName()) && !visible(t)) {
                    out.add(top + " -> the class " + t.getName());
                }
            }
        }
        if (!planted) {
            OUTER_CLASSES_READ[0] = read;
        }
        return java.util.List.copyOf(out);
    }

    /** Whether code in another package may name {@code k}: it and every class it is nested in public (or protected). */
    private static boolean visible(com.tngtech.archunit.core.domain.JavaClass k) {
        for (java.util.Optional<com.tngtech.archunit.core.domain.JavaClass> at = java.util.Optional.of(k); at.isPresent();
                at = at.get().getEnclosingClass()) {
            java.util.Set<com.tngtech.archunit.core.domain.JavaModifier> mods = at.get().getModifiers();
            if (!mods.contains(com.tngtech.archunit.core.domain.JavaModifier.PUBLIC)
                    && !mods.contains(com.tngtech.archunit.core.domain.JavaModifier.PROTECTED)) {
                return false;
            }
        }
        return true;
    }

    /** Whether {@code from}, a class of another package, may reach {@code m}: public, or protected from a subclass of
     *  its owner (or from a class nested in one). */
    private static boolean reachable(com.tngtech.archunit.core.domain.JavaMember m,
            com.tngtech.archunit.core.domain.JavaClass from) {
        java.util.Set<com.tngtech.archunit.core.domain.JavaModifier> mods = m.getModifiers();
        if (mods.contains(com.tngtech.archunit.core.domain.JavaModifier.PUBLIC)) {
            return true;
        }
        if (!mods.contains(com.tngtech.archunit.core.domain.JavaModifier.PROTECTED)) {
            return false;
        }
        for (java.util.Optional<com.tngtech.archunit.core.domain.JavaClass> at = java.util.Optional.of(from);
                at.isPresent(); at = at.get().getEnclosingClass()) {
            if (at.get().isAssignableTo(m.getOwner().getName())) {
                return true;
            }
        }
        return false;
    }

    /** The lock bites: a package two modules declare is named, one module's own is not, and a commented-out
     *  declaration is no declaration. */
    @Test
    void theLockBites() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("com.legend.edge [compatibility, core]"),
                splitPackages(java.util.Map.of(
                        "core", java.util.List.of("package com.legend.edge;\nclass A {}", "package com.legend.sql;"),
                        "compatibility", java.util.List.of("// package com.legend.sql;\npackage com.legend.edge;",
                                "package com.legend.compat;"))));
    }

    /** THE PLANNERS' LISTED ENTRIES REACHED BY THE TEST RUNNER AND COMPATIBILITY (step 9's S6, count 8, 2026-11-30): the
     *  rows of {@code ArchitectureTest.PLANNER_ENTRIES} whose callers are the test runner's (the test door, the test
     *  body's options, the decision probe) or compatibility's (the SQL-text arm's facade), moved from the core's list with
     *  their dated notes -- a path move. {@link #ALL_PLANNER_ENTRIES} is the two lists as one. */
    /** The spelling doors with the test runner's (step 9's S6, count 8, 2026-11-30: rows of the core's
     *  SPELLING_DOOR_OWNERS until then): the test body's door's options and the test planner's, each handing its style on
     *  to the planning half's. */
    static final java.util.Set<String> SYSTEM_SPELLING_DOOR_OWNERS = java.util.Set.copyOf(java.util.stream.Stream.concat(
            SPELLING_DOOR_OWNERS.stream(), java.util.stream.Stream.of("com.legend.testdoor.ExecuteOptions",
                    "com.legend.testplan.PlanningOptions")).toList());

    static final com.tngtech.archunit.lang.ArchRule SYSTEM_ONLY_THE_EDGE_CALLS_THE_SPELLING_DOORS =
            onlyTheEdgeCallsTheSpellingDoors(SYSTEM_SPELLING_DOOR_OWNERS, java.util.List.of("com.legend.TypedQuery",
                    "com.legend.Execution", "com.legend.testdoor.ExecuteOptions"));

    /** The load-step makers with the test runner's, a test body's effects (step 9's S6, count 8, 2026-11-30: a row of the
     *  core's LOAD_STEP_MAKERS until then). */
    static final java.util.List<String> SYSTEM_LOAD_STEP_MAKERS = java.util.stream.Stream.concat(
            LOAD_STEP_MAKERS.stream(), java.util.stream.Stream.of("com.legend.testplan.EffectPlanner")).toList();

    /** The inliners that are not a preparation, with the test runner's and compatibility's (the one-seam program's
     *  build 2 and its third audit's M2, 2026-12-04; the core's own are {@code ArchitectureTest.INLINER_SITES}): each
     *  method that makes one with the public constructor or the verdict source's factory, and why what it inlines is no
     *  statement planned on its own. */
    static final java.util.Map<String, String> SYSTEM_INLINER_SITES = java.util.stream.Stream.concat(
            INLINER_SITES.entrySet().stream(), java.util.Map.of(
                    "com.legend.testplan.AssertVerdicts#quantifiedShape", "a quantified verdict's source collection"
                            + " reduced to its literal elements for the unroll; each element's assert planned as any",
                    "com.legend.testplan.TestKinds#eagerReads", "a statement searched for the size(execute(...)) reads"
                            + " it holds; each execute's chain planned by the frame planner, the statement prepared by the"
                            + " statement road",
                    "com.legend.compat.SqlTextAtTheDoor#producerOver", "the runtime argument, read as an execution"
                            + " context (data)",
                    "com.legend.compat.SqlTextAtTheDoor#helperFrame", "a helper's body searched for the execute(...) it"
                            + " answers, read for its frame's facts; the rows planned through the one preparation",
                    "com.legend.compat.SqlTextVerdicts#lookThrough", "an assert's side looked through for the plan"
                            + " producer and its scope; the scope's lets carried and planned downstream",
                    "com.legend.compat.UpstreamPrints#throughHelpers", "a statement rewritten by the door before the"
                            + " planner (admit: program -> program); the planner prepares it as any statement",
                    "com.legend.compat.UpstreamPrints#holdsAPrintAsPlanned", "a statement looked through for a print;"
                            + " a Boolean, nothing kept").entrySet().stream())
            .collect(java.util.stream.Collectors.toUnmodifiableMap(java.util.Map.Entry::getKey,
                    java.util.Map.Entry::getValue));

    /** THE ONE PREPARATION over the system ({@code ArchitectureTest.thePointAfterInliningIsReachedThroughTheOnePreparation},
     *  with the test runner's and compatibility's sites): no module's main code reaches the planner's point after
     *  inlining but through {@code BodyPlanner.inlined}; the test runner's sides reach it through
     *  {@code BodyPlanner.side}. */
    @Test
    void thePointAfterInliningIsReachedThroughTheOnePreparationInTheSystem() {
        onePreparation(SYSTEM_INLINER_SITES).check(CORE_PROD_CLASSES);
    }

    /** P2, a load's steps, over the system: {@code ArchitectureTest.onlyThePlannersMakersMakeALoadStep} with the test
     *  runner's maker (the core's rule reads the core alone). */
    @Test
    void onlyThePlannersMakersMakeALoadStepInTheSystem() {
        onlyTheseMakeALoadStep(SYSTEM_LOAD_STEP_MAKERS).check(CORE_PROD_CLASSES);
    }

    static final java.util.Map<String, java.util.Set<String>> SYSTEM_PLANNER_ENTRIES = entries(
            // the test door, from the root's TestExecution: a test body's plan, and its facts (C5-J item 2, 2026-11-15:
            // the facts a runner reads before a body is planned, the record the body's plan carries)
            "testplan.TestPlanner#plan(com.legend.TypedQuery, java.lang.String, com.legend.testplan.PlanningOptions)",
            "com.legend.testdoor.TestExecution",
            "testplan.TestPlanner#facts(com.legend.TypedQuery)", "com.legend.testdoor.TestExecution",
            // the corpus's catalog preload, planned (2026-12-01, docs/records/corpus-catalog-preload-2026-12-01.md): the
            // preload door's planning call
            "testplan.TestPlanner#catalogPreload(com.legend.compiler.element.ModelContext, java.lang.String)",
            "com.legend.testdoor.TestExecution",
            // the effect scan (2026-11-30, step 9's S9: Compiler#hasStatementEffects moved to the test door, the scan the
            // test planner's ProgramFacts) -- the test door's one planning call, as the Compiler's row was
            "testplan.ProgramFacts#statementEffects(com.legend.protocol.spec.ValueSpecification, "
                    + "com.legend.compiler.element.ModelContext)",
            "com.legend.testdoor.TestExecution",
            // (testplan.ScanOrder#stabilize(SqlQuery, Set), the harness's stable scan order's: the row and the caller gone,
            // 2026-11-30, step 8's part B's B9, carried by step 9 (the user: "okay lets fail that test - seems like a bad test to depend on without ordering"): the scan-order imitation deleted, the overload private)
            // W9's judge half, S2c (2026-11-16; the orchestrator's ruling (b), one facade, one row): the engine-text arm
            // is the edge's (compat.SqlTextVerdicts), and every read it makes of the test planner, the planner or the
            // lowering is the facade's (testplan.EngineTextPlanning), each of its members admitted (until 2026-11-17) by one row --
            // S2b's EngineTestText#arm allowance gone with the arm's move (docs/records/e-java-w9-judge-half-2026-11-16.md)
            // C4 (2026-11-17, the orchestrator's ruling (b)): the hook's routing gates moved to the edge's
            // implementation, EdgeEngineTestText, which reads the test planner through the same facade.
            // Its members LISTED, no "#*" (2026-11-17, the GUARD stream's C.4; the edge audit's C.4 and the
            // orchestrator's step-A ruling, "one named facade, members listed, no #*"): a member the edge newly reaches
            // is a row here, by its full signature and callers; OpenClassMembersTest pins the facade's whole member set
            // (active, defer, planSide, scalarRow, both textEquals, verdictBatch and why: the edge's engine-text rows
            // under the database judge, deleted with its appeal path -- A4 of the compatibility program, stage A
            // ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move
            // guards down"))
            // THE ONE-SEAM PROGRAM'S BUILD 1 (2026-12-04): the old SQL-text arm deleted, its door's reads of the test
            // planner are the facade's four left -- a paged chain's population and the referee's enumerations (the
            // door, compat.SqlTextAtTheDoor, which recognises the assert), a date-time's spelling in a zone (the door's
            // shapes, compat.SqlTextVerdicts). 30 rows deleted with the arm (appeal, appealOn, both asks, bare,
            // calleeFqn, check, collector, ctx, env, evalSide, frame, hook, judgment, letPrefix, marking, planned,
            // plannedSide, restoreMarking, shapeOf, side, specs, splice, tableReplace, target, values, withCollector,
            // withFrame, withOwnLets, withTableReplace); two callers moved from SqlTextVerdicts to the door (a move); a
            // shrink.
            // the replay referee's database (2026-11-30, step 9's S7: database.Databases.REPLAY_REFEREE until then, a
            // product constant outside the planners; the test runner's since, where the referee's copy of a seed is made):
            // the door reads it to name the database its ledger is spelt in (the old arm's SqlTextVerdicts until build 1,
            // 2026-12-04: a move)
            "testplan.RefereeCopy#DATABASE", "com.legend.compat.SqlTextAtTheDoor",
            // (EngineTextPlanning's four reads -- enumsOf, inZone, isoTimestamp, unpagedRead: gone 2026-12-04, the one-seam
            // program's build 1 and its audit (fix 3), the facade deleted and its reads moved to compatibility (inZone to
            // the harness's referee, which shifts a seed's date-time into the connection's zone); a shrink)
            // (census J29's legend-pure words of the database judge's failures, the edge's UpstreamVerdictWords, and the
            // product parts it read -- VerdictSql#represented, gone at item 3's S0, and VerdictSql#quoted: gone from this
            // census 2026-11-21, item 3's S3, a shrink, with UpstreamVerdictWords)
            // (VerdictWords$Reads#CANONS until 2026-11-18, then VerdictReads#CANONS -- the enum left the two-form kind
            // for its own type, the GUARD stream's re-cut on train 15 1931d419b1 -- deleted with legend-pure's canon
            // reading in A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the
            // user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the database judge reads no
            // compatibility audience's canons, the host judge being the only judge in compatibility)
            // the test door's options, from the root's ExecuteOptions: planning's half, a record of closed words (its
            // PlanStyle parameter 2026-11-15, phase D's D1.0, merged with main's #101 in ca5c4338f9; dated 2026-11-17 by
            // the GUARD stream's C.13-CI, which found the row changed with no note)
            "testplan.PlanningOptions#<init>(com.legend.testexecutionplan.Edge, com.legend.executionplan.DataStores, "
                    + "java.util.Set, com.legend.testplan.PlanningOptions$JudgeMode, "
                    + "java.util.Set, com.legend.database.PlanStyle)",
            "com.legend.testdoor.ExecuteOptions",
            // phase D's D1.0 (merged 2026-11-15): the test door's plan style, the product's or the edge's
            "testplan.PlanningOptions#withStyle(com.legend.database.PlanStyle)", "com.legend.testdoor.ExecuteOptions",
            "testplan.PlanningOptions#edge()", "com.legend.testdoor.ExecuteOptions",
            "testplan.PlanningOptions#judgeMode()", "com.legend.testdoor.ExecuteOptions",
            // (testplan.PlanningOptions#judgingRules() gone 2026-11-18, train 17: the judging rules deleted)
            // testplan.PlanningOptions#rules(boolean) from ExecuteOptions gone (2026-11-17, census C1: the edge hook names
            // its run's rules, Edge.rules())
            // (testplan.PlanningOptions#withEngineCompat(boolean) gone 2026-11-17, census C1: the rules are the edge
            // hook's, Edge.rules())
            "testplan.PlanningOptions#withFeatures(java.util.Set)", "com.legend.testdoor.ExecuteOptions",
            "testplan.PlanningOptions#withJudgeMode(com.legend.testplan.PlanningOptions$JudgeMode)",
            "com.legend.testdoor.ExecuteOptions",
            "testplan.PlanningOptions#withOptions(java.util.Set)", "com.legend.testdoor.ExecuteOptions",
            // (the harness's SQL-text arm in the options, PlanningOptions#withSqlTextArm from ExecuteOptions -- L8,
            // 2026-12-02, census C09: deleted with the arm, the one-seam program's build 1, 2026-12-04; a shrink)
            // the harness's plan texts in the options (the one-edition program's L7, 2026-12-03, census C07a and C07b: the
            // door definition installs them through ExecuteOptions#withUpstreamPlans; a facet of the door's style until
            // then)
            "testplan.PlanningOptions#withUpstreamPlans(com.legend.testplan.UpstreamPlans)",
            "com.legend.testdoor.ExecuteOptions",
            // the product's plan text and SQL-text arm, which a door's parts name (the one-seam audit, 2026-12-03, the user's "we can do A": the product's own object where an absent hook was checked at each reader -- INTERIM under the one-seam goal (AGENTS.md): still a hook, its call sites counted by OneSeamLedgerTest and to collapse to one)
            "testplan.NoUpstreamPlans#NONE", "com.legend.compat.HarnessDoor",
            // (testplan.NoEngineTestText#NONE from HarnessDoor and Harness: deleted with the arm, the one-seam program's
            // build 1, 2026-12-04; a shrink)
            // the judges a door allows in the options (L8, 2026-12-02, census C26's link "onto the setting's judges"; the
            // independent audit's finding 1): set by the doors through ExecuteOptions#withJudges
            "testplan.PlanningOptions#withJudges(java.util.Set)", "com.legend.testdoor.ExecuteOptions",
            // the options over the preloaded catalog (2026-12-01, the corpus's preload): the switch, and its reader
            "testplan.PlanningOptions#withCatalogPreloaded()", "com.legend.testdoor.ExecuteOptions",
            "testplan.PlanningOptions#catalogPreloaded()", "com.legend.testdoor.ExecuteOptions",
            // the doors' definition (the one-edition program's L8, 2026-12-02): a door's judges are its parts -- the
            // host's at a compatibility door, any at lite's own, BOTH its default there -- read where the doors are
            // defined once, compat.HarnessDoor (until then by PCT's and the corpus's tests, outside these jars)
            // + a legend-engine project's own tests' door, which allows the host's judge alone (L8, the audit's finding 1)
            "testplan.PlanningOptions$JudgeMode#HOST",
            "com.legend.testdoor.ExecuteOptions com.legend.compat.HarnessDoor com.legend.compat.EngineProjectAudience",
            "testplan.PlanningOptions$JudgeMode#BOTH", "com.legend.compat.HarnessDoor",
            "testplan.PlanningOptions$JudgeMode#valueOf(java.lang.String)", "com.legend.compat.HarnessDoor",
            // the core's caller (com.legend.Compiler) is the core's row
            "lowering.PlatformRegistrations#current()", "com.legend.probe.Shadow");

    /** The core's rows and the system's, by entry, their callers joined: what every module's classes may reach. */
    static final java.util.Map<String, java.util.Set<String>> ALL_PLANNER_ENTRIES = joined(PLANNER_ENTRIES,
            SYSTEM_PLANNER_ENTRIES);

    private static java.util.Map<String, java.util.Set<String>> joined(java.util.Map<String, java.util.Set<String>> a,
            java.util.Map<String, java.util.Set<String>> b) {
        java.util.Map<String, java.util.Set<String>> out = new java.util.TreeMap<>();
        a.forEach((k, v) -> out.computeIfAbsent(k, x -> new java.util.TreeSet<>()).addAll(v));
        b.forEach((k, v) -> out.computeIfAbsent(k, x -> new java.util.TreeSet<>()).addAll(v));
        out.replaceAll((k, v) -> java.util.Set.copyOf(v));
        return java.util.Collections.unmodifiableMap(out);
    }

    /** {@code ArchitectureTest.PLANNER_ENTRIES_ONLY} over {@link #ALL_PLANNER_ENTRIES}: the same rule, every module's
     *  rows. */
    static final com.tngtech.archunit.lang.ArchRule SYSTEM_PLANNER_ENTRIES_ONLY = noClasses()
            .that(com.tngtech.archunit.base.DescribedPredicate.describe("are outside the planners",
                    (com.tngtech.archunit.core.domain.JavaClass c) -> !plannersPackage(c.getPackageName())))
            .should().accessTargetWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a member of the planner, the test planner or the lowering not listed in PLANNER_ENTRIES for its"
                            + " caller, by its full signature",
                    (com.tngtech.archunit.core.domain.JavaAccess<?> a) -> plannersPackage(a.getTargetOwner().getPackageName())
                            && !ALL_PLANNER_ENTRIES.getOrDefault(entryKey(a), java.util.Set.of()).contains(callerOf(a))))
            .as("J1 (2026-11-14), T3 (2026-11-14): the planners are reached from outside by their listed entry points"
                    + " alone, each by its full signature from its listed callers (every module's)");


    /** One class of every product library (`tools/deps/core-layers.txt`, plus `:duckdb_load`), by library. */
    static final java.util.Map<String, String> PRODUCT_LIBRARIES = java.util.Map.ofEntries(
            java.util.Map.entry("spi", "com.legend.spi.ElementSink"),
            java.util.Map.entry("cache", "com.legend.cache.ContentStore"),
            java.util.Map.entry("values", "com.legend.values.PureDateLiteral"),
            java.util.Map.entry("error", "com.legend.error.LegendCompileException"),
            java.util.Map.entry("lexer", "com.legend.lexer.Lexer"),
            java.util.Map.entry("sql", "com.legend.sql.SqlQuery"),
            java.util.Map.entry("protocol", "com.legend.protocol.Protocol"),
            java.util.Map.entry("model", "com.legend.model.ConnectionDefinition"),
            java.util.Map.entry("parser", "com.legend.parser.ElementParser"),
            java.util.Map.entry("door", "com.legend.door.ModelFromText"),
            java.util.Map.entry("builtin", "com.legend.builtin.Pure"),
            java.util.Map.entry("platform", "com.legend.platform.WalledBodies"),
            // D71, 2026-10-30: the judge layer, out of exec; the test's run since slice 5 (2026-11-09)
            java.util.Map.entry("testexec", "com.legend.testexec.TestRunner"),
            java.util.Map.entry("compiler_element_type", "com.legend.compiler.element.type.ExprType"),
            java.util.Map.entry("sql_dialect", "com.legend.sql.dialect.SqlDialect"),
            java.util.Map.entry("database", "com.legend.database.Databases"),
            java.util.Map.entry("compiler", "com.legend.compiler.NameResolver"),
            java.util.Map.entry("normalizer", "com.legend.normalizer.ModelNormalizer"),
            java.util.Map.entry("lineage", "com.legend.lineage.ColumnLineageRows"),
            java.util.Map.entry("validation", "com.legend.validation.ValidateDesugar"),
            java.util.Map.entry("lowering", "com.legend.lowering.Lowerer"),
            java.util.Map.entry("plan", "com.legend.plan.QueryPlan"),
            java.util.Map.entry("resolver", "com.legend.resolver.StoreResolver"),
            java.util.Map.entry("setup", "com.legend.setup.CsvSeed"),
            java.util.Map.entry("exec", "com.legend.exec.PlanRunner"),   // Executor until its deletion, 2026-10-27
            java.util.Map.entry("probe", "com.legend.probe.Shadow"),
            java.util.Map.entry("testdatagen", "com.legend.testdatagen.TestDataGenerationNatives"),
            java.util.Map.entry("execution_plan", "com.legend.executionplan.ExecutionPlan"),
            // 2026-11-08 (docs/PLAN_AS_DATA_2026_11_07.md, steps 2 and 3): a test body's plan as data, and the exec
            // package's program half, its own target until step 9's S8 (2026-11-30) folded it into exec
            java.util.Map.entry("test_plan", "com.legend.testexecutionplan.TestPlan"),
            java.util.Map.entry("result", "com.legend.result.Batch"),
            java.util.Map.entry("planner", "com.legend.Compiler"),
            java.util.Map.entry("lite_v1", "com.legend.server.LiteV1Api"),
            // the test-planning library (the test-is-the-product plan's M3c, R17 C7, 2026-10-31)
            java.util.Map.entry("testplan", "com.legend.testplan.TestDoor"),
            // the door (the driver until slice 5, 2026-11-09)
            java.util.Map.entry("execution", "com.legend.Execution"),
            java.util.Map.entry("ide", "com.legend.ide.ModelIndex"),
            java.util.Map.entry("test", "com.legend.test.PureTestRunner"),
            java.util.Map.entry("server_lib", "com.legend.server.ConnectionResolver"),
            // DuckDB's cell types (:duckdb_load, with its Appender, until A2, 2026-11-10)
            java.util.Map.entry("duckdb_cells", "com.legend.exec.DuckDbCells"),
            // MongoDB's connector, beside the drivers (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12)
            java.util.Map.entry("mongodb_connector", "com.legend.exec.MongoDbConnector"),
            // Postgres's JSON cells, beside its driver (the plan path program's step 9, 2026-10-19): on the product
            // jars since 2026-10-30 (D69, the audit's finding: a registered JDBC class no rule here had judged)
            java.util.Map.entry("postgres_cells", "com.legend.exec.PostgresCells"));

    /**
     * Every rule here judges {@link #CORE_PROD_CLASSES}; a product library missing from it is a library
     * no rule sees (2026-10-03: {@code :duckdb_load} was). So the import must hold a class of every
     * product library, and nothing of the test support.
     */
    @Test
    void theImportIsEveryProductLibrary() {
        java.util.List<String> missing = PRODUCT_LIBRARIES.entrySet().stream()
                .filter(e -> !CORE_PROD_CLASSES.contain(e.getValue()))
                .map(e -> e.getKey() + " (" + e.getValue() + ")").sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), missing,
                "product libraries no ArchitectureTest rule sees — put them on //core:guardrails's classpath");
        java.util.List<String> support = CORE_PROD_CLASSES.stream().map(com.tngtech.archunit.core.domain.JavaClass::getName)
                .filter(n -> n.startsWith("com.legend.testing.") || n.startsWith("com.legend.tools.")).sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), support, "test support judged as product");
    }

    /** The test runner's libraries among {@link #PRODUCT_LIBRARIES} (//test-runner's since step 9's S5, 2026-11-30): in
     *  {@code :product_jars} still, so every rule here judges them as before, and in none of the core's own jars. */
    static final java.util.Set<String> TEST_RUNNER_LIBRARIES = java.util.Set.of("testexec", "test_plan",
            "testplan", "test",
            // the decision probe, //test-runner:probe since step 9's S10 (2026-11-30; the core's :probe until then)
            "probe");

    static boolean coreHolds(String className) {
        return CORE_ONLY_CLASSES.stream().anyMatch(c -> c.contain(className));
    }

    /** The core's own jars hold every product library but the test runner's, and no class of the test runner: the rule
     *  above judges the whole core and nothing above it. */
    @Test
    void theCoreJarsAreTheProductLessTheTestRunner() {
        java.util.List<String> missing = PRODUCT_LIBRARIES.entrySet().stream()
                .filter(e -> !TEST_RUNNER_LIBRARIES.contains(e.getKey()) && !coreHolds(e.getValue()))
                .map(e -> e.getKey() + " (" + e.getValue() + ")").sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), missing, "core libraries :core_jars lacks");
        java.util.List<String> runner = CORE_ONLY_CLASSES.stream().flatMap(JavaClasses::stream)
                .map(com.tngtech.archunit.core.domain.JavaClass::getName)
                .filter(n -> n.matches("com\\.legend\\.(test|testplan|testexec|testexecutionplan|probe)\\..*")
                        || n.equals("com.legend.testdoor.TestExecution") || n.equals("com.legend.testdoor.ExecuteOptions"))
                .sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), runner, "test-runner classes in :core_jars");
        org.junit.jupiter.api.Assertions.assertTrue(TEST_RUNNER_LIBRARIES.stream().allMatch(PRODUCT_LIBRARIES::containsKey),
                "a test-runner library no longer in PRODUCT_LIBRARIES: " + TEST_RUNNER_LIBRARIES);
    }

    /**
     * <strong>Invariant 4c — the root package is the TOP layer.</strong>
     * The acyclic-slices matcher {@code com.legend.(*)..} skips root
     * classes, so nothing structural prevented a phase from importing the
     * driver (Compiler/BodyDriver) — audit 19's blind spot. Phases
     * never call up into orchestration. (The harness bridge left
     * production in F1.2 — no exemption remains.)
     */
    @Test
    void phasesNeverDependOnTheDriverLayer() {
        noClasses()
            .that().resideOutsideOfPackage("com.legend")
            // the top layer is three packages since step C (D73, 2026-10-30): the root's doors, the plan machinery
            // (com.legend.planner) and the execution side's machinery (com.legend.driver); the test body's door its
            // own package since step 9's S11 (2026-11-30)
            .and().resideOutsideOfPackages("com.legend.testplan", "com.legend.planner", "com.legend.testdoor")
            // the server shell is a driver CONSUMER (HTTP/LSP/diagram on top
            // of Compiler) — a top-layer sibling, not a phase
            .and().resideOutsideOfPackage("com.legend.server..")
            // the product's test runner (batch 7a) is a driver CONSUMER too:
            // it discovers tests in a model and runs them through Compiler
            .and().resideOutsideOfPackage("com.legend.test..")
            .and().resideInAPackage("com.legend..")
            .should().dependOnClassesThat(namedAnyOf("com.legend.Compiler", "com.legend.testplan.BodyDriver"))
            .as("Invariant 4c: the root's doors, the planner and the test's planner are the top"
                    + " layer — audit 19; step C, D73; slice 5 (the driver deleted, 2026-11-09)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The planner writes no file (E-1 of the total-wall program, the user's ruling of 2026-11-12: the lean-SQL
     * sets' capture OUT of the product).</strong> The planner's library -- its doors, {@code com.legend.planner}, lowering,
     * the compilers, the resolver, the normalizer, the parser and the lexer, the SQL tree and its dialects -- opens no
     * file for writing: no {@code FileOutputStream}, {@code FileWriter} or
     * {@code RandomAccessFile}, and no {@code java.nio.file.Files} write. It compiles to WebAssembly too, where there is
     * no file to write. A capture is heard as a {@code planner.PlanningObserver} by the one that owns the file: the
     * server's query log ({@code server.QueryLog}, {@code --query-log FILE}, since step 9's S11, 2026-11-30), which the
     * core's tests' capture installs too ({@code com.legend.leansql.QueryCaptureListener}).
     */
    @Test
    void thePlannerWritesNoFile() {
        PLANNER_WRITES_NO_FILE.check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The test-planning library is the driver's alone (the test-is-the-product plan's B4, brought forward to
     * M3 by R17 C7, 2026-10-31).</strong> The kinds only a test's program holds -- effects, seeds, the eager run,
     * asserts -- are planned by {@code com.legend.testplan} through the planner's extension point
     * ({@code planner.ProgramKinds}); the build keeps it off the plan side ({@code //core:plan_side} carries no
     * {@code :testplan}), and this rule says it at the class level: no class outside the library and the driver
     * depends on it -- not the planner, so the product's query door plans none of a test's kinds, and not the server.
     * The server carries the driver (it runs a test body for its IDE), so its binary holds the library; no server
     * class reaches it. The driver calls it from M5 (R16): until then its callers are its tests.
     */
    @Test
    void theTestPlanningLibraryIsTheDriversAlone() {
        noClasses()
            // (the test body's door its own package since step 9's S11, 2026-11-30: com.legend's until then)
            .that().resideOutsideOfPackages("com.legend.testplan", "com.legend", "com.legend.testdoor")
            .should().dependOnClassesThat().resideInAPackage("com.legend.testplan")
            .as("B4, R17 C7: the test-planning library is the door's alone (the driver's until slice 5)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The program road's test entry has one caller (the test-is-the-product plan's M3c, 2026-10-31).</strong>
     * {@code PlanMaker.program} plans a body whatever it holds, a test's kinds by the hook it is handed; the
     * product's query door ({@code PlanMaker.plan}) refuses those kinds first (QueryDoor). Only the test-planning
     * library's door calls it.
     */
    @Test
    void theProgramRoadsTestEntryIsTheTestDoors() {
        PROGRAM_ROAD_TEST_ENTRY.check(CORE_PROD_CLASSES);
    }

    /** {@link #theProgramRoadsTestEntryIsTheTestDoors} over the hosts' doors as well (the final audit of 9af16fbe58's J2,
     *  2026-11-14: a class in the boundary's package {@code planner} called PlanMaker.program and had raw SQL
     *  planned, the rule reading core alone). */
    @Test
    void theHostsDoorsReachNotTheProgramRoadsTestEntry() {
        PROGRAM_ROAD_TEST_ENTRY.check(coreAndTheHostsDoors());
    }

    /**
     * <strong>A product statement is prepared by the planners alone (the C4 audit's M5, 2026-11-13).</strong>
     * {@code ProductStatements.prepare} is the first step of the product's road (the inliner, the resolver, the
     * cross-store and raw-SQL guards before the lowering); its plan and lowering steps ({@code planned}, {@code lower},
     * {@code lowerer}) are package-private to the planner. Only the planner's own package and the test planner's call
     * it, by a call or a reference. {@link #thePrepareRuleBitesAPlantedCaller} shows it bites.
     */
    @Test
    void aProductStatementIsPreparedByThePlannersAlone() {
        PREPARE_IS_THE_PLANNERS.check(CORE_PROD_CLASSES);
    }

    /** The rule of {@link #legendEnginesDoorTypesAQueryThroughItsSetting}. */
    static final com.tngtech.archunit.lang.ArchRule ENGINE_DOOR_TYPES_THROUGH_ITS_SETTING = noClasses()
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            .that().resideInAnyPackage("com.legend.edge", "com.legend.compat")
            .and().doNotHaveFullyQualifiedName("com.legend.edge.EngineComparisons")
            // legend-engine's service tests' runner: test machinery (leaving the product with the edition program's
            // step 9), which runs a test's body through the test door, never a request through a route
            .and().doNotHaveFullyQualifiedName("com.legend.compat.ServiceTestRunner")
            .should().accessTargetWhere(invokesWhere("Compiler.query or Compiler.queryResolved",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.Compiler.class)
                            && (a.getName().equals("query") || a.getName().equals("queryResolved"))))
            .as("the edition program's step 4 (2026-11-26): legend-engine's door types a query through its one"
                    + " admission, EngineComparisons.query, which hands over the door's comparison setting");

    /**
     * <strong>LEGEND-ENGINE'S DOOR TYPES A QUERY THROUGH ITS SETTING (2026-11-26, the audit of the edition program's
     * steps 4 and 5).</strong> A query typed by {@code Compiler.query} alone is typed under lite's comparison setting,
     * the default; a compatibility door hands its own (since the one-edition program's E-2, 2026-12-01, its edition,
     * {@code TypedQuery.inEdition}) before anything reads the query's
     * body or a body it reaches. That was a thing each route had to remember, and two did not: the test-data routes
     * typed their query for the door's raw-SQL check, which types the bodies the query reaches, so once lite read
     * bodies (step 4) they refused a legend-engine model whose function compares across types. Now the door has one
     * admission ({@code EngineComparisons.query}) and no other class of the edge may type a query at all.
     */
    @Test
    void legendEnginesDoorTypesAQueryThroughItsSetting() {
        ENGINE_DOOR_TYPES_THROUGH_ITS_SETTING.check(CORE_AND_EDGE_CLASSES);
    }

    /** {@link #aProductStatementIsPreparedByThePlannersAlone} over the hosts' doors as well (the follow-up audit's G1,
     *  2026-11-14): the boundary ({@code //wasm:boundary}, its package {@code planner}, outside the planners'), the
     *  tab's adapter ({@code //wasm:tab}), the engine module's entry ({@code //wasm:edge_tab}, the user's K2 ruling,
     *  2026-11-18) and the native entry ({@code //native:entry}) prepare no product statement either. */
    @Test
    void theHostsDoorsPrepareNoProductStatement() {
        JavaClasses classes = coreAndTheHostsDoors();
        // each host's door is held by the rule: none resides in the planners' packages, which the rule exempts
        for (String door : java.util.List.of("planner.Boundary", "planner.TabExports", "com.legend.edge.wasm.EngineExports",
                "com.legend.nativelib.Compiler")) {
            org.junit.jupiter.api.Assertions.assertFalse(classes.get(door).getPackageName().matches(
                    "com\\.legend\\.(planner|testplan)(\\..*)?"), door + " is exempt from the rule");
        }
        PREPARE_IS_THE_PLANNERS.check(classes);
    }

    /**
     * <strong>A MODEL'S RECORDS ARE READ BY THE CHECKED DOORS ALONE (the final audit of 9af16fbe58's J5,
     * 2026-11-14).</strong> The model's door ({@code model.ModelFromProtocol}: records in, the compiler's parsed model
     * out) is pure data -- its package reaches protocol, values and error alone (invariant 6j, {@link #modelIsPureData})
     * -- so it cannot ask the run's wall itself. Its callers do, and are these alone, default-deny: the parse doors,
     * {@code door.Parse} (whose {@code model} asks first; until C5-J item 1, 2026-11-15, the root's {@code Compiler}
     * called it directly, asking in {@code compileModel(records)}) and {@code door.ModelFromText} (whose {@code parse}
     * and {@code element} ask first). A new caller is named here the day it is written; since C5-J item 1 the wider
     * {@link #everyParseIsReachedThroughADoorThatAsks} holds every parse entry, this door's among them.
     */
    @Test
    void aModelsRecordsAreReadByTheCheckedDoorsAlone() {
        MODEL_RECORDS_BY_THE_CHECKED_DOORS.check(coreAndTheHostsDoors());
    }

    /**
     * <strong>EVERY PARSE IS REACHED THROUGH A DOOR THAT ASKS (C5-J item 1, 2026-11-15: a wider Java witness).</strong>
     * The lexer (phase A) is JDK-only (invariant 7a), the parser (the parser half of B, and C) depends on nothing above
     * it (7c), and the model's records door ({@code ModelFromProtocol}) is pure data (6j): none can ask the run's wall.
     * So outside them they are reached through the parse doors alone ({@link #PARSE_DOORS}: {@code door.Parse},
     * {@code door.ModelFromText} and the IDE's {@code ide.DocumentParse}), default-deny, by a call or a reference ({@link #PARSE_BY_THE_DOORS}); and every door
     * method that reaches one asks FIRST ({@link #parseDoorViolations}: a call of {@code RunScope.planning} on an
     * earlier line than its first parse), holds no lambda, makes no reference, and the doors hold no nested class --
     * ArchUnit reads a lambda's calls as its enclosing method's, so a question asked when a callback is MADE would pass
     * for one asked when it RUNS. A parse entry ({@link #isParseEntry}) is a constructor or a method of a lexer or
     * parser class that is not data the parse made or names (an exception, an enum, a record, the token stream), and
     * {@code ModelFromProtocol}'s {@code of} and {@code element}; the IDE's indexer reads a lexed document's tokens with
     * two of the parser's token helpers ({@link #TOKEN_READERS}), named. The embedded languages' readers are entries
     * too (C5-J's last round, A1, 2026-11-15): every method of an island's reader but a word's test it names
     * ({@link #ISLAND_READERS}, {@link #ISLAND_READER_HELPERS}), and a dialect's parse ({@code InputDialect#parse}); they
     * sit in the protocol layer, which cannot ask (7b), so their callers are the readers and dialects themselves
     * ({@link #ISLAND_DIALECTS}) and the door ({@code door.Parse}: {@code sqlIsland}, {@code tsIsland},
     * {@code tsItem}, {@code cypherIsland}), and the translators take the tree. Invariant 6i's sanctioned users of the grammar
     * parsers became the doors with it ({@link #parseMachineryIsUsedOnlyWhereSanctioned}). {@code PhaseEntriesRefusedInsideARunTest} pins
     * each door's refusal by its phase; {@link #theParseRulesBiteAPlantedCaller} shows both halves bite.
     */
    @Test
    void everyParseIsReachedThroughADoorThatAsks() {
        JavaClasses classes = coreAndTheHostsDoors();
        for (String door : PARSE_DOORS) {
            org.junit.jupiter.api.Assertions.assertTrue(classes.contain(door), "the import holds " + door);
        }
        // the SDLC's door to the compiler, which parses a model's text, is read too (the C5-J audit's nit, 2026-11-15)
        org.junit.jupiter.api.Assertions.assertTrue(classes.contain("com.legend.sdlc.grammar.CoreGrammar"),
                "the import holds the SDLC's grammar");
        PARSE_BY_THE_DOORS.check(classes);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), parseDoorViolations(classes, PARSE_DOORS));
    }

    /** The parse doors: each method asks the run's wall, then parses ({@link #everyParseIsReachedThroughADoorThatAsks}). */
    static final java.util.Set<String> PARSE_DOORS = java.util.Set.of("com.legend.door.Parse",
            "com.legend.door.ModelFromText", "com.legend.ide.DocumentParse");

    /**
     * <strong>THE PLANNER'S ENTRY POINTS, DEFAULT-DENY (the final audit of 9af16fbe58's J1, 2026-11-14; until then
     * LOWERING_IS_THE_PLANNERS listed what was forbidden, and a probe in the server's package reached five public routes
     * it did not name).</strong> Outside the planner, the test planner and the lowering's own packages (each with its
     * subpackages), a class -- core's, the root's {@code Compiler} among them (exempt until the C4 final fix round's T3,
     * 2026-11-14), the boundary's, the tab's adapter's, the native entry's -- reaches a member of those packages (a
     * call, a reference, a constructor, a field: an enum's constant too) ONLY if that member, by its full signature, is
     * listed in {@link #PLANNER_ENTRIES} with the class among its callers. Anything else -- a Lowerer constructed, a
     * lowering static, a frame's chain or CTE, an activity's SQL, a seed's planning, a routine table, a new overload of
     * a listed name, a listed entry from a class not its caller -- is refused, so a new route is named the day it is
     * called. Narrowed first, so no allowlist entry was needed for them: ProductStatements'
     * {@code planned}, {@code lower}, {@code lowerer} and {@code storeWrite}; BodyPlanner's {@code lowerAndPrepare},
     * {@code lowererFor}, {@code prepare} and {@code bare}; {@code PlanMaker.copyInto}; EnginePlans' {@code engineSql},
     * {@code engineTestSql} and {@code planModel}; {@code SidePlanner.prepare} and {@code PlanAllocations.node}. The
     * list moves only with a dated note naming the task. {@link #thePlannerEntriesRuleBitesAPlantedCaller} shows it
     * bites, on ten planted callers ({@code server.PlantedLowering}): the audit's five probes, a Lowerer constructed by
     * a call and by a reference, a view's fetch, a side's staging by its reference and the seedable lets' prefix.
     */
    @Test
    void thePlannersAreReachedByTheirListedEntriesAlone() {
        SYSTEM_PLANNER_ENTRIES_ONLY.check(CORE_PROD_CLASSES);
    }

    /** {@link #thePlannersAreReachedByTheirListedEntriesAlone} over the hosts' doors as well (//wasm:boundary,
     *  //wasm:tab, //native:entry). */
    @Test
    void theHostsDoorsReachThePlannersByTheirListedEntriesAlone() {
        SYSTEM_PLANNER_ENTRIES_ONLY.check(coreAndTheHostsDoors());
    }

    /** {@link #PLANNER_ENTRIES} is what core's classes and the hosts' doors reach, exactly: no entry unlisted (as
     *  {@link #thePlannersAreReachedByTheirListedEntriesAlone} holds) and none listed that no class reaches (the C4
     *  final fix round's T3, 2026-11-14), so the list shrinks as the entries go. */
    @Test
    void thePlannerEntriesAreTheMeasuredOnesExactly() {
        org.junit.jupiter.api.Assertions.assertEquals(ALL_PLANNER_ENTRIES, reachedEntries(coreAndTheHostsDoors()));
    }

    /** The classes named {@code names}, and the classes nested in one, by name: what {@code belongToAnyOf} matches,
     *  for a class a core guard names without compiling against it (step 9's S6, count 8, 2026-11-30: the test
     *  runner's and compatibility's classes, judged in the jars a rule imports, never on the core tests' classpath). */
    static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaClass> namedAnyOf(
            String... names) {
        java.util.List<String> all = java.util.List.of(names);
        return com.tngtech.archunit.base.DescribedPredicate.describe("belong to any of " + all,
                c -> all.stream().anyMatch(n -> c.getName().equals(n) || c.getName().startsWith(n + "$")));
    }

    /**
     * NO RESULT WRITER OR PRINTER, AND NOTHING OF THE RESULT LIBRARY OR OF EXEC, DEPENDS ON A PRINT'S TAIL (the edition
     * program's step 8, 2026-11-26; the independent audit of its slice 2, S3, the audit's re-check, R3, and its
     * review). The calls a program makes over a printed text -- a replace, a length, an index, a true or false -- are
     * computed by ONE class, {@code edge.PrintTail} (its closed set pinned by {@code PrintTailTest}; the edge's one
     * registered class that computes a value, {@code JavaEvalLedgerTest}), and applied by the DOOR that lifted the
     * print ({@code edge.PrintedRelations}: {@code Lifted.answer}, {@code Side.answer}) from the text a writer handed
     * it. A writer that reached either class would be computing an answer the plan never typed: so no class that
     * implements the result sink, in any package, none of the edge's writers and printers by name (the files the
     * source scan this replaces read: {@code WriterCarriageGuardTest}, 2026-11-26, one day), and no class of the
     * result library or of exec, depends on the tail's class, on a member of it, or on the door that applies it.
     *
     * <p>What it holds and what it does not: a DIRECT dependency of the compiled class, however the call is spelled
     * and for every sink there is or will be. It does not see a writer that reaches the tail through a helper class
     * of its own, nor one that writes a text's length or a replace itself: the first is the reviewer's to see (the
     * helper would be a new class of the edge), the second is the carriage guard's vocabulary.
     */
    @Test
    void noWriterDependsOnAPrintsTail() {
        noClasses()
            .that().implement(com.legend.result.ResultSink.class)
            .or().resideInAnyPackage("com.legend.result..", "com.legend.exec..")
            .or().haveNameMatching("com\\.legend\\.edge\\.(PureV1Writer|EngineAnswers|Presenter|PureRelationText"
                    + "|PureRelationTextWriter|PureValueText)(\\$.*)?")
            .should().dependOnClassesThat()
            .haveNameMatching("com\\.legend\\.edge\\.(PrintTail|PrintedRelations)(\\$.*)?")
            .as("a print's tail (edge.PrintTail) is applied by the door that lifted the print (edge.PrintedRelations),"
                    + " never by a result writer or printer, the result library or exec: a writer writes")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * THE EDGE'S SQL, EVERY WRITER NAMED (the edition program's step 8, part A, 2026-11-30; the user: "Is there some
     * helpful/useful guard we can have after A to prove no presentation sql?"). The print rule puts every presentation
     * of upstream's text in Java at the edge, on the typed rows the platform's own plan returns; the database computes
     * values and never writes upstream's spelling of one. Since part A the edge has no way to rewrite the product's SQL
     * after it is lowered (the spelling hook, {@code AnsiSqlRenderer.spellingPasses}, went with its last pass,
     * {@code edge.PurePrintForms}: B4). What the edge still writes as SQL is one of the kinds below, each class named
     * with its kind: exact both ways, so a new class of the edge that builds SQL fails here until it is named with a
     * reason, and one that stops is taken off. The kinds:
     * <ul>
     *   <li>PLAN TEXT: legend-engine's plan printed as text, never run;</li>
     *   <li>MEANING: what legend-engine itself sends to the database, a row or a form of the door's (print-rule item 6);</li>
     *   <li>FORMAT THE FUNCTION DEFINES: the text rule of 2026-11-29 (a width, quotes, brackets, a separator: cheap SQL
     *       on every door);</li>
     *   <li>CONSTANT: a text the compiler folds from what is written, no SQL computes it;</li>
     *   <li>DIALECT, SETTINGS, TEST DATA, ROUTE: the edge's own statements, which carry no value's text;</li>
     *   <li>(ORDER, legend-engine's H2 scan order on the corpus lanes, StableScanOrder: none since 2026-11-30,
     *       part B's B9 (the user: "okay lets fail that test - seems like a bad test to depend on without
     *       ordering"): the scan-order imitation deleted; the corpus lanes compare the database's own order);</li>
     *   <li>OPEN: presentation still composed in SQL, each named with what moves it to Java. No class of the register is
     *       OPEN since part B's B8a (2026-11-30, when legend-engine's result JSON moved to the edge's Java), but three
     *       presentations in SQL are open inside classes named with another kind, found by A10's door-versus-product
     *       comparison (BURNDOWN's A10, findings 2, 5 and 8), each moved by round 2's R1: a graph fetch's one root
     *       written as a JSON object (legend-engine's serializer's layout; {@code EdgeLoweringForms}, MEANING, until
     *       2026-12-03: census C12c, printed by legend-engine's door in Java since), a
     *       graph fetch key's date-time in legend-engine's spelling (the style's graph keys), and legend-pure's
     *       date-time text folded into a SQL literal ({@code EdgeDateTimeTexts}, CONSTANT, until 2026-12-03: census
     *       C11, a constant of the function legend-pure's and legend-engine's editions write since,
     *       {@code dateTimeTextAsPure}).</li>
     * </ul>
     * What it holds: a direct dependency of the compiled class on the SQL tree or a dialect. What it does not: that a
     * named class writes only what its kind allows -- that is the reviewer's, and the drift alarm is the register.
     */
    static final java.util.Map<String, String> EDGE_SQL = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.edge.EnginePlans", "PLAN TEXT"),
            // (com.legend.edge.PlanText, PlanEnvelope, PlanVariables, PlanEnumForm, EngineParams, EngineAllocations,
            // InProtocol and TestDataPlanText, PLAN TEXT, and TestDataFetches, TEST DATA: deleted 2026-12-04, the
            // one-edition program's build 3, the user's "Okay we can delete the second PlanGen": legend-engine's plan
            // and SQL texts are no longer written for tests, every door refuses them by name (S427); EnginePlans keeps
            // the DDL step, its DDL text and the seed SQL; a down move)
            // (com.legend.edge.EngineWhereZones: deleted 2026-12-02, the one-edition program's L2, census C12e/C12f: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended by the user's word); a down move)
            java.util.Map.entry("com.legend.edge.EngineSeedText", "PLAN TEXT"),
            // (com.legend.edge.EdgeLoweringForms: deleted 2026-12-03, the one-edition program's L7, census C12c and C12d (the
            // user's "One object - okay", "Connection - okay"): one object is printed bare by legend-engine's door in Java,
            // and an object reference's connection is the door's connection data, PlanStyle#objectReferenceConnection; a
            // down move)
            // (com.legend.edge.EdgePureOnlyTexts: deleted 2026-12-02, the one-edition program's L4, census C08 --
            // legend-pure's texts a function defines are the core's lowering.PureTexts, reached in legend-pure's and
            // legend-engine's editions, refused by name in lite's at the type-checker; a down move)
            // (com.legend.edge.PureListTexts, FORMAT THE FUNCTION DEFINES, and com.legend.edge.EdgeDateTimeTexts,
            // CONSTANT: deleted 2026-12-03, the one-edition program's L7, census C10 and C11 (the user's "Okay let's do
            // it"): a list's text is Pure's [a, b] in every edition, the lowering's own, and a written DateTime's
            // legend-pure's text a function its edition and legend-engine's write, dateTimeTextAsPure; a down move)
            java.util.Map.entry("com.legend.edge.PureText", "DIALECT"),
            // the tests' render target, the edge's dialects with the corpus's two hooks (the edition program's step 9,
            // slice 2, 2026-11-26; named here when slice 2 was re-based onto this rule, step 9 of 2026-11-30)
            java.util.Map.entry("com.legend.compat.HarnessText", "DIALECT"),
            // (com.legend.edge.PlanStyleFacets, the closed list of what a style answers: it named a dialect's settings
            // form among the kinds; it names none since the one-edition proof's P8, 2026-12-02 -- the settings are the
            // door's connection data -- and no longer reaches the SQL layer; a shrink)
            // (com.legend.edge.EngineDatabaseSettings, SETTINGS: deleted 2026-12-03, the one-edition program's L6, census
            // C03 -- legend-engine's H2 settings are a list in PureText, its DIALECT, the data its door's H2 is made with;
            // a down move)
            java.util.Map.entry("com.legend.edge.TestDataRoutes", "TEST DATA"),
            java.util.Map.entry("com.legend.edge.PureV1Routes", "ROUTE"));
            // (com.legend.compat.StableScanOrder, "ORDER": 2026-11-30, step 8's part B's B9, carried by step 9, the scan-order imitation deleted)
            // (com.legend.edge.EngineResultEnvelopes, the one OPEN entry -- legend-engine's result serializer composed by
            // the database and read back through parseJSON: deleted 2026-11-30, part B's B8a, the user's "put JSON and
            // helper reach first in B": the JSON is printed in Java at the edge from the query's typed rows and walked
            // there by a closed list of steps, edge.JsonWalk; a shrink; carried here by the merge of step 9 into part B,
            // 2026-12-01)

    /** A DOOR'S PARTS IN A RUN'S OPTIONS ARE INSTALLED BY THE DOORS ALONE (the one-edition program's L8, 2026-12-02; the
     *  independent audit's findings 1 and 2): the judges a door allows (C26: rule 4, the host judge
     *  compatibility's only judge), and the harness's plan texts (census C07a and C07b, 2026-12-03: where they are
     *  installed, legend-engine's plan-text functions are answered, after inlining). (The SQL-text arm, census C09, a
     *  third until the one-seam program's build 1, 2026-12-04: gone with the arm.) In main code each is set by the
     *  doors' one definition (compat.HarnessDoor) and, for the judges and the plan texts, by a legend-engine project's
     *  own tests' door (compat.EngineProjectAudience); test code that plans a
     *  harness's bodies with options of its own takes them from the door (HarnessDoor.dressed). */
    @Test
    void aDoorsPartsAreInstalledByTheDoorsAlone() {
        java.util.Map<String, java.util.Set<String>> callers = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            for (com.tngtech.archunit.core.domain.JavaMethodCall call : c.getMethodCallsFromSelf()) {
                if (call.getTargetOwner().getName().equals("com.legend.testdoor.ExecuteOptions")
                        && (call.getName().equals("withJudges") || call.getName().equals("withUpstreamPlans"))) {
                    callers.computeIfAbsent(call.getName(), k -> new java.util.TreeSet<>()).add(topLevel(c));
                }
            }
        }
        // (withSqlTextArm from HarnessDoor: deleted with the SQL-text arm, the one-seam program's build 1, 2026-12-04; a
        // shrink)
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of(
                "withJudges", java.util.Set.of("com.legend.compat.EngineProjectAudience", "com.legend.compat.HarnessDoor"),
                // the harness's plan texts (census C07a and C07b, 2026-12-03): admitted where a harness's door installs them
                "withUpstreamPlans", java.util.Set.of("com.legend.compat.EngineProjectAudience",
                        "com.legend.compat.HarnessDoor")),
                callers, "a door's parts in a run's options set outside the doors");
    }

    @Test
    void theEdgesSqlWritersAreEachNamedWithTheirKind() {
        java.util.Set<String> writers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            if (!(c.getPackageName().equals("com.legend.edge") || c.getPackageName().equals("com.legend.compat"))) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass t = d.getTargetClass().getBaseComponentType();
                String top = t.getName().split("\\$")[0];
                if (t.getPackageName().equals("com.legend.sql") && top.substring(top.lastIndexOf('.') + 1).startsWith("Sql")
                        || t.getPackageName().equals("com.legend.sql.dialect")) {
                    writers.add(topLevel(c));
                    break;
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(EDGE_SQL.keySet()), writers,
                "the edge's classes that build SQL, each named with its kind (ArchitectureTest.EDGE_SQL): a new one is"
                        + " named with a reason, one that stops is taken off");
    }

    /** A DOOR'S PRINT RECORD IS A TEST PLAN EXTENSION (the edition program's step 8, part A, 2026-11-30; the user's
     *  question that day: "What does 'can't make perfectly pure' mean concretely?"). The door's typed record of a print
     *  crosses THE WALL: the typed tree carries it as the compiler's {@code TypedPrinted.Print}, the test plan holds it
     *  as its {@code Extension}, and neither layer may see the other's type. The test planner, the one layer that sees
     *  both, hands it from one to the other ({@code testplan.JudgePlans.plannedSide}) and refuses one that is not both;
     *  this rule makes that refusal unreachable: every class the compiler's interface is implemented by is a plan
     *  extension too. */
    @Test
    void aDoorsPrintIsAPlanExtension() {
        classes()
            .that().implement(com.legend.compiler.spec.typed.TypedPrinted.Print.class)
            .should().implement("com.legend.testexecutionplan.Extension")
            .as("a door's print record is the test plan's extension too (the one seam between the typed tree and the"
                    + " plan, step 8 part A)")
            .allowEmptyShould(false)
            .check(CORE_AND_EDGE_CLASSES);
    }

    /** No class of the edge rewrites the product's SQL after it is lowered (part A of step 8, 2026-11-30: the spelling
     *  hook and its last pass are deleted), but for two rewrites of legend-engine's printed plan, which is never run
     *  (PLAN TEXT: the IN protocol's temporary table, a plan variable's placeholder). (Legend-engine's H2 scan order on
     *  the corpus lanes, StableScanOrder, the third: 2026-11-30, part B's B9 (the user: "okay lets fail that test -
     *  seems like a bad test to depend on without ordering"): the scan-order imitation deleted.) */
    /** THE EDGE'S DIALECTS OVERRIDE ONLY WHAT IS NAMED HERE, both ways (the top-down audit of step 8's part A,
     *  2026-11-30, finding 3: {@link #noEdgeClassRewritesTheProductsSql} forbids a rewrite pass, but an edge dialect
     *  overriding a render arm -- a Float's text, a cast -- would write presentation SQL with nothing red). Each of
     *  PureText's dialects subclasses the product's dialect for its database (none is left since the one-edition
     *  program's L4, 2026-12-02: SQLite's, which declared its Decimal arithmetic as REAL, the last); what one declares
     *  is the tests' harness's (HarnessText's: the edition program's step 9, slice 2, 2026-11-26,
     *  moved them from PureText's; re-pointed here when slice 2 was re-based onto this rule, 2026-11-30) the raw
     *  statement's spelling (DuckDB, Postgres), and nothing else (DuckDB's {@code scanOrderPasses}, legend-engine's
     *  H2 scan order on the corpus lanes: 2026-11-30, part B's B9 (the user: "okay lets fail that test - seems like a
     *  bad test to depend on without ordering"): the scan-order imitation deleted). A new override is named here with
     *  its reason, or it is the product's. */
    static final java.util.Map<String, java.util.Set<String>> EDGE_DIALECT_OVERRIDES = java.util.Map.of(
            // the tests' harness's own subclasses of the product's DuckDB and Postgres, in compatibility's package since
            // step 9's S11, 2026-11-30 (the edge's package until then; a rename of the two rows)
            // (scanOrderPasses: 2026-11-30, step 8's part B's B9, carried by step 9, the scan-order imitation deleted, the hook with it)
            "com.legend.compat.HarnessText$DuckDb", java.util.Set.of("raw"),
            "com.legend.compat.HarnessText$Postgres", java.util.Set.of("raw"));
    // (com.legend.edge.PureText$SQLite's refusesDecimalArithmetic, the edge's Decimal arithmetic as REAL on SQLite:
    // deleted 2026-12-02, the one-edition program's L4, census C02, defect F05; a shrink)

    @Test
    void theEdgesDialectsOverrideOnlyTheirNamedMethods() {
        java.util.Map<String, java.util.Set<String>> declared = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            // the edge's package and compatibility's (step 9's S11, 2026-11-30: the tests' harness's package until then)
            if (!(c.getPackageName().equals("com.legend.edge") || c.getPackageName().equals("com.legend.compat"))
                    || !c.isAssignableTo(com.legend.sql.dialect.AnsiSqlRenderer.class)) {
                continue;
            }
            java.util.Set<String> methods = new java.util.TreeSet<>();
            for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                if (!m.getName().startsWith("lambda$")
                        && !m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.SYNTHETIC)) {
                    methods.add(m.getName());
                }
            }
            if (!methods.isEmpty()) {
                declared.put(c.getFullName(), methods);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeMap<>(EDGE_DIALECT_OVERRIDES), declared,
                "the methods the edge's dialects declare (ArchitectureTest.EDGE_DIALECT_OVERRIDES): a render arm the"
                        + " edge overrides would write presentation SQL; a new one is named with its reason, one that"
                        + " goes is taken off");
    }

    /**
     * ONE PRINTER PER FORMAT (A10 (b) of step 8, part B, round 1, 2026-11-30; AGENTS.md, the print rule: "Java at the
     * edge prints upstream's text from the typed rows with the edge's one printer per format"). A value's own spelling
     * is upstream's Java runtime's (the text rule, item 2): a Float's digits, a Decimal's scale, a date-time's
     * precision. At the edge exactly the classes named here spell a value with the JDK's own spellers -- a double's or
     * a float's text, a BigDecimal's, a java.time value's or a formatter's, a StringBuilder's append of a double -- each
     * named with the format it is the printer of: exact both ways, so a second printer of a format (a class that spells
     * a Float its own way beside {@code PureValueText}) fails here until it is named with a reason, and one that stops
     * is taken off. Beside it, {@link #legendEnginesResultJsonHasOneCellWriter}.
     *
     * <p>What it holds: a direct, statically typed call of a JDK speller from the compiled class. Its blind spots (the
     * audit of 2026-12-01, S9), each the reviewer's: a string concatenation of a number ({@code "x" + aDouble}, which
     * javac compiles to an invokedynamic of StringConcatFactory), {@code String.valueOf(Object)}, a {@code toString()}
     * called on a {@code Number} or an {@code Object} (as {@code EqualToJson.decimal}'s {@code n.toString()}),
     * {@code String.format}, {@code Formatter} and {@code DecimalFormat}, {@code Year} and {@code YearMonth}, and a
     * printer that spells a value by hand (digit by digit); and the product's own spellings, which are the database's
     * or the result writers' (the text rule, item 2), outside the edge. One named entry is no format's printer:
     * {@code UpstreamTestBodies} re-spells a WRITTEN literal (the plan's allocation writer, the other until
     * 2026-12-04, was deleted by the one-edition program's build 3).
     */
    private static final java.util.Map<String, String> EDGE_VALUE_SPELLERS = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.edge.PureValueText",
                    "legend-pure's text of a value: a Float's digits, a Decimal's, a date-time's (the print rule)"),
            java.util.Map.entry("com.legend.edge.Presenter",
                    "legend-engine's JSON of a cell: pure/v1's answer and the walk's one cell writer"),
            // a class that spells a WRITTEN literal, never a value the database computed (measured 2026-11-30;
            // com.legend.edge.EngineAllocations, "PLAN TEXT: a let's written literal as legend-engine's printed plan
            // allocates it", the second until 2026-12-04: deleted by the one-edition program's build 3, the user's
            // "Okay we can delete the second PlanGen"; a down move). (com.legend.compat since step 9's S5,
            // 2026-11-30: the test harness's)
            java.util.Map.entry("com.legend.compat.UpstreamTestBodies",
                    "a golden's written cells re-spelled as written into a table literal (asRows, register S131)"));

    /** The JDK's spellers of a value: a call of one writes the value's text. */
    private static boolean spellsAValue(com.tngtech.archunit.core.domain.JavaCall<?> call) {
        String owner = call.getTargetOwner().getFullName();
        String name = call.getTarget().getName();
        java.util.List<String> params = call.getTarget().getRawParameterTypes().stream()
                .map(com.tngtech.archunit.core.domain.JavaClass::getName).toList();
        boolean aDouble = params.equals(java.util.List.of("double")) || params.equals(java.util.List.of("float"));
        return switch (owner) {
            case "java.lang.Double", "java.lang.Float" -> name.equals("toString");
            case "java.lang.String" -> name.equals("valueOf") && aDouble;
            case "java.lang.StringBuilder" -> (name.equals("append") || name.equals("insert"))
                    && (params.contains("double") || params.contains("float"));
            case "java.math.BigDecimal" -> name.equals("toPlainString") || name.equals("toString")
                    || name.equals("toEngineeringString");
            case "java.time.format.DateTimeFormatter" -> name.equals("format");
            case "java.time.Instant", "java.time.LocalDate", "java.time.LocalDateTime", "java.time.LocalTime",
                 "java.time.OffsetDateTime", "java.time.ZonedDateTime", "java.time.OffsetTime" ->
                    name.equals("toString") || name.equals("format");
            default -> false;
        };
    }

    @Test
    void theEdgesValueSpellersAreItsNamedPrinters() {
        java.util.Map<String, java.util.Set<String>> spellers = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            // the edge and its test harness (com.legend.compat, step 9's S5, 2026-11-30)
            if (!c.getPackageName().equals("com.legend.edge") && !c.getPackageName().equals("com.legend.compat")) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaMethodCall call : c.getMethodCallsFromSelf()) {
                if (spellsAValue(call)) {
                    spellers.computeIfAbsent(topLevel(c), k -> new java.util.TreeSet<>())
                            .add(call.getTargetOwner().getSimpleName() + "." + call.getTarget().getName());
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(EDGE_VALUE_SPELLERS.keySet()),
                spellers.keySet(), "the edge's classes that spell a value with the JDK's spellers, each the one printer"
                        + " of its format (SystemArchitectureTest.EDGE_VALUE_SPELLERS; A10 (b)): a new one is a second printer,"
                        + " named with a reason or folded into its format's printer; one that stops is taken off."
                        + " Measured: " + spellers);
    }

    /** LEGEND-ENGINE'S RESULT JSON'S CELL WRITER HAS NAMED CALLERS (A10 (b), 2026-11-30): {@code Presenter.engine} and
     *  {@code writeEngine} are called by exactly the classes named here, each with what it writes (exact both ways).
     *  What it does not hold: that no other class writes a cell of that JSON without calling them -- the speller rule
     *  above sees a class that spells a value with the JDK, not one that copies a cell's text; and the result's FRAME
     *  ({@code {"result": {"columns", "rows"}}}) is written twice, streamed by PureV1Writer and built as a tree by
     *  PrintedSides for the walk (an open follow-up, BURNDOWN's A10). */
    private static final java.util.Map<String, String> ENGINE_CELL_WRITER_CALLERS = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.edge.PureV1Writer",
                    "pure/v1's answer, streamed as legend-engine's server writes it"),
            // (PrintedSides and TdsObjectsWriter in com.legend.compat since step 9's S5, 2026-11-30: the test harness's)
            java.util.Map.entry("com.legend.compat.PrintedSides",
                    "the result JSON a test's walk reads (B8a): the frame written as a tree, its cells by the one writer"),
            // the edge harness's (core/src/edge_harness): a service test's TDS objects, legend-engine's
            java.util.Map.entry("com.legend.compat.TdsObjectsWriter",
                    "a service test's TDS objects, as legend-engine's service test runner writes them (the harness)"));

    @Test
    void legendEnginesResultJsonHasOneCellWriter() {
        java.util.Set<String> callers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            for (com.tngtech.archunit.core.domain.JavaMethodCall call : c.getMethodCallsFromSelf()) {
                if (call.getTargetOwner().getFullName().equals("com.legend.edge.Presenter")
                        && (call.getTarget().getName().equals("engine")
                                || call.getTarget().getName().equals("writeEngine"))
                        && !topLevel(c).equals("com.legend.edge.Presenter")) {
                    callers.add(topLevel(c));
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(ENGINE_CELL_WRITER_CALLERS.keySet()),
                callers, "the callers of legend-engine's one JSON cell writer, Presenter.engine (A10 (b)): a new one"
                        + " is named with what it writes; one that stops is taken off");
    }

    @Test
    void noEdgeClassRewritesTheProductsSql() {
        noClasses()
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            .that().resideInAnyPackage("com.legend.edge", "com.legend.compat")
            // (no class exempt: compat.StableScanOrder deleted 2026-11-30, step 8's part B's B9, carried by step 9;
            // edge.InProtocol and edge.PlanVariables, the plan text's in-list and variable rewriters, deleted
            // 2026-12-04, the one-edition program's build 3, "Okay we can delete the second PlanGen"; the rule tightens)
            .should().beAssignableTo(com.legend.sql.SqlRewriter.class)
            .as("no class of the edge rewrites the product's SQL after it is lowered (part A of step 8, 2026-11-30)")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * NOTHING IS RUN IN ORDER TO PRINT (AGENTS.md, "the print rule": "Never: run anything in order to print (a
     * pre-read, a query of its own)"; the edition program's step 8, its guard A10 (a), 2026-11-29). Until 2026-11-28
     * the test-body door READ each printed side before the body -- a second program planned and run on the body's own
     * session -- and pasted the text back; it needed a guard for every way that second reading could differ from the
     * body's own, and ran each printed table twice. The door now only rewrites a typed body ({@code edge
     * .UpstreamPrints}), the record it leaves is data ({@code compat.PrintedSides.Print}), and the printers write text from
     * typed rows they are handed ({@code edge.PureRelationText}, {@code PureValueText}, the tail {@code PrintTail}).
     * So none of those classes may depend on anything that plans, lowers, runs or opens a session, nor on a door of
     * the product; and of {@code com.legend.TypedQuery}, which also plans, the door calls only the four methods that
     * read and rebuild a body (the fourth, the model it was typed against, since C15, 2026-12-03).
     *
     * <p>What it holds: a direct dependency of the compiled classes. A helper class of the edge that planned for
     * them would be a new class, the reviewer's to see; that a marked body sends no more statements than the body as
     * written is measured where it runs ({@code edge.UpstreamPrintsTest.aMarkedBodySendsNoMoreStatements}).
     */
    @Test
    void thePrintDoorPlansAndRunsNothing() {
        // + context (2026-12-03, census C15 of the one-edition program): the model the body was typed against, read
        // where a routed query is printed (which set of an aggregation-aware mapping is its main one) -- a read
        java.util.Set<String> reads = java.util.Set.of("body", "specs", "withBody", "context");
        noClasses()
            // UpstreamPrints and PrintedSides in compatibility's package (step 9's S11, 2026-11-30; a rename)
            .that().haveNameMatching("com\\.legend\\.(edge|compat)\\.(UpstreamPrints|PrintedSides|PrintTail|PureRelationText"
                    // PrintedRelations, the reader the door delegates to (the audit of 2026-11-30, finding 6)
                    + "|PureValueText|PrintedRelations)(\\$.*)?")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.exec..", "com.legend.planner..",
                    "com.legend.testplan..", "com.legend.testexec..", "com.legend.lowering..", "com.legend.resolver..",
                    // the test body's door since step 9's S11 (the final audit of step 9, 2026-12-01, M2: the name
                    // below read the root package, where TestExecution and ExecuteOptions no longer stand)
                    "com.legend.testdoor..",
                    "java.sql..")
            .orShould().dependOnClassesThat()
            // the planner's doors too (the same finding): Compiler and HeldModels plan
            .haveNameMatching("com\\.legend\\.(Execution|Compiler|HeldModels)(\\$.*)?")
            .orShould().callMethodWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a method of com.legend.TypedQuery other than body, specs and withBody",
                    call -> call.getTargetOwner().getFullName().equals("com.legend.TypedQuery")
                            && !reads.contains(call.getTarget().getName())))
            .as("the door that takes a print off a test body's side, its record and its printers plan nothing and run"
                    + " nothing (AGENTS.md, the print rule): the side's own statement fetches the rows they print")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>The writers are carriage only (2026-10-28, docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md R3; the start
     * page's S1.4 item 3, approved by the user 2026-10-28).</strong> A writer spells the typed value it was handed, by
     * the plan's column facts alone, so swapping one writer for another changes no value: the result package (the
     * batch, the batcher, the collector, the row decode, the cell texts, the three writers, a host's rows) reads the
     * plan's columns ({@code executionplan}), the typed carriers ({@code values}), JSON and the base, and no other
     * layer -- never the compiler, the lowering, the SQL tree or a dialect, the runner or a session ({@code exec}),
     * the resolver, the plan side's setup or the legacy plan, the server. True when written (its Bazel target's deps
     * say the same); the rule keeps it true. What a writer may DO with a value is the source scan's
     * ({@code WriterCarriageGuardTest}).
     */
    @Test
    void writersAreCarriageOnly() {
        noClasses()
            .that().resideInAPackage("com.legend.result..")
            .should().dependOnClassesThat(com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage(
                    "com.legend..")
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.resideInAnyPackage("com.legend.result..", "com.legend.executionplan..",
                                    "com.legend.values..", "com.legend.json..", "com.legend.base..",
                                    "com.legend.error..",
                                    // the Arrow IPC framer (track A, 2026-10-29): bytes in a layout, no value decided
                                    "com.legend.arrowipc.."))))
            .as("the writers are carriage only (R3): com.legend.result reads the plan's column facts and the typed"
                    + " batch -- executionplan, values, json, base, error, the Arrow framer -- and no compiler,"
                    + " lowering, sql, exec, resolver, setup, plan or server class")
            .check(CORE_PROD_CLASSES);
        // the edge's writers are carriage too (the P2 checkpoint audit's S4, 2026-11-16): legend-engine's tokens and
        // envelope over the same typed batch, reading what com.legend.result's writers read, and each other
        noClasses()
            // TdsObjectsWriter in compatibility's package (step 9's S11, 2026-11-30; a rename)
            .that().haveNameMatching("com\\.legend\\.(edge|compat)\\.(PureV1Writer|TdsObjectsWriter|Presenter)(\\$.*)?")
            .should().dependOnClassesThat(com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage(
                    "com.legend..")
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.resideInAnyPackage("com.legend.result..", "com.legend.executionplan..",
                                    "com.legend.values..", "com.legend.json..", "com.legend.base..",
                                    "com.legend.error..", "com.legend.arrowipc..")))
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(namedAnyOf("com.legend.edge.PureV1Writer",
                            "com.legend.compat.TdsObjectsWriter", "com.legend.edge.Presenter"))))
            .as("the edge's writers are carriage only (R3, S4): the plan's column facts and the typed batch, no planning"
                    + " or server class")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>THE WALL: the runtime reaches no planning library (D72, 2026-10-30, the seam-and-wall program's B2;
     * a shrink-only ratchet from 2026-10-09, docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §8, until its map emptied).</strong>
     * {@code exec} is a plan and a session to typed rows: every type and spelling fact it reads is the plan's
     * ({@code executionplan}), every driver fact its connector's. No class of it depends on the compiler, the
     * resolver, lowering, a dialect, the plan side's setup or database facts, the platform, the parser or the
     * normalizer; the build says the same (`//core:exec`'s deps, pinned by tools/deps/core-layers.txt), this rule
     * says it at the class level, where a reach through a type name the build would not list still shows.
     */
    /**
     * EXEC'S PLUG-INS ARE EXEC'S OWN (the deep audit, 2026-11-05): {@code ServiceLoader} joins a provider at run time with
     * no build dependency, so a provider outside {@code com.legend.exec} would reach past {@link #execReachesNoPlanning}
     * unseen. Every provider the classpath registers for an exec plug-in interface (a database's connector, its driver's
     * cells, its bulk load) is a class of {@code com.legend.exec}, and the rule above therefore covers it.
     */
    /** The test plan's extension codecs are the edge's (the plan-as-data design's step 8a, 2.7; the slice 2 audit,
     *  2026-11-08): a provider of {@code ExtensionCodec} outside {@code com.legend.edge} would put another library's
     *  records in the test plan. */
    @Test
    void extensionCodecsAreTheEdges() throws Exception {
        java.util.List<String> outside = new java.util.ArrayList<>();
        int providers = 0;
        java.util.Enumeration<java.net.URL> files = ArchitectureTest.class.getClassLoader()
                .getResources("META-INF/services/com.legend.testexecutionplan.ExtensionCodec");
        while (files.hasMoreElements()) {
            java.net.URL file = files.nextElement();
            try (var in = file.openStream()) {
                for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                    String provider = line.replaceAll("#.*", "").trim();
                    if (provider.isEmpty()) {
                        continue;
                    }
                    providers++;
                    // the edge's package or compatibility's (step 9's S11, 2026-11-30: the codec's provider moved there)
                    String home = provider.startsWith("com.legend.edge.") ? "com.legend.edge."
                            : provider.startsWith("com.legend.compat.") ? "com.legend.compat." : null;
                    if (home == null || provider.substring(home.length()).contains(".")) {
                        outside.add(provider + " (" + file + ")");
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(providers > 0, "no extension codec on the classpath to check");
        org.junit.jupiter.api.Assertions.assertTrue(outside.isEmpty(),
                "an extension codec outside com.legend.edge (the test plan's extensions are the edge's): " + outside);
    }

    /** R2 (slice 5, 2026-11-09): planning -- the test's planner, the product's planner, the generator's planning, the
     *  compiler, the middle end -- reaches no runtime class and not the door. */
    @Test
    void planningReachesNoRun() {
        noClasses()
            .that().resideInAnyPackage("com.legend.testplan..", "com.legend.planner..", "com.legend.testdatagen..",
                    "com.legend.compiler..", "com.legend.lowering..", "com.legend.resolver..")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.exec..", "com.legend.testexec..")
            .orShould().dependOnClassesThat(namedAnyOf("com.legend.Execution", "com.legend.testdoor.TestExecution",
                    "com.legend.testdoor.ExecuteOptions"))
            .as("R2, slice 5: planning reaches no runtime class and not the door")
            .check(CORE_PROD_CLASSES);
    }

    /** The running libraries (R4): the runtime and the test's run. */
    static final java.util.List<String> RUNNING_PACKAGES = java.util.List.of("com.legend.exec",
            "com.legend.testexec");

    /** The root's plan-side doors, planning's public entries. */
    static final java.util.Set<String> PLAN_SIDE_DOORS = java.util.Set.of("com.legend.Compiler",
            "com.legend.TypedQuery", "com.legend.HeldModels");

    /** The two doors (the user's word of 2026-11-09, "split the door"): the product's and the test body's. */
    static final java.util.Set<String> DOORS = java.util.Set.of("com.legend.Execution",
            "com.legend.testdoor.TestExecution");

    /** What a caller above the doors may name of planning (R4): its entries -- the plan-side doors -- and the types
     *  they hand out (the compiled model, a program's facts) and take (the test planner's options). */
    static final java.util.Set<String> PLANNING_API = java.util.Set.of("com.legend.Compiler",
            "com.legend.TypedQuery", "com.legend.HeldModels", "com.legend.compiler.element.ModelContext",
            "com.legend.compiler.element.PureModelContext", "com.legend.testplan.ProgramFacts",
            "com.legend.testplan.PlanningOptions", "com.legend.platform.Feature",
            // lite's own planning options beside the engine's flags (PlanOption: the tests' deterministic as-of), a
            // planning input as Feature is (the timeseries branch's, S156; added at main's merge (#92), 2026-11-09)
            "com.legend.platform.PlanOption");

    /** Planning's INPUT a caller builds and hands the compiler (R4): the parsed program, Pure's protocol values (a test
     *  runner composes a test body's call; the full audit's widening of R4 to every planning library, 2026-11-09). */
    static final String PLANNING_INPUT_PACKAGE = "com.legend.protocol.";

    /** What a caller above the doors may name of running (R4): a session and where one comes from (the resource the
     *  caller owns and hands a door), and the types a door's run takes from it (the referee; the answer's output is the
     *  result library's, a record type: 2026-11-09). */
    static final java.util.Set<String> RUN_API = java.util.Set.of("com.legend.exec.Sessions",
            // the run hook in the referee's slot (census C2, 2026-11-17: the referee's slot retyped, the orchestrator's P2)
            "com.legend.exec.SessionSource", "com.legend.testexec.EdgeRun", "com.legend.testexec.NoEdgeRun");

    /**
     * WHAT A RUN TAKES FROM ITS CALLER IS DATA (2026-11-09, the user's question "why do we have any callbacks, esp
     * dangerous ones that can break our tenet?"): every parameter of a run's entry ({@link #RUN_ENTRY_CLASSES}: the
     * product's run and the test's, which every door's run half calls) and every record component inside one, is a
     * value (a record, an enum, a final
     * class, a collection of them) or a SEALED interface whose variants exec interprets (where the run's sessions come
     * from, where its answer goes), or one of the named receivers and resources ({@link #CALLER_INTERFACES}): an
     * output-only receiver of the answer or the verdicts, the edge's referee, the host's connection. No function type
     * crosses: until this day the run called a caller's factory with the plan, and a caller's function to choose each
     * statement's session -- the caller's code deciding inside the run. (Planning's inputs are not a run's: the test
     * door's planning options carry a resource resolver, a function the planner calls for a CSV load's path -- D3,
     * which the user moved into the data-in-the-plan design session, 2026-11-09.)
     */
    @Test
    void aRunTakesDataSealedSourcesAndNamedReceiversAlone() {
        java.util.Set<String> violations = new java.util.TreeSet<>();
        for (Class<?> entry : RUN_ENTRY_CLASSES) {
            for (java.lang.reflect.Method m : entry.getDeclaredMethods()) {
                if (!java.lang.reflect.Modifier.isPublic(m.getModifiers()) || m.isSynthetic()) {
                    continue;
                }
                for (java.lang.reflect.Type t : m.getGenericParameterTypes()) {
                    takesData(t, entry.getSimpleName() + "#" + m.getName(), new java.util.HashSet<>(), violations);
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(violations.isEmpty(),
                "a run takes code from its caller (make it data: a record, or a sealed set exec interprets):\n  "
                        + String.join("\n  ", violations));
    }

    /** The classes whose public methods are a run's entries: the product's run and the test's (each door's run call is
     *  one of them: {@code theDoorsOnlyCompose}). */
    static final java.util.List<Class<?>> RUN_ENTRY_CLASSES = java.util.List.of(
            com.legend.exec.ProductRun.class, com.legend.testexec.TestRunner.class);

    /** The open types a run may take, each named for what it is: receivers that decide nothing the run does (the
     *  answer's rows, the verdicts: {@code theListenerIsOutputOnly}; the stream an answer is written to), the edge's
     *  extension point, referee and data marker (the compatibility mode's, G5: every {@code Extension} is a record,
     *  {@code PlanTypesAreDataTest}), the host's connection (a resource, as a data source is), and a session, which exec
     *  alone makes ({@code onlyTheSeamMakesSessions}). */
    static final java.util.Set<Class<?>> CALLER_INTERFACES = java.util.Set.of(
            com.legend.result.ResultSink.class, com.legend.testexecutionplan.AssertListener.class,
            java.io.Writer.class, java.io.OutputStream.class,
            // EdgeRun: the referee's slot retyped (census C2, 2026-11-17: the referee's slot retyped, the orchestrator's P2)
            com.legend.testexecutionplan.Edge.class, com.legend.testexec.EdgeRun.class,
            com.legend.testexecutionplan.Extension.class, com.legend.exec.Sessions.Opener.class,
            com.legend.exec.Sessions.Session.class);

    static void takesData(java.lang.reflect.Type t, String where, java.util.Set<Class<?>> seen,
            java.util.Set<String> violations) {
        if (t instanceof java.lang.reflect.ParameterizedType p) {
            takesData(p.getRawType(), where, seen, violations);
            for (java.lang.reflect.Type a : p.getActualTypeArguments()) {
                takesData(a, where, seen, violations);
            }
            return;
        }
        if (t instanceof java.lang.reflect.WildcardType w) {
            for (java.lang.reflect.Type b : w.getUpperBounds()) {
                takesData(b, where, seen, violations);
            }
            return;
        }
        if (t instanceof java.lang.reflect.TypeVariable<?> v) {
            violations.add(where + " takes a type variable, " + v.getName() + " (name the type)");
            return;
        }
        if (!(t instanceof Class<?> c) || !seen.add(c)) {
            return;
        }
        if (c.isArray()) {
            takesData(c.getComponentType(), where, seen, violations);
            return;
        }
        // (a file's path is a value, though the JDK declares it an interface; Object is a bound parameter's value; the
        // JDK's numbers and times are values, though BigDecimal and BigInteger are not declared final)
        if (c.isPrimitive() || c.isEnum() || c == String.class || c == Object.class || c == java.nio.file.Path.class
                || c.getName().startsWith("java.math.") || c.getName().startsWith("java.time.")
                || CALLER_INTERFACES.contains(c)) {
            return;
        }
        if (c.getName().startsWith("java.util.function.")) {
            violations.add(where + " takes a function, " + c.getName());
            return;
        }
        if (c == java.util.List.class || c == java.util.Map.class || c == java.util.Set.class
                || c == java.util.Collection.class) {
            return;
        }
        if (c.isInterface() && !c.isSealed()) {
            violations.add(where + " takes an open interface, " + c.getName());
            return;
        }
        if (c.isSealed()) {
            for (Class<?> v : c.getPermittedSubclasses()) {
                takesData(v, where, seen, violations);
            }
            return;
        }
        if (c.isRecord()) {
            for (java.lang.reflect.RecordComponent rc : c.getRecordComponents()) {
                takesData(rc.getGenericType(), where, seen, violations);
            }
            return;
        }
        // a final class (a typed query, a plan) is the product's own value, its fields its own; an open class is the
        // caller's code by subclass (the follow-up audit, 2026-11-09: the guard passed every class until then)
        if (!java.lang.reflect.Modifier.isFinal(c.getModifiers())) {
            violations.add(where + " takes an open class, " + c.getName());
        }
    }

    static boolean inAnyPackage(String pkg, java.util.List<String> packages) {
        for (String p : packages) {
            if (pkg.equals(p) || pkg.startsWith(p + ".")) {
                return true;
            }
        }
        return false;
    }

    /**
     * R4, ONLY THE DOORS COMPOSE (slice 5, the user's word of 2026-11-09: "callers compile and call a door, nothing
     * else"): a class outside the planning and running libraries that reaches both -- the server, the test runners,
     * the doors' options -- names only planning's public entries and the types they hand out ({@link #PLANNING_API})
     * and only the session it owns and the run's parameter types ({@link #RUN_API}). The work of putting a plan and a
     * run together is a door's ({@link #DOORS}); no third place plans with the planner's machinery and runs with the
     * runtime's. Hard, no register: at its first measure (2026-11-09) three classes reached both, each through these
     * types alone.
     */
    @Test
    void onlyTheDoorsCompose() {
        java.util.Set<String> composers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String top = topLevel(c);
            if (inAnyPackage(c.getPackageName(), PLANNING_PACKAGES) || inAnyPackage(c.getPackageName(), RUNNING_PACKAGES)
                    || DOORS.contains(top) || PLAN_SIDE_DOORS.contains(top)) {
                continue;
            }
            java.util.Set<String> plans = new java.util.TreeSet<>();
            java.util.Set<String> runs = new java.util.TreeSet<>();
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass t = d.getTargetClass().getBaseComponentType();
                String target = topLevel(t);
                if (inAnyPackage(t.getPackageName(), PLANNING_PACKAGES) || PLAN_SIDE_DOORS.contains(target)) {
                    plans.add(target);
                }
                if (inAnyPackage(t.getPackageName(), RUNNING_PACKAGES)) {
                    runs.add(target);
                }
            }
            if (plans.isEmpty() || runs.isEmpty()) {
                continue;
            }
            plans.removeAll(PLANNING_API);
            plans.removeIf(t -> t.startsWith(PLANNING_INPUT_PACKAGE));
            runs.removeAll(RUN_API);
            if (!plans.isEmpty() || !runs.isEmpty()) {
                composers.add(top + " reaches planning " + plans + " and running " + runs);
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(composers.isEmpty(), "R4: a class other than the doors plans with"
                + " the planner's machinery and runs with the runtime's (call a door): " + composers);
    }

    /** The calls a door may make (the doors' shape, below): planning's entries, the runs' entries, and the test door's
     *  options' accessors -- {@code stores} since 2026-11-09 (docs/DATA_IN_THE_PLAN_2026_11_09.md L1: the data stores a
     *  run's loads resolve through, a run input as the system connections are; the resolver function planning called
     *  until then is deleted). */
    static final java.util.Set<String> DOOR_PLANNING_CALLS = java.util.Set.of(
            "com.legend.Compiler#compileModel", "com.legend.Compiler#query", "com.legend.TypedQuery#executionPlan",
            "com.legend.TypedQuery#projectPlan",
            "com.legend.testplan.TestPlanner#plan",
            // a test body's facts, data (C5-J item 2, 2026-11-15): the test door's facts method is one planning call
            // and no run
            "com.legend.testplan.TestPlanner#facts",
            // whether a program's statements carry effects (step 9's S9, 2026-11-30: Compiler.hasStatementEffects until
            // then): the test door's statementEffects method is one planning call
            "com.legend.testplan.ProgramFacts#statementEffects",
            // the preloaded catalog's target with the loads that make it, planned for the corpus's preload (2026-12-01,
            // docs/records/corpus-catalog-preload-2026-12-01.md): the preload door's one planning call
            "com.legend.testplan.TestPlanner#catalogPreload",
            "com.legend.testdoor.ExecuteOptions#planning", "com.legend.testdoor.ExecuteOptions#edge",
            // (com.legend.testdoor.ExecuteOptions#systemConnections gone 2026-11-11, B4: every statement reading the system
            // metamodel store runs on the process's in-process catalog; the host's system connections deleted)
            "com.legend.testdoor.ExecuteOptions#stores");

    /** The one value a door makes (2026-11-12, the user's ruling "Do the exec id as part of C"; the C4 exec-id item):
     *  its execution's id, minted once per method and passed into the run -- exec makes none
     *  ({@link #execMakesNoValueOfItsOwn}). */
    /** A door's one mint: its run's id (2026-11-12, the user's ruling: one execution id per plan run, a test body's as
     *  a product query's -- the test door's mint of one id per execute(), ExecutionIds.minted, went with it). */
    static final java.util.Set<String> DOOR_MINT_CALLS = java.util.Set.of("java.util.UUID#randomUUID");

    static final java.util.Set<String> DOOR_RUN_CALLS = java.util.Set.of("com.legend.exec.ProductRun#run",
            "com.legend.exec.ProductRun#onProjectDatabases", "com.legend.testexec.TestRunner#run",
            "com.legend.testexec.TestRunner#runOpening",
            // the corpus's catalog preload, run (2026-12-01, docs/records/corpus-catalog-preload-2026-12-01.md): the
            // catalog opened for the preload's target, which exec makes with its ONCE loads -- the preload door's one run
            "com.legend.testexec.TestRunner#preload");

    /**
     * THE DOORS ONLY COMPOSE (the user's question of 2026-11-09: "something that enforces that this should only call
     * one line to call planner and one line to call executor and that's all it can do"): a door holds no state (no
     * field, no nested class) and each of its methods calls only planning's entries ({@link #DOOR_PLANNING_CALLS}),
     * the runs' entries ({@link #DOOR_RUN_CALLS}) and its own overloads; it calls at most one run -- a run entry or an
     * overload. It reads no field but an enum's constant, or a statement label's ({@code exec.StatementOrigin}: a record
     * holding a name, its constants of its own type as an enum's are, since step 9's S8, 2026-11-30, which opened the
     * closed enum it was). Its source is one statement per method, with no branch, loop,
     * lambda or {@code new} ({@code JavaEvalLedgerTest.theDoorsHoldNoLogic}: the bytecode shows neither a branch nor
     * which call comes first in one expression) -- so the run is the statement's outermost call, its plan an argument. A line cap would only measure it; this says what it may do.
     * Since 2026-11-12 (the exec-id item, C4) a method may also mint ONCE ({@link #DOOR_MINT_CALLS}): the run's id --
     * the door is where an execution starts, so its id is made there and nowhere in exec.
     */
    /**
     * THE WALKER'S CALLBACKS ARE THE TEST RUN'S (step 9's S8 audit, F1, 2026-11-30): the program runner is exec's one
     * walker since S8 folded {@code //core:exec_program} into {@code //core:exec}, so the build no longer keeps a product
     * caller off its callback API ({@code ProgramRunner.run}, {@code Callbacks}, {@code Callback}, {@code OpenProgram},
     * {@code ProgramSink}): this rule does. A product plan of several steps reaches the walker through
     * {@code PlanRunner}'s Sequence arm alone (the package-private {@code ProgramRunner.sequence}); only exec and the
     * test's run name it.
     */
    @Test
    void theWalkersCallbacksAreReachedByExecAndTheTestsRunAlone() {
        noClasses()
            .that().resideOutsideOfPackages("com.legend.exec..", "com.legend.testexec..")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.exec\\.ProgramRunner(\\$.*)?")
            .as("THE WALKER'S CALLBACKS: only exec and the test's run (testexec) reach exec.ProgramRunner; a product"
              + " plan of several steps is walked through PlanRunner's Sequence arm")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void theDoorsOnlyCompose() {
        java.util.List<String> found = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String top = topLevel(c);
            if (!DOORS.contains(top)) {
                continue;
            }
            if (!c.getName().equals(top)) {
                found.add("a nested class " + c.getName());
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                found.add("a field " + f.getFullName());
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                if (u.isConstructor() || u.getName().equals("<clinit>")) {
                    continue;
                }
                int runs = 0;
                int mints = 0;
                for (com.tngtech.archunit.core.domain.JavaCall<?> call : u.getCallsFromSelf()) {
                    String target = call.getTargetOwner().getName() + "#" + call.getName();
                    if (DOOR_RUN_CALLS.contains(target) || call.getTargetOwner().getName().equals(top)) {
                        runs++;
                    } else if (DOOR_MINT_CALLS.contains(target)) {
                        mints++;
                    } else if (!DOOR_PLANNING_CALLS.contains(target)) {
                        found.add(u.getFullName() + " calls " + target);
                    }
                }
                if (runs > 1) {
                    found.add(u.getFullName() + " runs " + runs + " times");
                }
                if (mints > 1) {
                    found.add(u.getFullName() + " mints " + mints + " execution ids: one run, one id");
                }
                if (!u.getMethodReferencesFromSelf().isEmpty() || !u.getConstructorReferencesFromSelf().isEmpty()) {
                    found.add(u.getFullName() + " makes a method reference");
                }
                for (com.tngtech.archunit.core.domain.JavaFieldAccess a : u.getFieldAccesses()) {
                    com.tngtech.archunit.core.domain.JavaClass owner = a.getTarget().getOwner();
                    // a constant of its own type: an enum's, or a statement label's (step 9's S8, 2026-11-30: the
                    // labels' type is a record since, so the doors' two labels, SEED and OTHER, read as its constants)
                    boolean label = owner.getName().equals("com.legend.exec.StatementOrigin")
                            && a.getTarget().resolveMember().map(f -> f.getModifiers().containsAll(java.util.Set.of(
                                    com.tngtech.archunit.core.domain.JavaModifier.STATIC,
                                    com.tngtech.archunit.core.domain.JavaModifier.FINAL))).orElse(false);
                    if (!(owner.isEnum() || label) || !a.getTarget().getRawType().equals(owner)) {
                        found.add(u.getFullName() + " reads " + a.getTarget().getFullName());
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(found.isEmpty(), "a door does more than compose a plan and a run: "
                + found);
    }

    /**
     * <strong>NO COMPILED MODEL REACHES THE RUN (the plan-as-data design's slice 3, docs/PLAN_AS_DATA_2026_11_07.md
     * §11, 2026-11-08; a ratchet, ZERO AT SLICE 4).</strong> The run reads its plan and the database's rows, never the
     * model it was planned over: no code unit the run REACHES ({@link #reachable} from {@link #RUN_ENTRIES}: by calls,
     * a virtual call reaching every override, a lambda's calls its enclosing unit's) takes a {@code ModelContext} or a
     * {@code TypedQuery}, calls a method that takes, returns or belongs to one, or reads a field of either type.
     * Reachability, not a list of run classes (the slice 3 invariant audit, 2026-11-08: the first version scanned named
     * classes and methods and missed the run methods of the classes not yet split). Holes 1, 2 and 7 closed it (slice 4,
     * 2026-11-09): {@link #MODEL_SITES} is empty and the guard hard.
     */
    @Test
    void noCompiledModelReachesTheRun() {
        java.util.Set<String> modelTypes = java.util.Set.of("com.legend.compiler.element.ModelContext",
                "com.legend.TypedQuery");
        java.util.Set<String> sites = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(RUN_ENTRIES)) {
            String at = u.getOwner().getName() + "#" + u.getName();
            for (com.tngtech.archunit.core.domain.JavaClass p : u.getRawParameterTypes()) {
                if (modelTypes.contains(p.getName())) {
                    sites.add("takes " + at + "(" + p.getSimpleName() + ")");
                }
            }
            for (var t : targetsOf(u)) {
                boolean returns = t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodCallTarget m
                        && modelTypes.contains(m.getRawReturnType().getName())
                        || t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodReferenceTarget r
                        && modelTypes.contains(r.getRawReturnType().getName());
                if (returns || modelTypes.contains(t.getOwner().getName()) || t.getRawParameterTypes().stream()
                        .anyMatch(p -> modelTypes.contains(p.getName()))) {
                    sites.add("calls " + at + " -> " + t.getOwner().getName() + "#" + t.getName());
                }
            }
            for (com.tngtech.archunit.core.domain.JavaFieldAccess f : u.getFieldAccesses()) {
                if (modelTypes.contains(f.getTarget().getRawType().getName())) {
                    sites.add("reads " + at + " -> " + f.getTarget().getFullName());
                }
            }
        }
        java.util.Set<String> grew = new java.util.TreeSet<>(sites);
        grew.removeAll(MODEL_SITES);
        java.util.Set<String> gone = new java.util.TreeSet<>(MODEL_SITES);
        gone.removeAll(sites);
        org.junit.jupiter.api.Assertions.assertTrue(grew.isEmpty(), "a compiled model reaches the run at a NEW site"
                + " (carry the fact in the plan's records): " + grew);
        org.junit.jupiter.api.Assertions.assertTrue(gone.isEmpty(), "a site is gone: shrink MODEL_SITES, dated: " + gone);
    }

    /** Where the run begins: the router's run half, the door's, and the session sources a door opens the run's
     *  session from (hole 7: each is handed the model) -- the contract's method and its implementations, the caller's
     *  own session's ({@code Source.given}) and the server's ({@code ConnectionResolver.open}): the contract is
     *  implemented by lambdas and method references, which no call site expands (the slice 3 follow-up audit,
     *  2026-11-08). */
    static final java.util.Set<String> RUN_ENTRIES = java.util.Set.of("com.legend.testexec.TestRunner#run",
            // slice 5, 2026-11-09: the doors are thin -- the runs' own entries, and the session sources, are the run's
            "com.legend.testexec.TestRunner#runOpening", "com.legend.exec.ProductRun#run",
            "com.legend.exec.ProductRun#onProjectDatabases", "com.legend.exec.SessionSource#open",
            "com.legend.exec.SessionSource#given",
            "com.legend.exec.PlanSessions#projectDatabase");

    /** Where planning begins: the router's planning halves and the doors'. */
    // TestPlanner#planned, #planAhead and TestExecution#planProgram left 2026-11-10 with the on-demand fixtures they
    // planned (census M9)
    // TestExecution#facts joined 2026-11-15 (C5-J item 2): a test body's facts, stated by the test planner
    static final java.util.Set<String> PLANNING_ENTRIES = java.util.Set.of("com.legend.testplan.TestPlanner#plan",
            "com.legend.testdoor.TestExecution#planBody", "com.legend.testdoor.TestExecution#facts");

    /** Every code unit of the product reached from {@code entries} ({@code Class#method}, every overload) by calls and
     *  by method references (a reference is a call made later: the slice 3 follow-up audit, 2026-11-08): a target's
     *  resolved unit, and -- the call being virtual -- every override among the product's classes; a lambda's calls
     *  count as its enclosing unit's (ArchUnit's reading). Only the product's own code is followed. */
    static java.util.Set<com.tngtech.archunit.core.domain.JavaCodeUnit> reachable(java.util.Set<String> entries) {
        java.util.Map<String, java.util.List<com.tngtech.archunit.core.domain.JavaMethod>> bySignature =
                new java.util.HashMap<>();
        java.util.Set<com.tngtech.archunit.core.domain.JavaCodeUnit> seen = new java.util.LinkedHashSet<>();
        java.util.ArrayDeque<com.tngtech.archunit.core.domain.JavaCodeUnit> todo = new java.util.ArrayDeque<>();
        java.util.Set<String> found = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                bySignature.computeIfAbsent(signature(m.getName(), m.getRawParameterTypes()),
                        k -> new java.util.ArrayList<>()).add(m);
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                if (entries.contains(c.getName() + "#" + u.getName())) {
                    found.add(c.getName() + "#" + u.getName());
                    if (seen.add(u)) {
                        todo.add(u);
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(entries), found,
                "an entry the reachability walk was given is no code unit of the product");
        while (!todo.isEmpty()) {
            com.tngtech.archunit.core.domain.JavaCodeUnit u = todo.poll();
            for (var t : targetsOf(u)) {
                if (!t.getOwner().getName().startsWith("com.legend.")
                        && !t.getOwner().getPackageName().equals("com.legend")) {
                    continue;
                }
                java.util.List<com.tngtech.archunit.core.domain.JavaCodeUnit> next = new java.util.ArrayList<>();
                t.resolveMember().ifPresent(next::add);
                if (t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodCallTarget
                        || t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodReferenceTarget) {
                    for (com.tngtech.archunit.core.domain.JavaMethod m : bySignature.getOrDefault(
                            signature(t.getName(), t.getRawParameterTypes()), java.util.List.of())) {
                        if (m.getOwner().isAssignableTo(t.getOwner().getName())) {
                            next.add(m);
                        }
                    }
                }
                for (com.tngtech.archunit.core.domain.JavaCodeUnit n : next) {
                    if (seen.add(n)) {
                        todo.add(n);
                    }
                }
            }
        }
        return seen;
    }

    /** What {@code u} calls or references (a method reference is a call made later). */
    static java.util.List<com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget> targetsOf(
            com.tngtech.archunit.core.domain.JavaCodeUnit u) {
        java.util.List<com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget> targets =
                new java.util.ArrayList<>();
        u.getCallsFromSelf().forEach(c -> targets.add(c.getTarget()));
        u.getCodeUnitReferencesFromSelf().forEach(r -> targets.add(r.getTarget()));
        return targets;
    }

    static String signature(String name, java.util.List<com.tngtech.archunit.core.domain.JavaClass> params) {
        StringBuilder b = new StringBuilder(name).append('(');
        for (com.tngtech.archunit.core.domain.JavaClass p : params) {
            b.append(p.getName()).append(',');
        }
        return b.append(')').toString();
    }

    /** {@link #noCompiledModelReachesTheRun}'s sites (the reachability measure, 2026-11-08, the slice 3 invariant
     *  audit's fix): AT ZERO since slice 4, the guard hard -- a new site is a defect, carried as the plan's data. */
    static final java.util.Set<String> MODEL_SITES = java.util.Set.of(
            // (gone 2026-11-08, hole 7 v1, the user's go: the server's session opened from the plan's target alone --
            // the project database's identity and its Data fill planned into the target (ExecutionPlan.Project), the
            // runner's PlanSessions.projectDatabase finding or making it; ConnectionResolver's keys and fill deleted,
            // and the session contract takes no model: 25 sites)
            // (gone 2026-11-08, slice 4's hole 1: the appeal is decided from the plan's data -- the enumerations the
            // referee decodes planned into Appeal.Rows.enums, the referee's SPI handed them, never the model: decideAppeal
            // and rowsLegNow take no model, and verify and verifyPlan take Appeal.Enums -- nine sites)
            // (gone 2026-11-09, slice 4's hole 2: the system database found by the plan's own target -- its engine and
            // the graph's store key, Database.System.graphKey -- one current session per engine in SystemDatabase,
            // replaced when another graph's key comes; SystemDatabase.of(ctx) deleted, and runBody and com.legend.testexec.TestRunner.run
            // take no model: the last six sites)
            );

    /**
     * <strong>THE RUN RE-READS NO RULE (the plan-as-data design's slice 3, hole 8, 2026-11-08; hard).</strong> The plan
     * carries the rules it was planned under -- each verdict step's judging rules, its judge, its features; nothing the
     * run reaches asks the caller's options for them again ({@code ExecuteOptions}' judging rules, judge mode, features
     * or resources). The slice 3 invariant audit: hole 8's code held, and nothing kept it.
     */
    @Test
    void theRunRereadsNoRule() {
        // engineCompat too: the judging rules are derived from it (the slice 3 follow-up audit, 2026-11-08)
        java.util.Set<String> planningFacts = java.util.Set.of("judgeMode", "features", "resources",
                "engineCompat");
        java.util.Set<String> reads = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(RUN_ENTRIES)) {
            for (var t : targetsOf(u)) {
                if (t.getOwner().getName().equals("com.legend.testdoor.ExecuteOptions") && planningFacts.contains(t.getName())) {
                    reads.add(u.getOwner().getName() + "#" + u.getName() + " -> ExecuteOptions#" + t.getName());
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(reads.isEmpty(), "the run asks the caller's options for a fact the"
                + " plan carries (read it from the plan): " + reads);
    }

    /**
     * <strong>THE LISTENER IS OUTPUT ONLY, AND PLANNING TELLS NO ONE (the plan-as-data design's slice 3, holes 4 and 5,
     * 2026-11-08; hard).</strong> The run tells the caller's {@code AssertListener} what happened and asks it for
     * nothing: its methods are exactly the four reports, each void, each taking texts and flags alone (a pinned set:
     * the slice 3 invariant audit found the first version would have let the deleted {@code beforeRun} back in). And
     * planning tells no one anything: no code unit planning REACHES ({@link #reachable} from
     * {@link #PLANNING_ENTRIES}) calls the listener, the held appeals' thread-local listener or hold, the engine-text
     * arms' decline reporters, the edge's run half (a ledger written), the referee, or the verdict census's outcome
     * counters (a verdict's outcome is counted at its turn in the run); no planning entry takes a listener or a
     * referee, and no planning environment holds one. FIVE TELLS STAND (measured 2026-11-18, pinned exactly as
     * {@code toldStanding}, counted as the audit's line J39, EdgeAuditOpenTest): planning counts a verdict it decides
     * statically -- {@code VerdictCensus.sqlJudgedInDatabase} from {@code AssertVerdicts#renderedRows} and
     * {@code DatabaseJudge#databaseVerdict}, {@code #databaseTdsEquivalent} and {@code #staticallyDecided} -- and an
     * assert no arm planned, {@code VerdictCensus.sqlFellThrough} from {@code AssertVerdicts#adjudicate}; ruled (b), 2026-11-18:
     * the counts move to the run, at the static verdict's turn (J39, F's); the pin shrinks as each lands. NONE STANDS
     * since train 12 (f2fe8b3e91, 2026-11-18): F's J39 (3a28d39b28..87a61d7fb4) counts a static verdict at its turn in
     * the run (a RootLoop.Judged step) and the fell-through count at the run's assert (testexec.AssertRuns).
     */
    @Test
    void theListenerIsOutputOnly() {
        java.util.Set<String> found = new java.util.TreeSet<>();
        java.util.Set<String> reports = java.util.Set.of(
                "verdict(java.lang.String,boolean,java.lang.String)", "declined(java.lang.String,java.lang.String)",
                "unjudged(java.lang.String,java.lang.String)", "refereed(java.lang.String,java.lang.String)");
        java.util.Set<String> handed = java.util.Set.of("com.legend.testexecutionplan.AssertListener",
                "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing");
        java.util.Set<String> planningEnvironments = java.util.Set.of("com.legend.testplan.BodyDriver$ExecEnv",
                "com.legend.planner.PlanEnv");
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            if (c.getName().equals("com.legend.testexecutionplan.AssertListener")) {
                java.util.Set<String> methods = new java.util.TreeSet<>();
                for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                    methods.add(m.getName() + "(" + String.join(",", m.getRawParameterTypes().stream()
                            .map(com.tngtech.archunit.core.domain.JavaClass::getName).toList()) + ")");
                    if (!m.getRawReturnType().getName().equals("void")) {
                        found.add("answers " + m.getFullName());
                    }
                }
                if (!methods.equals(new java.util.TreeSet<>(reports))) {
                    found.add("the listener's methods are " + methods + ", not the four reports");
                }
            }
            if (planningEnvironments.contains(c.getName())) {
                for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                    if (handed.contains(f.getRawType().getName())) {
                        found.add("planning holds " + f.getFullName());
                    }
                }
            }
        }
        // the run's census calls are VerdictCensus's since 2026-11-09 (moved from CanonicalDivergence, slice 5): named
        // there 2026-11-17 (the edge audit's K16 -- the four rows named members CanonicalDivergence no longer had, so
        // the rule read nothing for them); Appeals#listenerNow, Appeals#hold, SqlTextVerdicts#declinedNow and
        // #declinedTo gone from the product with the referee's move to the edge (census C2, 2026-11-17), their rows with
        // them; VerdictCensus's rows re-pointed, not re-valued, when it left the core's diagnostics for the test plan's
        // library (2026-11-30, step 9)
        java.util.Set<String> told = java.util.Set.of("com.legend.testexecutionplan.AssertListener",
                "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing",
                "com.legend.testexecutionplan.Edge#seeded", "com.legend.testexecutionplan.Edge#effectRan",
                "com.legend.testexecutionplan.VerdictCensus#sqlUnjudged",
                "com.legend.testexecutionplan.VerdictCensus#sqlRaised",
                "com.legend.testexecutionplan.VerdictCensus#sqlRaisedAt",
                "com.legend.testexecutionplan.VerdictCensus#sqlEnter",
                // the census's other run-time counters (the review of 11de9ae229, 2026-11-18: the K16 repoint renamed
                // the list without re-measuring it -- planning calls these two, which VerdictCensus's own javadoc puts
                // at the run)
                "com.legend.testexecutionplan.VerdictCensus#sqlJudgedInDatabase",
                "com.legend.testexecutionplan.VerdictCensus#sqlFellThrough");
        // THE PLANNING TELLS STANDING (measured 2026-11-18, when the two counters joined the list): each exact, reported
        // to the orchestrator, who ruled (b): the counts move to the run (J39, F's); a new one fails here; counted as the
        // audit's line J39 (EdgeAuditOpenTest). 5 -> 0 on train 12 f2fe8b3e91 (2026-11-18, F's J39, 3a28d39b28..
        // 87a61d7fb4): AssertVerdicts#renderedRows, #adjudicate and DatabaseJudge#databaseVerdict,
        // #databaseTdsEquivalent, #staticallyDecided tell the census nothing; the run counts each at its turn
        java.util.Set<String> toldStanding = java.util.Set.of();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(PLANNING_ENTRIES)) {
            String at = u.getOwner().getName() + "#" + u.getName();
            if (PLANNING_ENTRIES.contains(at)) {
                for (com.tngtech.archunit.core.domain.JavaClass p : u.getRawParameterTypes()) {
                    if (handed.contains(p.getName())) {
                        found.add("planning takes " + u.getFullName());
                    }
                }
            }
            for (var t : targetsOf(u)) {
                String owner = t.getOwner().getName();
                if (told.contains(owner) || told.contains(owner + "#" + t.getName())) {
                    found.add("planning tells: " + at + " -> " + owner + "#" + t.getName());
                }
            }
        }
        // the standing tells are the audit's line J39 while any stands, and the line goes when the last does (the review
        // of dd5deb781f, 2026-11-18, NOTE: the line was tied to nothing)
        org.junit.jupiter.api.Assertions.assertEquals(!toldStanding.isEmpty(), EdgeAuditOpenTest.AUDIT_OPEN.stream()
                .anyMatch(i -> i.id().equals("J39")), "the standing planning tells are counted as the audit's J39, and"
                + " J39 closes with the last of them");
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(toldStanding), new java.util.TreeSet<>(found),
                "the listener answers, or planning tells someone (the run tells, at each verdict's turn; planning tells no"
                + " one but the standing pins, each awaiting its ruling)");
    }

    /**
     * <strong>The body driver and the judges hold no JDBC (2026-10-29, the result boundary program's track B, B1b;
     * docs/RESULT_BOUNDARY_START_HERE.md, the track B block).</strong> A test body is a sequence of plans: the driver
     * ({@code BodyDriver}; {@code BodyCompiler} until the walk was deleted, 2026-11-06), the judges and their arms, the seed and error natives and the
     * test-data generator's natives hold a session ({@code Sessions.Session}) and reach the database only through its
     * statements ({@code Statements}), the plan runner and the session's state ({@code SessionState}); none depends
     * on {@code java.sql} or a driver's own API. The funnel above licensed root as a package until 2026-10-30 (D69:
     * it exempts the census register's classes only), when this rule named the classes the funnel would have let
     * through; it stays as the pin by name, readable without the register. The generator itself
     * ({@code TestDataGenerator}) joined 2026-10-29 (the doors): it runs every statement through the plan runner and
     * holds no JDBC (D30's residue closed).
     */
    @Test
    void theBodyDriverAndTheJudgesHoldNoJdbc() {
        noClasses()
            // the whole judge package since 2026-10-30 (D71: the judges out of exec into com.legend.judge), and
            // the probes with them at the root (ColumnProbe, WireProbe and GridProbe deleted 2026-10-30 and
            // DynamicPivot 2026-10-31, the seam program's S3: no probe is left)
            // the whole driver package since 2026-10-30 (D73, step C: the execution side's machinery -- the body driver
            // and compiler, the judges' arms, the seeds, the probes, the system database -- is com.legend.driver)
            // repointed 2026-11-18 (the review of 11de9ae229, MUST-FIX 2: the driver and judge packages were deleted by
            // slice 5, 2026-11-09, so the rule had read the test-data generator's two classes alone): the body's planner
            // and the judges' planning halves are com.legend.testplan, the runner and the judges' run halves
            // com.legend.testexec
            .that().haveNameMatching("com\\.legend\\.(testplan\\.[A-Za-z0-9_]+"
                    + "|testexec\\.[A-Za-z0-9_]+"
                    + "|testdatagen\\.TestDataGenerationNatives|testdatagen\\.TestDataGenerator)"
                    + "(\\$.*)?")
            .should().dependOnClassesThat()
            .resideInAnyPackage(JDBC_AND_DRIVERS)
            .as("B1b: the body driver, the judges, the probes, the generator and its natives hold a session and no JDBC")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * EXEC MAKES NO VALUE OF ITS OWN (the user's ruling of 2026-11-12, "Do the exec id as part of C"; earlier, no
     * caller-supplied ids): an execution's id is minted by the DOOR that starts the run ({@code Execution}'s methods,
     * the server's routes through them, {@code TestExecution}'s), one per plan run, and passed into exec explicitly
     * ({@code PlanRunner.stream}, {@code ProgramRunner.run}), which binds it ({@code Sql.stamp}); the answer's writer
     * is told it as a fact of the answer ({@code result.Answer}, census C35, 2026-12-03). No class of exec or of base (the run's scope, {@code RunScope}, which
     * minted it until then) calls {@code UUID.randomUUID} or {@code Math.random}, or reaches a {@code Random}
     * ({@code SecureRandom}, {@code ThreadLocalRandom}). {@link #theNoValueRuleBitesAPlantedRandomUuid} shows it bites.
     */
    @Test
    void execMakesNoValueOfItsOwn() {
        EXEC_MAKES_NO_VALUE.check(CORE_PROD_CLASSES);
    }

    /**
     * PLANNING MAKES NO VALUE OF ITS OWN (G10 determinism; the C checkpoint's follow-up, 2026-11-12): the same model and
     * query plan to the same plan, so no planning-side class ({@link #VALUE_FREE_PLANNING}) calls
     * {@code UUID.randomUUID}, {@code Math.random}, {@code System.nanoTime} or {@code currentTimeMillis}, or a
     * {@code java.time} {@code now()}, or reaches a {@code Random} -- a value planning would make is a value the plan
     * would carry. Until then the test planner minted the activity comment of a body's fused statement
     * ({@code testplan.ActivityComments}), so a body planned twice wrote two plans
     * ({@code BodyRouterParityTest.aBodyPlannedTwiceIsTheSamePlan}). An execution's id is the run's door's
     * ({@link #execMakesNoValueOfItsOwn}). {@link #theNoValueRuleBitesAPlantedPlanningClock} shows it bites.
     */
    @Test
    void planningMakesNoValueOfItsOwn() {
        PLANNING_MAKES_NO_VALUE.check(CORE_PROD_CLASSES);
    }

    /**
     * THE SERVER'S MINTS ARE ITS HOST DOORS' (the C final audit's J5, 2026-11-12): {@code LiteV1Api.jsonPlan} and
     * {@code arrowPlan} answer a HOST that runs the plan's statement itself (Python's engine), so no run of the
     * platform's has a door to mint the execution's id: each mints the one id its plan half reports (jsonPlan's, which
     * {@code jsonAnswer} and {@code arrowAnswer} report back with the host's rows; arrowPlan's, in its activities).
     * They were outside every rule; now they are door mints, one call each, and no other class of
     * {@code com.legend.server} calls {@code UUID.randomUUID} -- a route that runs on the platform goes through
     * {@code Execution}, whose methods mint ({@link #theDoorsOnlyCompose}). {@link #theServerMintRuleBitesAPlantedMint}
     * shows it bites.
     */
    @Test
    void theServersMintsAreItsHostDoorsAlone() {
        SERVER_MINTS_AT_ITS_HOST_DOORS.check(CORE_AND_EDGE_CLASSES);
        // and each door mints once
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of("arrowPlan", 1, "jsonPlan", 1),
                doorMints(CORE_AND_EDGE_CLASSES.get("com.legend.edge.HostAnswers")),
                "the server's two host doors, one mint each");
    }

    /**
     * A TEST BODY'S ANSWER IS WRITTEN IN LITE'S FORMATS (the one-edition program's L7, census C35, 2026-12-03):
     * legend-engine's answer ({@code edge.EngineAnswers}) needs a product plan's statement and columns, so no class of
     * the test runner or of compatibility makes one, and no test body's run is handed one. Until then the test run
     * asked its receiver ({@code ResultSink#needsAPlan}) and refused it before anything ran (the follow-up audit,
     * 2026-11-09); the question and the refusal are deleted, the rule holds the property instead. A call and a method
     * reference alike; {@link #theEngineAnswerRuleBitesAPlantedMaker} shows it bites. Its limit (the L4-L7 audit's N2,
     * 2026-12-03; guards catch drift, not adversaries): it reads direct dependencies, so a receiver reached through a
     * caller's runner (the pure/v1 route's) is not seen; such a receiver still refuses an answer no plan states, at its
     * first column ({@code EngineAnswers.Planned}), after the body's writes.
     */
    @Test
    void noTestBodyRunMakesLegendEnginesAnswer() {
        NO_TEST_BODY_RUN_MAKES_LEGEND_ENGINES_ANSWER.check(CORE_PROD_CLASSES);
    }

    /** The rule of {@link #noTestBodyRunMakesLegendEnginesAnswer}. */
    static final com.tngtech.archunit.lang.ArchRule NO_TEST_BODY_RUN_MAKES_LEGEND_ENGINES_ANSWER = noClasses()
            .that().resideInAnyPackage("com.legend.test..", "com.legend.testplan..", "com.legend.testexecutionplan..",
                    "com.legend.testexec..", "com.legend.testdoor..", "com.legend.probe..", "com.legend.compat..")
            .should().dependOnClassesThat().haveFullyQualifiedName("com.legend.edge.EngineAnswers");

    /** {@link #noTestBodyRunMakesLegendEnginesAnswer} fails on a class of the test run's package that makes
     *  legend-engine's answer ({@code testexec.PlantedEngineAnswer}, a test class planted for this alone). */
    @Test
    void theEngineAnswerRuleBitesAPlantedMaker() {
        bites(NO_TEST_BODY_RUN_MAKES_LEGEND_ENGINES_ANSWER, com.legend.testexec.PlantedEngineAnswer.class);
    }

    /** {@link #onlyThePlansReadersMintPlannedSql} fails on a class of exec's package that mints a PlannedSql, by a call
     *  and by a method reference ({@code exec.PlantedPlanText}, a test class planted for this alone; the C final
     *  audit's J2, 2026-11-12: until then the rule had no planted violator). */
    @Test
    void theMintRuleBitesAPlantedMint() {
        bites(ONLY_THE_PLANS_READERS_MINT, com.legend.exec.PlantedPlanText.Mints.class);
        bites(ONLY_THE_PLANS_READERS_MINT, com.legend.exec.PlantedPlanText.MintsByReference.class);
    }

    // (AN EDITION'S TABLE ALONE NAMES A RULE, anEditionsTableAloneNamesARule, since the edition program's step 5,
    // 2026-11-26: gone 2026-12-02 with its subject, the one-edition program's L4, census C17/C18 -- the doors' tables
    // and the rules they named, lowering.NamedRule and NamedRules, are deleted; an edition's meaning is a function the
    // type-checker writes, lowered by its own rule, and EditionReadsLedgerTest counts what is left of the edition)

    // (thePlannersReadsOfTheEditionAreItsListedOnes, ArchitectureTest.EDITION_READS_ARE_LISTED over the hosts' doors:
    // deleted build 4 of the one-edition program, 2026-12-04 with its subject, planner.Edition -- ArchitectureTest's note says why)

    /**
     * THE AUTHORED DOOR IS REACHED FROM THE BOUNDARY ALONE (the third re-audit's SHOULD-FIX 5, 2026-11-12): a statement
     * a person wrote (Studio's SQL playground) is planned by {@code Authored.plan}, which only
     * {@code planner.Boundary.authored} calls, which only the tab's {@code authoredOrError} calls (the native entry's
     * door deleted, 2026-11-12) --
     * by a call or a reference, read from the classes of core, the boundary, the tab's adapter and the native entry
     * ({@code //core:authored_door_jars}). Until then the pin was a source regex
     * ({@code PlannedSqlTest.AUTHORED_JAVA_REFERENCE}), which {@code Authored::plan} or a static import passed.
     * {@link #theAuthoredDoorRuleBitesAPlantedCaller} shows it bites.
     */
    @Test
    void theAuthoredDoorIsReachedFromTheBoundaryAlone() {
        AUTHORED_DOOR.check(coreAndTheHostsDoors());
    }

    /**
     * THE PRODUCT HAS ONE GRAMMAR (J21 of the edge audit, 2026-11-17, the user's ruling "yes to the rule"): legend-lite's
     * (the platform's own sources have theirs). Legend-engine's level -- its
     * refusals and its shapes -- is the parser's to define and the edge's to ask for, where the edge parses legend-engine's
     * protocol: no product parse is made at it. (1) Outside the parser and the edge nothing names
     * legend-engine's level. (2) The parsers' level-less text-to-JSON entries, which are legend-engine's
     * ({@code PmcdParser.parseDocument}/{@code parseModel}/{@code parseSections}, {@code SpecParser.parseLambda}/
     * {@code lambdaJson}), are reached outside the parser through the parse door's engine entries alone, and (3) those
     * ({@code door.Parse.engineDocumentJson}/{@code engineLambdaJson}) by the edge alone. A new caller is a ruling.
     */
    @Test
    void legendEnginesGrammarIsTheEdgesAlone() {
        java.util.Set<String> engineEntries = java.util.Set.of(
                "com.legend.parser.PmcdParser.parseDocument(java.lang.String)",
                "com.legend.parser.PmcdParser.parseDocument(java.lang.String, boolean)",
                "com.legend.parser.PmcdParser.parseModel(java.lang.String)",
                "com.legend.parser.PmcdParser.parseSections(java.lang.String)",
                "com.legend.parser.SpecParser.parseLambda(java.lang.String)",
                "com.legend.parser.SpecParser.lambdaJson(java.lang.String, boolean)");
        java.util.Set<String> edgeDoor = java.util.Set.of(
                "com.legend.door.Parse.engineRecords(java.lang.String)",
                "com.legend.door.Parse.engineDocumentJson(java.lang.String)",
                "com.legend.door.Parse.engineLambdaJson(java.lang.String)");
        java.util.List<String> bad = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : coreAndTheHostsDoors()) {
            String origin = c.getName().replaceAll("\\$.*$", "");
            boolean parser = origin.startsWith("com.legend.parser.");
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            boolean edge = origin.startsWith("com.legend.edge.") || origin.startsWith("com.legend.compat.");
            for (com.tngtech.archunit.core.domain.JavaFieldAccess a : c.getFieldAccessesFromSelf()) {
                if (!parser && !edge && a.getTargetOwner().getName().equals("com.legend.parser." + "GrammarLevel")
                        && a.getName().equals("LEGEND" + "_ENGINE")) {
                    bad.add(origin + " names legend-engine's grammar level");
                }
            }
            for (com.tngtech.archunit.core.domain.JavaMethodCall call : c.getMethodCallsFromSelf()) {
                String target = call.getTarget().getFullName().replace(",", ", ");
                if (!parser && engineEntries.contains(target)
                        && !(origin.equals("com.legend.door.Parse") && call.getOrigin().getName().startsWith("engine"))) {
                    bad.add(origin + "." + call.getOrigin().getName() + " calls " + target);
                }
                if (!edge && edgeDoor.contains(target)) {
                    bad.add(origin + "." + call.getOrigin().getName() + " calls " + target);
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), bad,
                "legend-engine's grammar is the edge's alone: the product has one grammar (J21, 2026-11-17)");
    }

    /** The kinds of static state the product may hold (the user's ruling of 2026-11-09: "do we want mutable state? fix
     *  all of it"): anything else is a constant -- immutable, or a registry sealed once its class initialised
     *  ({@code base.Sealed}). */
    private enum StaticKind {
        /** The run-time wall's thread-scoped depth (G4: proven at run time), the one thread-local of the product. */
        RUN_GUARD,
        /** A holder of the process's resources: the databases and sessions it keeps, a counter that names them. */
        RESOURCE,
        /** A memo of a pure function of constant inputs (the platform's tables, the boot model): an answer kept is the
         *  answer computed again. */
        CACHE,
        /** Measurement: a census's counters, samples and attribution label -- written by the product, read only by its
         *  own class's reports, never by a decision. */
        MEASUREMENT,
        /** A constant table held as an array for its speed (a digest's constants, a calendar's names): private, never
         *  written after its class initialised. */
        CONSTANT_ARRAY
    }

    /** THE STATIC STATE REGISTER (2026-11-09; until then {@code staticCollectionStateIsImmutableOrRegistered}, which saw
     *  collections alone -- an atomic, an array, a shared dialect, a session store passed it): every static field of the
     *  product holding a mutable object after its class initialised, by kind. Exact in both directions. */
    static final java.util.Map<String, StaticKind> STATIC_STATE = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.base.RunScope.DEPTH", StaticKind.RUN_GUARD),
            java.util.Map.entry("com.legend.base.RunScope.PLANNING", StaticKind.RUN_GUARD),
            // (RunScope.JUDGING: held for its callback guard, RunScope.callingBack, after RunScope.judging went with the
            // hold, the one-seam program's build 1, 2026-12-04 -- the field stays)
            java.util.Map.entry("com.legend.base.RunScope.JUDGING", StaticKind.RUN_GUARD),
            // 2026-11-12 (C1's second half, the C checkpoint's code audit SHOULD-FIX 4): the running execution's id, set
            // as a run enters and cleared as it closes -- the run scope's own state, beside its depth. Kept the same day
            // (the exec-id item, C4): it now holds the id the run's DOOR minted and passed in (RunScope.enter(id)), read
            // three calls deep by the statements' stamps and the trace; it mints none (execMakesNoValueOfItsOwn)
            java.util.Map.entry("com.legend.base.RunScope.EXECUTION", StaticKind.RUN_GUARD),
            // the databases the process keeps: the server's project databases, the plans' own and named ones
            java.util.Map.entry("com.legend.exec.PlanSessions.SHARED", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.NAMED", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.PROJECTS", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.ATTEMPTS", StaticKind.RESOURCE),
            // the current system database of each engine, leased per run (hole 2)
            java.util.Map.entry("com.legend.exec.SystemDatabase.CURRENT", StaticKind.RESOURCE),
            // a private in-memory database's unique name
            java.util.Map.entry("com.legend.exec.H2Connector.PRIVATE_IDS", StaticKind.RESOURCE),
            // the boot model compiled once; a bare name's referents and a built call's names over the platform's tables
            java.util.Map.entry("com.legend.Compiler.BOOT", StaticKind.CACHE),
            // a library's text compiled once a process, by its content (the timeseries branch's A5, docs/TS_V1_PROGRAM
            // A5; registered at main's merge (#92) into it, 2026-11-09): an answer kept is the answer computed again
            java.util.Map.entry("com.legend.Compiler.LIBRARIES", StaticKind.CACHE),
            java.util.Map.entry("com.legend.compiler.BareNames.REFERENTS", StaticKind.CACHE),
            java.util.Map.entry("com.legend.compiler.NameResolver.BUILT", StaticKind.CACHE),
            java.util.Map.entry("com.legend.diagnostics.Census.COUNTS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.diagnostics.Census.KEYED", StaticKind.MEASUREMENT),
            // (Census.FALLBACK_REASONS and the test runner's counts: TestCensus's since 2026-11-30, step 9, S8's
            // deferral -- re-pointed and one counter array split in two, not new state)
            java.util.Map.entry("com.legend.testexecutionplan.TestCensus.FALLBACK_REASONS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.TestCensus.COUNTS", StaticKind.MEASUREMENT),
            // the Arrow framer's constants (2026-11-09, the follow-up audit: //arrow_ipc joins the product's jars)
            java.util.Map.entry("com.legend.arrowipc.ArrowIpc.END", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.arrowipc.ZstdFrame.MAGIC", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.diagnostics.Census.UNPLANNED_ASSERTS", StaticKind.MEASUREMENT),
            // 2026-11-12 (E-1, the user's ruling: the lean-SQL sets' capture out of the product): the planner's one typed
            // observer, none in the product, a test harness's installed (com.legend.leansql.QueryCaptureListener)
            java.util.Map.entry("com.legend.planner.PlanningObserver$Installed.OBSERVER", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.base.Attribution.LABEL", StaticKind.MEASUREMENT),
            // (VerdictCensus's three, re-pointed 2026-11-30, step 9: the core's diagnostics until then)
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.CURRENT_FAMILY", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.SQL_CENSUS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.CHANNEL_SEEN", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.DISAGREE_SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_FORMS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_DECLINES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_SIDE_ROWS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_DECLINE_WITNESSES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.QUARANTINED_WALL_TESTS",
                    StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.probe.Shadow.SEEN", StaticKind.MEASUREMENT),
            // (com.legend.compat.SqlTextAtTheDoor.UNCLAIMED and .WHY: deleted 2026-12-04 by the one-seam program's build 1
            // and its second audit -- the door's recognition returns its reason as a value and counts it in the core's
            // census, diagnostics.Census, family SqlTextAtTheDoor.UNCLAIMED_CENSUS: A MOVE, not a shrink (the build's third
            // audit, 2026-12-04) -- the two rows' state, a count by reason, lives on in the core census's keyed family;
            // the net, two static fields of the door's own gone and one family of the census's existing keyed counts used)
            java.util.Map.entry("com.legend.probe.Shadow.TABLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.probe.Shadow.ROWS", StaticKind.MEASUREMENT),
            // (com.legend.compat.StableScanOrder.FIRINGS: 2026-11-30, step 8's part B's B9, carried by step 9, with its class; a shrink)
            java.util.Map.entry("com.legend.sql.dialect.SQLite.MONTHS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SQLite.DAYS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.MD5_K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.MD5_S", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.SHA256_K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.cache.Sha256.K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.cache.Sha256.H0", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.MONTHS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.WEEKDAYS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.WEEK_STARTS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.lexer.TokenStream.TOKEN_TYPES", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.DATA_TYPE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.OP_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.PLAN_NODE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.CONNECTION_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.DATASOURCE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.VS_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.ACTIVITY_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.ELEMENT_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.lowering.DateFormats.FORMAT_TOKENS", StaticKind.CONSTANT_ARRAY));

    /**
     * NO STATIC STATE BUT THE REGISTER'S (the user's ruling of 2026-11-09, "do we want mutable state? fix all of it"):
     * every static field of the product is read after its class initialised, and the object it holds is a constant --
     * immutable, a lambda, a record or an enum, or a registry sealed once built ({@code base.Sealed}) -- or a field of
     * {@link #STATIC_STATE}, by kind, and private (no other class reaches it: a census is read through its own reports,
     * never by a decision; a cache or a resource through its class's methods). The register is exact: an entry whose
     * field now holds a constant is stale.
     */
    @Test
    void staticStateIsConstantOrRegistered() throws Exception {
        java.util.List<String> violations = new java.util.ArrayList<>();
        java.util.Set<String> seen = new java.util.TreeSet<>();
        // the edge's classes too (W6, 2026-11-16: StableScanOrder's census moved to com.legend.edge, its own jar; the
        // class and its census went 2026-11-30, part B's B9, and the edge's classes stay checked)
        for (com.tngtech.archunit.core.domain.JavaClass jc : CORE_AND_EDGE_CLASSES) {
            Class<?> cls = loadedOrFound(jc.getName(), ArchitectureTest.class.getClassLoader(), violations);
            if (cls == null) {
                continue;
            }
            for (java.lang.reflect.Field f : cls.getDeclaredFields()) {
                if (!java.lang.reflect.Modifier.isStatic(f.getModifiers()) || f.isSynthetic()
                        || f.getType().isPrimitive()) {
                    continue;
                }
                String id = cls.getName() + "." + f.getName();
                f.setAccessible(true);
                String mutable = mutableObject(f.get(null), 0);
                StaticKind kind = STATIC_STATE.get(id);
                if (mutable == null) {
                    if (kind != null) {
                        violations.add(id + " is registered as " + kind + " but holds a constant (shrink the register)");
                    }
                    continue;
                }
                seen.add(id);
                if (kind == null) {
                    violations.add(id + " holds mutable state, " + mutable + " (make it constant, or register its kind)");
                } else if (!java.lang.reflect.Modifier.isPrivate(f.getModifiers())) {
                    violations.add(id + " (" + kind + ") is not private: another class could read or write it");
                }
            }
        }
        java.util.Set<String> gone = new java.util.TreeSet<>(STATIC_STATE.keySet());
        gone.removeAll(seen);
        for (String id : gone) {
            if (violations.stream().noneMatch(v -> v.startsWith(id + " "))) {
                violations.add(id + " is registered but no longer exists (shrink the register)");
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(violations.isEmpty(),
                "no static state but the register's (constant, sealed, or registered by kind):\n  "
                        + String.join("\n  ", violations));
    }

    /** Why {@code v} is mutable, or null for a constant. */
    static @com.legend.base.Nullable String mutableObject(@com.legend.base.Nullable Object v, int depth) {
        // (deep enough for a registry of registries: depth 4, the follow-up audit of 2026-11-09 -- 2 until then)
        if (v == null || depth > 4) {
            return null;
        }
        Class<?> k = v.getClass();
        String n = k.getName();
        if (v instanceof com.legend.base.Sealed.Seal seal) {
            return seal.sealed() ? null : "an unsealed registry " + n;
        }
        if (k.isArray()) {
            return java.lang.reflect.Array.getLength(v) == 0 ? null : "an array " + k.getComponentType().getName();
        }
        // a holder first: an atomic counter is a Number (the guard's own gap, found on its first Bazel run, 2026-11-09)
        if (n.startsWith("java.util.concurrent.atomic.") || v instanceof ThreadLocal<?>
                || v instanceof StringBuilder) {
            return "a holder " + n;
        }
        // the JDK's own mutable values (the follow-up audit, 2026-11-09)
        if (v instanceof java.util.Random || v instanceof java.util.BitSet || v instanceof java.util.Date
                || v instanceof java.util.Calendar) {
            return "a mutable value " + n;
        }
        // a record and a lambda are as constant as what they hold: their fields are looked at below (the follow-up
        // audit, 2026-11-09: a record holding a list, a lambda capturing one, passed until then)
        if (k.isEnum() || v instanceof String || v instanceof Number || v instanceof Boolean
                || v instanceof Character || v instanceof Class) {
            return null;
        }
        if (v instanceof java.util.Collection<?> || v instanceof java.util.Map<?, ?>) {
            return n.startsWith("java.util.ImmutableCollections") || n.startsWith("java.util.Collections$Unmodifiable")
                    || n.startsWith("java.util.Collections$Empty") || n.startsWith("java.util.Collections$Singleton")
                    ? null : "a collection " + n;
        }
        if (n.startsWith("java.") || n.startsWith("javax.") || n.startsWith("jdk.") || n.startsWith("sun.")) {
            return null;
        }
        // the product's own object: mutable if it has a field that is not final, or holds something mutable
        for (Class<?> x = k; x != null && x != Object.class; x = x.getSuperclass()) {
            for (java.lang.reflect.Field f : x.getDeclaredFields()) {
                if (java.lang.reflect.Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                if (!java.lang.reflect.Modifier.isFinal(f.getModifiers())) {
                    return "an object " + n + " (its field " + f.getName() + " is not final)";
                }
                try {
                    f.setAccessible(true);
                    String inner = mutableObject(f.get(v), depth + 1);
                    if (inner != null) {
                        return "an object " + n + " (its field " + f.getName() + ": " + inner + ")";
                    }
                } catch (ReflectiveOperationException | RuntimeException e) {
                    return "an object " + n + " (its field " + f.getName() + " unreadable: " + e + ")";
                }
            }
        }
        return null;
    }

    /**
     * <strong>THE PROGRAM IS PARSED ONCE.</strong> Protocol nodes
     * ({@code com.legend.protocol..}: value specifications, type expressions,
     * multiplicities) are constructed by the PARSER (text &rarr; protocol), by
     * the NORMALIZER (protocol &rarr; protocol, the pre-typing phase) and by the
     * protocol package's own helpers &mdash; nowhere else. A driver, a judge, a
     * generator or a resolver that spells Pure by hand in AST form injects a
     * program below the parser (user, 2026-09-22: "nothing can create protocol
     * except the one place that is allowed").
     *
     * <p>The compiler-layer desugaring sites that construct protocol today are
     * the MEASURED DEBT in {@link #PROTOCOL_DESUGAR_DEBT} (a typer that rewrites
     * syntax while typing; the driver wrapping parsed statements into a query
     * lambda; the test runners spelling a test call / a parameter let). Each row
     * only shrinks (a shrink is recorded in the same commit); a class absent from
     * the map constructs NONE. Counted from bytecode (every constructor call whose
     * target is a protocol class, lambdas included), never from text.
     */
    static final java.util.Map<String, Integer> PROTOCOL_DESUGAR_DEBT =
            new java.util.TreeMap<>(java.util.Map.ofEntries(
                    // MEASURED 2026-09-22 (the day the rule was pinned), 34 classes /
                    // 389 constructor calls. The typer and its checkers rewrite syntax
                    // while typing (the bulk); the driver wraps parsed statements into
                    // the query lambda (Compiler 2); the test runners spell the test
                    // call and a parameter let (2 + 2); the lineage and the model
                    // builder carry 2 + 4. Owed: each family moves into the parser or
                    // the normalizer, and its row goes to 0 in that commit. The
                    // driver's own hand-built view accessor (StatementExecutor, 4)
                    // was deleted the day this was pinned — it is not a row.
                    // RE-PINNED 2026-10-10 (L7 "resolve once" step 3): every AppliedFunction construction in
                    // compiler/, validation/ moved into Calls (179 by script, 25 by hand; the design note's
                    // §11); the rows below are the other protocol nodes those classes still build (lambdas,
                    // variables, column specs, collections) at the measured counts, shrink-only as before
                    java.util.Map.entry("com.legend.Compiler", 2),
                    java.util.Map.entry("com.legend.compiler.DerivedProps", 3),
                    java.util.Map.entry("com.legend.compiler.LiteralMapUnroll", 2),
                    java.util.Map.entry("com.legend.compiler.NameResolver", 30),
                    java.util.Map.entry("com.legend.compiler.StatementInline", 5),
                    java.util.Map.entry("com.legend.compiler.element.TypeClassifier", 1),
                    java.util.Map.entry("com.legend.compiler.spec.AlphaRename", 7),
                    java.util.Map.entry("com.legend.compiler.spec.CallShapes", 4),
                    // ADDED 2026-10-28 (PR #77's checks lane: two rows its S112 and S114 commits had grown, never run
                    // locally): a function generic over relations is expanded at each call, its parameters substituted,
                    // so its body's own column names are known only then -- ColumnHygiene renames them (a ColSpec, its
                    // array, a property read: 3; AlphaRename's binder rename at the same moment, the same shape) and
                    // ReadChecker typed `$r->read(~col)` by building the read `$r.col` (1). Neither could move before
                    // the typer while the expansion is the typer's (docs/SEMANTICS_REGISTER.md S112, S114).
                    // SHRUNK 2026-10-28 (the user, the same day: "fix this"): ReadChecker's row went -- it types the
                    // row and reads its column through Typer.rowColumn, the method `$r.col` itself types by, and
                    // builds nothing
                    java.util.Map.entry("com.legend.compiler.spec.ColumnHygiene", 3),
                    java.util.Map.entry("com.legend.compiler.spec.DistinctChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.EvalChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.ExtendChecker", 4),
                    java.util.Map.entry("com.legend.compiler.spec.FoldChecker", 3),
                    java.util.Map.entry("com.legend.compiler.spec.FromChecker", 2),
                    java.util.Map.entry("com.legend.compiler.spec.GroupByChecker", 18),
                    java.util.Map.entry("com.legend.compiler.spec.GroupLambdaAggs", 14),
                    java.util.Map.entry("com.legend.compiler.spec.IfChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.IsDistinctChecker", 3),
                    java.util.Map.entry("com.legend.compiler.spec.JoinChecker", 16),
                    java.util.Map.entry("com.legend.compiler.spec.JsonChecker", 11),
                    java.util.Map.entry("com.legend.compiler.spec.LambdaBodies", 3),
                    java.util.Map.entry("com.legend.compiler.spec.NewChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.Overloads", 2),
                    java.util.Map.entry("com.legend.compiler.spec.ProjectChecker", 15),
                    java.util.Map.entry("com.legend.compiler.spec.SortChecker", 8),
                    java.util.Map.entry("com.legend.compiler.spec.SourceSubst", 10),
                    java.util.Map.entry("com.legend.compiler.spec.StaticFold", 12),
                    // 58 -> 55 (2026-11-16, W1 of docs/records/d-plan-2026-11-16.md: D1.3's merge -- a TDS cell's text is
                    // one cellText call, the TDSNull desugar the edge's -- shrinkage, ratcheted down)
                    java.util.Map.entry("com.legend.compiler.spec.TdsDesugars", 55),
                    java.util.Map.entry("com.legend.compiler.spec.TdsNullForms", 1),
                    java.util.Map.entry("com.legend.compiler.spec.TypeAnnotations", 1),
                    java.util.Map.entry("com.legend.compiler.spec.Typer", 17),
                    // 2026-11-01 (docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md M3): the #TS model's facts -- a word's
                    // overloads and parameters (TsToPure.Overload, Parameter), records of the model's signatures that
                    // TsToPure reads, no program: the protocol package holds the #TS translator they are the input of
                    java.util.Map.entry("com.legend.compiler.spec.TsIslands", 2),
                    java.util.Map.entry("com.legend.lineage.ScanRelations", 2),
                    java.util.Map.entry("com.legend.model.MappingFromProtocol", 4),
                    java.util.Map.entry("com.legend.test.PureTestRunner", 2),
                    // com.legend.compat.ServiceTestRunner (2): gone from the scan 2026-11-16 (W1's merge of D1.4): the
                    // runner is //core:edge_service_tests, the compatibility edge's own library, outside core's classes
                    java.util.Map.entry("com.legend.validation.ValidateDesugar", 22)
            ));

    /** No name on the makers' lists is dead (the final audit, 2026-11-12: the step makers' list named six classes that
     *  made no step, any of which a new maker could have hidden in): each listed class, or one nested in it, calls a
     *  constructor of what its list makes. */
    @Test
    void everyLoadMakerOnTheListMakesOne() {
        java.util.Map<java.util.List<String>, String> lists = java.util.Map.of(
                LOAD_MAKERS, "com\\.legend\\.executionplan\\.ExecutionPlan\\$Load",
                SYSTEM_LOAD_STEP_MAKERS, "com\\.legend\\.executionplan\\.ExecutionPlan\\$LoadStep\\$.*");
        lists.forEach((names, made) -> {
            for (String name : names) {
                boolean makes = false;
                for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
                    if (c.getName().equals(name) || c.getName().startsWith(name + "$")) {
                        makes |= constructsAny(c, made);
                    }
                }
                org.junit.jupiter.api.Assertions.assertTrue(makes, name + " is on the makers' list of " + made
                        + " and makes none");
            }
        });
    }

    /** Exec makes no load and no load step: it runs the plan's (the wall's data half; P2, 2026-11-09). */
    @Test
    void execMakesNoLoad() {
        EXEC_MAKES_NO_LOAD.check(CORE_PROD_CLASSES);
    }

    /** The run side (core-layers' run-side libraries: exec, the test's run, the result library, and the base and
     *  switchboards they stand on), each package with its subpackages. */
    static final String[] RUN_SIDE = {"com.legend.exec..", "com.legend.testexec..", "com.legend.result..",
            "com.legend.base..", "com.legend.values..", "com.legend.cache..", "com.legend.diagnostics..",
            "com.legend.error.."};

    /** The plan's records that carry statement text: a statement, a target (its session statements), its settings and
     *  error read-back, a keyed node and its regions, an effect's script, a load and its steps, a test plan's
     *  savepoint. */
    static final String TEXT_CARRYING_RECORD = "com\\.legend\\.(executionplan\\.ExecutionPlan\\$(Sql|Target"
            + "|DatabaseSettings|Setting|RaiseReadBack|Keyed|Region|Effect\\$Script|Load|LoadStep(\\$.*)?)"
            + "|testexecutionplan\\.TestPlan\\$Verdicts\\$Savepoint)";

    /** The plan's text readers: a plan, or one of its records, made from JSON text. */
    static final String PLAN_TEXT_READER = "com\\.legend\\.(executionplan\\.PlanJson"
            + "|testexecutionplan\\.TestPlanJson)";

    /** What a plan reader makes that carries statement text: a plan, a test plan, or one of their text records. */
    static final String READ_PLAN_TEXT = "com\\.legend\\.(executionplan\\.ExecutionPlan"
            + "|testexecutionplan\\.TestPlan)|" + TEXT_CARRYING_RECORD;

    /** A plan, a test plan, or one of a plan's nodes: what a static that makes one returns. */
    static final String PLAN_OR_NODE = "com\\.legend\\.(executionplan\\.ExecutionPlan(\\$(Node|Sequence|TdsResult"
            + "|Keyed|Update|Check|Effect|Load|Constant))?|testexecutionplan\\.TestPlan)";

    /** The statics that make a plan or a node that the run side may call, each with why (the third re-audit's
     *  SHOULD-FIX 3, 2026-11-12). */
    static final java.util.Map<String, String> PLAN_MAKERS_THE_RUN_SIDE_CALLS = java.util.Map.of(
            "com.legend.executionplan.ExecutionPlan#reading",
            "wraps a node the plan holds -- the test plan's answer, for its shape (TestPlan#answerShape); an appeal's"
                    + " side read again after the body's run (Appeals.reader) until the one-seam program's build 1,"
                    + " 2026-12-04 -- as a plan of its own: no statement made, the node the plan's");

    /** Whether {@code c} is a class of the run side ({@link #RUN_SIDE}): its statics hand back the nodes they were
     *  handed (a side's statement, a run's plan), never make one. */
    static boolean onTheRunSide(com.tngtech.archunit.core.domain.JavaClass c) {
        for (String p : RUN_SIDE) {
            String pkg = p.substring(0, p.length() - 2);
            if (c.getPackageName().equals(pkg) || c.getPackageName().startsWith(pkg + ".")) {
                return true;
            }
        }
        return false;
    }

    /** {@code m} is its record's accessor of its own component: no parameter, and a field of its name and type. */
    static boolean isComponentAccessor(com.tngtech.archunit.core.domain.JavaCodeUnit m) {
        return m instanceof com.tngtech.archunit.core.domain.JavaMethod && m.getParameters().isEmpty()
                && m.getOwner().tryGetField(m.getName()).map(f -> f.getRawType().equals(m.getRawReturnType()))
                        .orElse(false);
    }

    /** THE RUN SIDE WRITES NO PLAN TEXT (the rule of {@link #theRunSideMakesNoPlanRecordThatCarriesText}). */
    static final com.tngtech.archunit.lang.ArchRule RUN_SIDE_MAKES_NO_PLAN_TEXT = noClasses()
            .that().resideInAnyPackage(RUN_SIDE)
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a constructor or a method of a plan record that"
                    + " carries statement text making another, or a plan read from its JSON") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    if (!(access.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget
                                    .CodeUnitAccessTarget unit)) {
                        return false;
                    }
                    String owner = access.getTargetOwner().getName();
                    // a plan, a test plan or a node made by a static (the third re-audit's SHOULD-FIX 3, 2026-11-12: a
                    // plan the run side made would carry statements it chose) -- a static of the plan's side, but those
                    // the run side may call, named with why; one that cannot be resolved is refused, never passed
                    if (unit.getRawReturnType().getName().matches(PLAN_OR_NODE)
                            && !onTheRunSide(access.getTargetOwner())
                            && unit.resolveMember().map(m -> m.getModifiers().contains(
                                    com.tngtech.archunit.core.domain.JavaModifier.STATIC)).orElse(true)
                            && !PLAN_MAKERS_THE_RUN_SIDE_CALLS.containsKey(owner + "#" + unit.getName())) {
                        return true;
                    }
                    if (owner.matches(PLAN_TEXT_READER)) {
                        // a plan READ from text on the run side (the re-audit's note 7, 2026-11-12): its statements are
                        // text the run made into a plan, the brand minted by the reader; the run side is handed its plan
                        // (a door reads one, the server's), and reads none
                        return unit.getName().startsWith("read") && unit.getRawReturnType().getName()
                                .matches(READ_PLAN_TEXT);
                    }
                    if (!owner.matches(TEXT_CARRYING_RECORD)) {
                        return false;
                    }
                    if (unit.getName().equals(com.tngtech.archunit.core.domain.JavaConstructor.CONSTRUCTOR_NAME)) {
                        return true;
                    }
                    // a method that returns such a record, static or not: a factory (Sql.of), or a record derived from
                    // the plan's (Sql.stamped, Sql.unstamped, Target.bare: none rewrites text today, and the run side
                    // calls none; the re-audit's note 7, 2026-11-12: until then a static factory alone) -- never the
                    // record's accessor of its own component (Keyed.keys, Sql.target), which reads the plan's. One
                    // that cannot be resolved is refused, never passed. (Load.canonical, the text a load's identity
                    // digests, returns a String no session is sent: exec verifies an identity with it.)
                    return unit.getRawReturnType().getName().matches(TEXT_CARRYING_RECORD)
                            && !unit.resolveMember().map(SystemArchitectureTest::isComponentAccessor).orElse(false);
                }
            })
            .as("the run side makes no plan record that carries statement text: a statement, a target, its settings and"
                    + " read-back, a keyed node, a region, a script, a load and a savepoint are the plan's, read from it"
                    + " -- never built, derived, nor read from the plan's JSON on the run side");

    /**
     * THE RUN SIDE MAKES NO PLAN RECORD THAT CARRIES TEXT (the C final audit's J2, 2026-11-12): the brand
     * ({@link #onlyThePlansReadersMintPlannedSql}) is minted by the plan's records, so a run-side class that built one
     * -- {@code ExecutionPlan.Sql.of}, a {@code Target} with session statements, a {@code DatabaseSettings} with a
     * read-back, a {@code RaiseReadBack} -- would mint a statement through it. No class of exec, the test's run, the
     * result library, base or the switchboards ({@link #RUN_SIDE}) calls a constructor or a static factory of one
     * ({@link #TEXT_CARRYING_RECORD}), by a call or a reference; a load and its steps are {@link #execMakesNoLoad}'s
     * too. Until then {@code PlanSessions.projectKey} built a {@code Target} to write a project database's key (now
     * {@code PlanJson.writeHeldDatabase}). {@link #theRunSideRuleBitesAPlantedPlanText} shows it bites.
     */
    @Test
    void theRunSideMakesNoPlanRecordThatCarriesText() {
        RUN_SIDE_MAKES_NO_PLAN_TEXT.check(CORE_PROD_CLASSES);
    }

    /** {@link #theRunSideMakesNoPlanRecordThatCarriesText} fails on a class of exec's package that builds a statement
     *  by its factory, one that constructs a target, and one that names a read-back's constructor by reference
     *  ({@code exec.PlantedPlanText}, test classes planted for this alone). */
    @Test
    void theRunSideRuleBitesAPlantedPlanText() {
        for (Class<?> planted : java.util.List.of(com.legend.exec.PlantedPlanText.Factory.class,
                com.legend.exec.PlantedPlanText.Constructs.class, com.legend.exec.PlantedPlanText.ByReference.class,
                // the re-audit's note 7, 2026-11-12: a record derived by an instance method, by call and by reference,
                // and a plan and a test plan read from JSON
                com.legend.exec.PlantedPlanText.Derives.class, com.legend.exec.PlantedPlanText.DerivesByReference.class,
                com.legend.exec.PlantedPlanText.ReadsAPlan.class, com.legend.exec.PlantedPlanText.ReadsATestPlan.class,
                // the third re-audit's SHOULD-FIX 3, 2026-11-12: a node read from JSON, and a plan made by a static
                com.legend.exec.PlantedPlanText.ReadsANode.class, com.legend.exec.PlantedPlanText.MakesAPlan.class)) {
            bites(RUN_SIDE_MAKES_NO_PLAN_TEXT, planted);
        }
        // and passes a class that reads the plan's records by their accessors alone
        RUN_SIDE_MAKES_NO_PLAN_TEXT.check(new ClassFileImporter().importClasses(
                com.legend.exec.PlantedPlanText.ReadsOnly.class));
    }

    @Test
    void protocolNodesAreConstructedOnlyByTheParserAndTheNormalizer() {
        java.util.Map<String, Integer> actual = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String pkg = c.getPackageName();
            if (pkg.equals("com.legend.parser") || pkg.startsWith("com.legend.parser.")
                    || pkg.equals("com.legend.normalizer") || pkg.startsWith("com.legend.normalizer.")
                    || pkg.equals("com.legend.protocol") || pkg.startsWith("com.legend.protocol.")
                    // the one builder of calls after the resolver (L7 "resolve once" step 3, 2026-10-10;
                    // callsAreBuiltOnlyByTheBuilder keeps every other constructor call of a call out)
                    || c.getName().equals("com.legend.compiler.spec.Calls")) {
                continue;
            }
            int n = 0;
            // a construction by a call or a reference (constructs; 2026-11-13, the orchestrator's completion B: no
            // protocol node is named by ::new outside these packages, so the pins did not move)
            for (com.tngtech.archunit.core.domain.JavaAccess<?> access : c.getAccessesFromSelf()) {
                String target = access.getTargetOwner().getPackageName();
                if (constructs(".*").test(access)
                        && (target.equals("com.legend.protocol") || target.startsWith("com.legend.protocol."))) {
                    n++;
                }
            }
            if (n > 0) {
                // nested and anonymous classes count against their top-level class
                actual.merge(c.getName().split("\\$")[0], n, Integer::sum);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(PROTOCOL_DESUGAR_DEBT, actual,
                "protocol-node construction outside the parser / normalizer / protocol"
                + " packages drifted: GROWTH is a new program spelled by hand below the"
                + " parser — build it in the parser or the normalizer instead; SHRINKAGE"
                + " means a desugaring site went home — ratchet the row down in the same"
                + " commit");
    }

    /**
     * ONE HOOK, ITS UPSTREAM SIDE THE EDGE'S (D's hook fold, 2026-11-16, agreed by D and E-Java: CompatForms, a second
     * road with a default, deleted; {@link com.legend.database.PlanStyle} the one hook): a class that implements the
     * plan style (or, until A2 of 2026-11-19 deleted it, printed legend-engine's text, EngineTextDialect), is the
     * compatibility edge's ({@code com.legend.edge}) -- the product's own style, {@code PlanStyle.PRODUCT}, is the one
     * other, and it refuses every upstream form by name. A product class that spelled upstream's forms would be a mode.
     */
    static java.util.List<String> upstreamSidesOutsideTheEdge(JavaClasses classes) {
        java.util.List<String> out = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            // and each test-planning facet's implementer (W9's judge half, 2026-11-16: the facets are the edge's)
            boolean facet = FACET_KINDS.stream().anyMatch(c::isAssignableTo);
            // (its EngineTextDialect clause went 2026-11-19 with the interface: A2 of the compatibility program, stage
            // A ratified by the user 2026-11-19, CP-4) (a guard moving down only: approved by the user 2026-11-19
            // ~20:45 ("Approved to move guards down"))
            // the style's one hook, its writers (build 4 of the one-edition program, 2026-12-04: until then the style
            // itself, an interface each door implemented; a record since, which no class implements)
            if (c.isInterface() || !(c.isAssignableTo(com.legend.database.PlanStyle.Writers.class) || facet)) {
                continue;
            }
            // (the product's own style, exactly its class, PlanStyle.PRODUCT's: gone with build 4 -- the product's
            // writers are a method reference, PlanStyle.PRODUCTS, which no class file implements)
            boolean product = false
                    // the product's own facet objects, each refusing or claiming nothing by name (the one-seam audit, 2026-12-03, the user's "we can do A": the product's own object where an absent hook was checked at each reader -- INTERIM under the one-seam goal (AGENTS.md): still a hook, its call sites counted by OneSeamLedgerTest and to collapse to one)
                    || PRODUCT_FACET_OBJECTS.contains(c.getName());
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            if (!product && !c.getPackageName().equals("com.legend.edge") && !c.getPackageName().equals("com.legend.compat")) {
                out.add(c.getName());
            }
        }
        java.util.Collections.sort(out);
        return out;
    }

    /** THE STYLES THE FACET TESTS HOLD ARE EVERY STYLE (the P2 checkpoint audit's S2, 2026-11-16):
     *  {@code PlanStyleFacetsTest.STYLES} names a class for each concrete {@link com.legend.database.PlanStyle}
     *  implementer in the product's and the edge's jars, so a new style is held to the closed facet list. */
    @Test
    void theFacetTestsHoldEveryStyle() {
        java.util.Set<String> implementers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (!c.isInterface() && c.isAssignableTo(com.legend.database.PlanStyle.class)) {
                implementers.add(c.getName());
            }
        }
        java.util.Set<String> held = new java.util.TreeSet<>();
        PlanStyleFacetsTest.STYLES.forEach(s -> held.add(s.getClass().getName()));
        org.junit.jupiter.api.Assertions.assertEquals(implementers, held,
                "a plan style the facet tests do not hold: add it to PlanStyleFacetsTest.STYLES");
    }

    /** A DOOR'S JUDGED ASSERT IS A PLAN EXTENSION (the one-seam program's build 1, 2026-12-04): every record a
     *  compatibility door hands its edge in a {@code TypedJudgedAtEdge} node ({@code TypedJudgedAtEdge.Judgment}) is
     *  also the test plan's {@code Extension}, which the edge's codec writes -- so the planner carries it into the plan as
     *  data, opaque ({@code JudgePlans.edgeRecord} refuses one that is not by name, at planning). The door's records are
     *  the measured ones: the corpus's SQL-text assert's alone. */
    @Test
    void aDoorsJudgedAssertIsAPlanExtension() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), judgmentsThatAreNoExtension(CORE_AND_EDGE_CLASSES),
                "a door's judged-assert record that the test plan cannot carry");
        java.util.List<String> records = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (!c.isInterface() && c.isAssignableTo(com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment.class)) {
                records.add(c.getName());
            }
        }
        java.util.Collections.sort(records);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("com.legend.compat.SqlTextAtTheDoor$Judged"),
                records, "the door's records: a new one is the user's, as a listed hook type of the door's input");
        // the rule bites a planted record that is no extension
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(planner.PlantedHostDoors.NoExtensionJudgment.class.getName()),
                judgmentsThatAreNoExtension(new ClassFileImporter().importClasses(
                        planner.PlantedHostDoors.NoExtensionJudgment.class)));
    }

    /** ONLY A COMPATIBILITY DOOR WRITES AN ASSERT FOR ITS EDGE TO JUDGE (the one-seam program's build 1 and its audit,
     *  2026-12-04, fix 9): no class outside {@code com.legend.compat} constructs {@code TypedJudgedAtEdge} (the node's
     *  own withers aside), by a call or a constructor reference; the rule bites a planted writer. */
    @Test
    void onlyACompatibilityDoorWritesTheJudgedAtEdgeNode() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), nodeWritersOutsideTheDoor(CORE_AND_EDGE_CLASSES),
                "a class outside compatibility that writes an assert for the edge to judge");
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(planner.PlantedHostDoors.WritesTheNode.class.getName()),
                nodeWritersOutsideTheDoor(new ClassFileImporter().importClasses(
                        planner.PlantedHostDoors.WritesTheNode.class)));
    }

    private static java.util.List<String> nodeWritersOutsideTheDoor(JavaClasses classes) {
        java.util.Set<String> out = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            if (c.getPackageName().equals("com.legend.compat")
                    || c.isEquivalentTo(com.legend.compiler.spec.typed.TypedJudgedAtEdge.class)) {
                continue;
            }
            for (var call : c.getConstructorCallsFromSelf()) {
                if (call.getTargetOwner().isEquivalentTo(com.legend.compiler.spec.typed.TypedJudgedAtEdge.class)) {
                    out.add(c.getName());
                }
            }
            for (var ref : c.getConstructorReferencesFromSelf()) {
                if (ref.getTargetOwner().isEquivalentTo(com.legend.compiler.spec.typed.TypedJudgedAtEdge.class)) {
                    out.add(c.getName());
                }
            }
        }
        return new java.util.ArrayList<>(out);
    }

    private static java.util.List<String> judgmentsThatAreNoExtension(JavaClasses classes) {
        java.util.List<String> out = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            if (!c.isInterface() && c.isAssignableTo(com.legend.compiler.spec.typed.TypedJudgedAtEdge.Judgment.class)
                    && !c.isAssignableTo(com.legend.testexecutionplan.Extension.class)) {
                out.add(c.getName());
            }
        }
        java.util.Collections.sort(out);
        return out;
    }

    /** The rule bites a planted test-planning facet outside the edge ({@code planner.PlantedHostDoors.Facet}: the
     *  planted SQL-text arm until 2026-12-04, gone with the arm, the one-seam program's build 1). */
    @Test
    void theHookRuleBitesAPlantedFacet() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(planner.PlantedHostDoors.Facet.class.getName()),
                upstreamSidesOutsideTheEdge(new ClassFileImporter().importClasses(planner.PlantedHostDoors.Facet.class)));
    }

    /** A rule held over core, the hosts' doors and the edge: its name (the test it was, which the docs cite), its check
     *  over an import, and the class planted in a host's package that it bites. */
    record HostDoorRule(String name, java.util.function.Consumer<JavaClasses> check, Class<?> planted) {
    }

    /** EVERY FACET HOOK, the rules' list: the test planner's plan texts ({@code testplan.UpstreamPlans}, which carries
     *  the seed SQL texts) -- installed in a run's options by the tests' harness's door alone, and implemented only in
     *  the edge's or compatibility's packages (the tests' harness's SQL-text assert arm, {@code testplan.EngineTestText},
     *  a second until 2026-12-04: gone with the arm, the one-seam program's build 1; and the core's step after inlining,
     *  {@code planner.AfterInlining}, which UpstreamPlans carried, a third until build 3 of the one-edition program
     *  deleted it whole, its commit Z, the same day; shrinks). Until 2026-12-03 (census
     *  C07a and C07b of the one-edition program) the list was the style's facets, {@code edge.PlanStyleFacets.KINDS}
     *  ({@code planner.UpstreamPlans}), and the arm, which left KINDS with step 9's S3 (2026-11-30). */
    /** The product's own objects of a test-planning facet kind ({@link #FACET_KINDS}): each refuses or claims nothing by
     *  name (the one-seam audit, 2026-12-03, the user's "we can do A": the product's own object where an absent hook was checked at each reader -- INTERIM under the one-seam goal (AGENTS.md): still a hook, its call sites counted by OneSeamLedgerTest and to collapse to one). */
    static final java.util.Set<String> PRODUCT_FACET_OBJECTS = java.util.Set.of("com.legend.testplan.NoUpstreamPlans");
    // (com.legend.testplan.NoEngineTestText: gone 2026-12-04 with the SQL-text arm, the one-seam program's build 1; a
    // shrink)

    static final java.util.List<Class<?>> FACET_KINDS = java.util.List.of(com.legend.testplan.UpstreamPlans.class);
    // (com.legend.planner.AfterInlining, the core's step after inlining: deleted with the step, build 3 of the one-edition program's commit Z, 2026-12-04;
    // a shrink)

    /** The test-planning facets' planted host implementers, one per kind of {@link #FACET_KINDS} (the relation
     *  text's gone 2026-11-25 with its facet, stage B's B2b S5c; the result envelope's 2026-11-30 with its facet, part
     *  B's B8a; shrinks). */
    static final java.util.Map<Class<?>, Class<?>> FACET_PLANTS = java.util.Map.of(
            com.legend.testplan.UpstreamPlans.class, planner.PlantedHostDoors.Facet.class);
            // (planner.AfterInlining's planted Step: gone with the step, build 3 of the one-edition program's commit Z, 2026-12-04; a shrink)
            // (testplan.EngineTestText's planted TestText: gone 2026-12-04 with the arm, the one-seam program's build 1;
            // a shrink)
            // (lowering.PureOnlyTexts: gone 2026-12-02 with its facet, L4 of the one-edition program, census C08; a
            // shrink)

    /**
     * THE RULES OVER THE HOSTS' DOORS (the GUARD stream's C.5, 2026-11-17; one table since the C.5 review's MUST-FIX
     * the same day: five tests each held its rule over its own import, and reverting one import turned nothing red):
     * each row holds over core, the hosts' authored doors and the edge ({@link #theHostDoorRulesHold}, one import) and
     * bites its planted host-package class ({@link #theWidenedRulesBiteAPlantedHostDoor}, which pins the rows' names).
     * A row out of the import is out of the bite.
     */
    static java.util.List<HostDoorRule> hostDoorRules() {
        java.util.List<HostDoorRule> out = new java.util.ArrayList<>();
        // G5 at the hosts' doors: the edge is the edge's to call (the boundary's D-1 exception went 2026-11-17, the
        // GUARD stream's C.5: its pure/v1 halves moved to the edge's EdgeBoundary with the census's A1; the native query
        // store and the query-store page went to the edge with A2 and A3)
        out.add(new HostDoorRule("theHostsDoorsReachNoEdge", PRODUCT_REACHES_NO_EDGE::check,
                planner.PlantedHostEdgeReach.class));
        out.add(new HostDoorRule("dialectsAreTheProductsOrTheEdges", DIALECTS_ARE_THE_PRODUCTS_OR_THE_EDGES::check,
                planner.PlantedHostDoors.Dialect.class));
        for (Class<?> kind : FACET_KINDS) {
            Class<?> planted = FACET_PLANTS.get(kind);
            if (planted == null) {
                throw new IllegalStateException("a facet kind with no planted host implementer: " + kind.getName());
            }
            out.add(new HostDoorRule("onlyTheEdgeImplementsAStylesFacet " + kind.getSimpleName(),
                    facetImplementersAreTheEdges(kind, PRODUCT_FACET_OBJECTS)::check, planted));
        }
        out.add(new HostDoorRule("onlyTheEdgeCallsTheSpellingDoors", SYSTEM_ONLY_THE_EDGE_CALLS_THE_SPELLING_DOORS::check,
                planner.PlantedHostDoors.Spells.class));
        out.add(new HostDoorRule("reflectionIsBannedInProduction", REFLECTION_BANNED::check,
                planner.PlantedHostDoors.Reflects.class));
        out.add(new HostDoorRule("onlyTheEdgeImplementsTheHooksUpstreamSide", classes -> org.junit.jupiter.api.Assertions
                .assertEquals(java.util.List.of(), upstreamSidesOutsideTheEdge(classes), "a plan style or an engine-text"
                        + " printer outside com.legend.edge: upstream's forms are the edge's"),
                planner.PlantedHostDoors.Writers.class));
        return out;
    }

    /** Every rule of {@link #hostDoorRules} holds over core, the hosts' doors and the edge, read once. */
    @Test
    void theHostDoorRulesHold() {
        JavaClasses classes = coreAndTheHostsDoors();
        // the rules read the hosts' doors, not core alone (where every row would pass unseen)
        for (String door : java.util.List.of("planner.Boundary", "planner.JvmMain", "planner.ZoneMain",
                "com.legend.nativelib.Compiler")) {
            org.junit.jupiter.api.Assertions.assertTrue(classes.contain(door), "the rules read " + door);
        }
        java.util.List<String> failed = new java.util.ArrayList<>();
        for (HostDoorRule rule : hostDoorRules()) {
            try {
                rule.check().accept(classes);
            } catch (AssertionError e) {
                failed.add(rule.name() + ": " + e.getMessage());
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), failed);
    }

    /** Each rule of {@link #hostDoorRules} bites its planted class, which is in a host's package ({@code planner}): a
     *  failure naming the class, never the empty selection's (ArchUnit fails a rule that checks no class, so a selector
     *  that missed the host's package would pass a bare assertThrows -- found by C.5's own mutation run). The rows are
     *  pinned by name: one dropped is a rule out of the import. */
    @Test
    void theWidenedRulesBiteAPlantedHostDoor() {
        java.util.Set<String> names = new java.util.TreeSet<>();
        for (HostDoorRule rule : hostDoorRules()) {
            names.add(rule.name());
            org.junit.jupiter.api.Assertions.assertTrue(rule.planted().getName().startsWith("planner."),
                    rule.name() + "'s planted class is in a host's package: " + rule.planted().getName());
            AssertionError failed = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                    () -> rule.check().accept(new ClassFileImporter().importClasses(rule.planted())), rule.name());
            org.junit.jupiter.api.Assertions.assertTrue(failed.getMessage().contains(rule.planted().getName()),
                    rule.name() + " does not name its planted " + rule.planted().getName() + ": " + failed.getMessage());
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(java.util.Set.of(
                "theHostsDoorsReachNoEdge", "dialectsAreTheProductsOrTheEdges",
                "onlyTheEdgeImplementsAStylesFacet UpstreamPlans",
                // (onlyTheEdgeImplementsAStylesFacet AfterInlining: gone with the step, build 3 of the one-edition
                // program's commit Z, 2026-12-04; a shrink)
                // (onlyTheEdgeImplementsAStylesFacet EngineTestText: gone with the arm, the one-seam program's build 1,
                // 2026-12-04; a shrink)
                "onlyTheEdgeCallsTheSpellingDoors", "reflectionIsBannedInProduction",
                "onlyTheEdgeImplementsTheHooksUpstreamSide")), names, "the rules over the hosts' doors");
    }

    /** The rule bites the style's writers implemented outside the edge and compatibility ({@link PlantedUpstreamWriters};
     *  build 4 of the one-edition program, 2026-12-04: a planted plan style until then, {@code PlantedUpstreamStyle}). */
    @Test
    void theHookRuleBitesAPlantedStyle() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(PlantedUpstreamWriters.class.getName()),
                upstreamSidesOutsideTheEdge(new ClassFileImporter().importClasses(PlantedUpstreamWriters.class)));
    }

    /**
     * WHO MAKES CONNECTION DATA (build 4 of the one-edition program, 2026-12-04, condition 1a of spike A2's audit): the
     * plan style is a record anyone can construct, so the rule that held a style to the edge by its implementers
     * (above) holds it by its makers. Its constructors are called by the record itself and by the edge alone
     * ({@code com.legend.edge}: legend-engine's connection data, {@code PureText}), so no product class can build
     * legend-engine's values; its writers are replaced ({@code withWriters}) by compatibility alone
     * ({@code com.legend.compat}: the tests' harness's DuckDB and Postgres, {@code HarnessText}). Read from the compiled
     * classes, a constructor reference and a method reference counted as calls.
     */
    static java.util.List<String> connectionDataMadeOutsideItsMakers(JavaClasses classes) {
        java.util.List<String> out = new java.util.ArrayList<>();
        String style = com.legend.database.PlanStyle.class.getName();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            String top = c.getName().split("\\$")[0];
            String pkg = c.getPackageName();
            for (com.tngtech.archunit.core.domain.JavaAccess<?> a : c.getAccessesFromSelf()) {
                if (!a.getTargetOwner().getName().equals(style) || top.equals(style)) {
                    continue;
                }
                String name = a.getTarget().getName();
                if (name.equals("<init>") && !pkg.equals("com.legend.edge")) {
                    out.add(top + " makes connection data");
                } else if (name.equals("withWriters") && !pkg.equals("com.legend.compat")) {
                    out.add(top + " hands connection data writers");
                }
            }
        }
        return out.stream().distinct().sorted().toList();
    }

    /** THE EDGE'S CONNECTION DATA, derived from the classes (the audit of build 4, fix 4: a list kept by hand would miss
     *  a new constant): every static field typed {@code PlanStyle} that a class of the edge ({@code com.legend.edge}) or
     *  of compatibility ({@code com.legend.compat}) declares -- since build 4 {@code PureText.EDGE_CONNECTION} and the
     *  harness's {@code HarnessText.HARNESS_CONNECTION} -- as "owner.field"; and {@link #CONNECTION_DATA_METHODS}, the
     *  edge's methods that hand a door a writer of that data. */
    static java.util.Set<String> connectionData(JavaClasses classes) {
        java.util.Set<String> out = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            String pkg = c.getPackageName();
            if (!(pkg.equals("com.legend.edge") || pkg.equals("com.legend.compat"))) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                if (f.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.STATIC)
                        && f.getRawType().isEquivalentTo(com.legend.database.PlanStyle.class)) {
                    out.add(c.getName() + "." + f.getName());
                }
            }
        }
        out.addAll(CONNECTION_DATA_METHODS);
        return out;
    }

    /** The edge's methods that hand a door a writer of its connection data: {@code PureText.dialect} (a database's
     *  dialect as legend-engine's connection data writes it). */
    static final java.util.Set<String> CONNECTION_DATA_METHODS = java.util.Set.of("com.legend.edge.PureText.dialect");

    /** The doors' admits: each types the code it is handed in its door's edition ({@code TypedQuery.inEdition}). */
    static final java.util.Set<String> ADMITS = java.util.Set.of("com.legend.edge.EngineComparisons.query",
            "com.legend.edge.EngineComparisons.asTheDatabases", "com.legend.edge.PureComparisons.asPures",
            "com.legend.compat.UpstreamTestBodies.admitted", "com.legend.compat.UpstreamTestBodies.admittedForPure",
            "com.legend.compat.EngineProjectAudience.read");

    /** The classes that read connection data and admit nothing, each with its reason: the data's owners, and the one
     *  door that runs only what another admitted. */
    static final java.util.Map<String, String> READS_WITHOUT_ADMITTING = java.util.Map.of(
            "com.legend.edge.PureText", "declares legend-engine's connection data",
            "com.legend.compat.HarnessText", "derives the harness's copies, the same data with its writers",
            "com.legend.edge.EdgeServer", "its runner runs the pure/v1 routes' queries, each admitted by those routes"
                    + " (PureV1Routes, EngineComparisons.query) before it is handed over; the runner is its only reader",
            // found when the list was derived from the classes and PureText.dialect counted as a read (the audit of
            // build 4, fix 4): legend-engine's plan text, which wrote the SQL a plan's text shows in legend-engine's
            // dialect for a query some door already admitted -- it types no code. Narrowed 2026-12-04 with the merge of
            // build 4 into build 3 of the one-edition program (the user's ruling "Okay we can delete the second
            // PlanGen"): the plan text is deleted; what is left reads the dialect for legend-engine's seed SQL and a
            // deprecated toDDL generator's text. (com.legend.edge.EngineAllocations, the plan text's allocations, left
            // this list the same day: deleted; a shrink)
            "com.legend.edge.EnginePlans", "writes legend-engine's seed SQL and a deprecated toDDL generator's text"
                    + " (PureText.dialect for their SQL) for a body the harness's door admitted; it types no code");

    /**
     * EVERY DOOR ADMITS (build 4 of the one-edition program, 2026-12-04, condition 1b of spike A2's audit): until build 4
     * the planner refused a query typed in an edition other than its style's ({@code PlanEnv.refuseAnothersEdition}), a
     * safety net that caught a door which planned with legend-engine's connection data and never typed the code in its
     * edition. The style carries no edition now; this holds the door instead: a class that reads the edge's connection
     * data ({@link #connectionData}, derived from the classes; a read is a field read or a call of one of its methods)
     * also calls one of the admits ({@link #ADMITS}), or is named with its reason ({@link #READS_WITHOUT_ADMITTING}).
     * Which edition the admit types in is {@code edge.DoorEditionsTest}'s (the audit of build 4, fix 1).
     *
     * <p>What it measures, and no more: that the class calls an admit, not that every path through it does, nor that
     * the admit comes before the plan. And what it does not see: connection data reached through an accessor or a
     * parameter rather than read from its field -- {@code HarnessDoor.bodyStyle()}, {@code HarnessDoor.style(harness)},
     * {@code Harness.style}, a style handed in through {@code ExecuteOptions.withStyle} -- whose holder is the class that
     * read the field (HarnessDoor's constants, which call their admits), not the class that plans with it.
     */
    static java.util.List<String> doorsThatReadConnectionDataAndAdmitNothing(JavaClasses classes,
            java.util.Set<String> data) {
        java.util.Map<String, boolean[]> seen = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            String top = c.getName().split("\\$")[0];
            for (com.tngtech.archunit.core.domain.JavaAccess<?> a : c.getAccessesFromSelf()) {
                String target = a.getTargetOwner().getName() + "." + a.getTarget().getName();
                boolean[] readsAdmits = seen.computeIfAbsent(top, k -> new boolean[2]);
                readsAdmits[0] |= data.contains(target) && (a instanceof com.tngtech.archunit.core.domain.JavaFieldAccess
                        || CONNECTION_DATA_METHODS.contains(target));
                readsAdmits[1] |= ADMITS.contains(target);
            }
        }
        java.util.List<String> out = new java.util.ArrayList<>();
        seen.forEach((top, ra) -> {
            if (ra[0] && !ra[1] && !READS_WITHOUT_ADMITTING.containsKey(top)) {
                out.add(top + " reads connection data and admits nothing");
            }
        });
        return out;
    }

    @Test
    void connectionDataIsMadeByTheEdgeAndEveryDoorThatReadsItAdmits() {
        // the rules read the doors, not the core alone (where both would pass unseen): every datum, admit and named
        // reader is a member the imported classes declare
        java.util.Set<String> data = connectionData(CORE_AND_EDGE_CLASSES);
        // the derived list holds the edge's and the harness's constants, so the derivation read the right packages
        org.junit.jupiter.api.Assertions.assertTrue(data.containsAll(java.util.Set.of(
                "com.legend.edge.PureText.EDGE_CONNECTION", "com.legend.compat.HarnessText.HARNESS_CONNECTION")), data
                .toString());
        for (String member : java.util.stream.Stream.concat(data.stream(), ADMITS.stream()).toList()) {
            int dot = member.lastIndexOf('.');
            com.tngtech.archunit.core.domain.JavaClass owner = CORE_AND_EDGE_CLASSES.get(member.substring(0, dot));
            String name = member.substring(dot + 1);
            org.junit.jupiter.api.Assertions.assertTrue(owner.tryGetField(name).isPresent()
                    || owner.getMethods().stream().anyMatch(m -> m.getName().equals(name)), "no member " + member);
        }
        READS_WITHOUT_ADMITTING.keySet().forEach(n -> org.junit.jupiter.api.Assertions.assertTrue(
                CORE_AND_EDGE_CLASSES.contain(n), "no class " + n));
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(),
                connectionDataMadeOutsideItsMakers(CORE_AND_EDGE_CLASSES), "connection data made outside the edge, or"
                        + " writers handed it outside compatibility");
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(),
                doorsThatReadConnectionDataAndAdmitNothing(CORE_AND_EDGE_CLASSES, data), "a door plans with legend-engine's"
                        + " connection data and never admits the code: admit it first (EngineComparisons.query,"
                        + " UpstreamTestBodies.admitted, ...) so it is typed in the door's edition");
    }

    @Test
    void theConnectionDataRulesBiteAPlantedMakerAndDoor() {
        JavaClasses planted = new ClassFileImporter().importClasses(
                com.legend.testexec.PlantedConnectionDataMaker.class, com.legend.testexec.PlantedUnadmittedDoor.class,
                com.legend.testexec.PlantedUnadmittedDoor.Writer.class);
        java.util.Set<String> data = connectionData(CORE_AND_EDGE_CLASSES);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(
                "com.legend.testexec.PlantedConnectionDataMaker hands connection data writers",
                "com.legend.testexec.PlantedConnectionDataMaker makes connection data"),
                connectionDataMadeOutsideItsMakers(planted));
        // a field read, and a call of the edge's dialect (its nested Writer, counted against the top class)
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(
                "com.legend.testexec.PlantedUnadmittedDoor reads connection data and admits nothing"),
                doorsThatReadConnectionDataAndAdmitNothing(planted, data));
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(
                "com.legend.testexec.PlantedUnadmittedDoor reads connection data and admits nothing"),
                doorsThatReadConnectionDataAndAdmitNothing(new ClassFileImporter().importClasses(
                        com.legend.testexec.PlantedUnadmittedDoor.Writer.class), data));
    }

    /**
     * R1 OF ITEM 3 (docs/records/compat-assert-records-2026-11-21.md section 6, S5, 2026-11-23): THE DATABASE JUDGE IS
     * LITE'S FLOW'S ALONE. Its classes -- the verdict statements' builder, the judge's planners, its batch, its run's
     * reader and the root loops -- reach no class of the compatibility edge and no style's two-form table: the host
     * judge is the only judge in compatibility (rule 4 of the compatibility program's rules of record, the user's words
     * of 2026-11-19), so nothing the database judge plans or reads may depend on an audience. HostOnlyCompatibilityTest
     * holds the run half (a compatibility style refuses the database judge by name); this holds the code half.
     */
    @Test
    void theDatabaseJudgeReachesNoEdge() {
        // the database judge's classes, by name (their nested classes with them); a literal, so GuardNamesExistTest
        // reads it (S6's round, 2026-11-23: a name handed in went unread)
        theDatabaseJudgeReachesNoEdgeRule(noClasses().that().haveNameMatching("com\\.legend\\.("
                // VerdictSql the test planner's since step 9's S10 (2026-11-30; the lowering's until then): a path move
                + "testplan\\.(DatabaseJudge|DatabaseAsserts|VerdictBatch|VerdictSql)|testexec\\.(DatabaseVerdicts|RootLoops))(\\$.*)?"))
                .check(CORE_PROD_CLASSES);
    }

    static com.tngtech.archunit.lang.ArchRule theDatabaseJudgeReachesNoEdgeRule(
            com.tngtech.archunit.lang.syntax.elements.GivenClassesConjunction judge) {
        // transitively, and the plan style's audience channel itself -- asking a style for a facet or a two-form table
        // (the audit of 8477c703: the rule read direct dependencies alone, and named no call)
        return judge
            // compatibility's package as the edge's (step 9's S11, 2026-11-30: the edge's package until then; a rename)
            .should().transitivelyDependOnClassesThat().resideInAnyPackage("com.legend.edge..", "com.legend.compat..")
            // (a plan style asked for a facet or a two-form table, and a reach of edge.PlanStyleFacets, the closed list
            // of the two-form kinds: gone with twoForm and the list, build 4 of the one-edition program, 2026-12-04 -- the style is connection data and asks
            // nothing; the edge's and compatibility's packages above hold the rest)
            .because("the database judge is lite's flow's alone: the host judge is the only judge in compatibility"
                    + " (item 3's R1)");
    }

    /** R1 bites: a planted class matched as a judge class that reaches the edge is caught. */
    @Test
    void theDatabaseJudgeRuleBitesAPlantedReach() {
        var planted = new ClassFileImporter().importClasses(PlantedStyleReach.class);
        org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class, () -> theDatabaseJudgeReachesNoEdgeRule(
                noClasses().that().belongToAnyOf(PlantedStyleReach.class)).check(planted));
    }

    /** A class that reaches the edge's connection data, as a database judge class must not (build 4 of the one-edition
     *  program, 2026-12-04: until then the style's two-form table, edge.PlanStyleFacets, deleted with the kinds). */
    static final class PlantedStyleReach {
        static Object styles() {
            return com.legend.edge.PureText.EDGE_CONNECTION;
        }
    }
}
