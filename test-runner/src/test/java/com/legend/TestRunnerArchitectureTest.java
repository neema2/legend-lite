// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

/**
 * THE TEST RUNNER'S OWN ARCHITECTURE RULES (step 9's S6, 2026-11-30; docs/records/step-9-PLAN-2026-11-28.md, S6): the
 * rules whose subject is the test runner alone -- the body driver's and the test planner's one caller, the test's run
 * reaching no planning library, the door the one class that sees both halves, the host judge's instruments reached
 * from the verdict seam alone -- moved out of the core's {@code ArchitectureTest} with their words and their bite, and
 * judged over the test runner's own jars ({@code -Dlegend.product.jars}, {@code //test-runner:jars}, in
 * {@code //test-runner:guardrails}). The core's classes reach none of these subjects (the core's rule
 * {@code ArchitectureTest.theCoreReachesNoTestMachinery}, and the build), so the test runner's jars are every class a
 * rule here can find. Each rule keeps the dated notes it had in the core.
 */
class TestRunnerArchitectureTest {

    /** The test runner's classes: the jars of {@code //test-runner:jars} (the test planner, the test plan, the test's
     *  run, the Pure test runner, the test door). */
    private static final JavaClasses RUNNER_CLASSES = importJars("legend.product.jars");

    private static JavaClasses importJars(String property) {
        java.util.List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed(property)) {
                jars.add(new java.util.jar.JarFile(jar.toFile()));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }

    /** {@code c}'s top-level class's name: a nested class's is its top-level class's, an array's its element's. */
    private static String topLevel(com.tngtech.archunit.core.domain.JavaClass c) {
        String name = c.getBaseComponentType().getName();
        int nested = name.indexOf('$');
        return nested < 0 ? name : name.substring(0, nested);
    }

    /** The import holds the test runner: its five libraries' anchor classes are in it (a rule over an empty or a
     *  partial import would pass, reading nothing -- the S6 risk the plan names). */
    @Test
    void theImportIsTheTestRunner() {
        for (String anchor : java.util.List.of("com.legend.testplan.TestPlanner", "com.legend.testexec.TestRunner",
                "com.legend.testexecutionplan.TestPlan", "com.legend.test.PureTestRunner", "com.legend.testdoor.TestExecution")) {
            org.junit.jupiter.api.Assertions.assertTrue(RUNNER_CLASSES.contain(anchor), "the test runner's import lacks "
                    + anchor);
        }
    }

    /**
     * <strong>The driver has one caller (step C, D73, 2026-10-30; the router between them since the
     * test-is-the-product plan's M5, 2026-11-01, the M5 audit's S5).</strong> {@code BodyDriver} was package-private
     * by design while it shared the root package with the execution door; the driver's machinery is its own package
     * now ({@code com.legend.driver}). The execution door ({@code TestExecution.runProgram}) calls the body router
     * ({@code TestPlanner}), which runs a body of a moved class on the program road and walks every other with the
     * body driver: the walk is reached from the driver package alone, and the router from the door alone.
     */
    @Test
    void theDriverHasOneCaller() {
        // slice 5 (2026-11-09): the driver package is deleted; the body driver's planning environment is the test
        // planner's, its run the test's run's, each entry the door's alone
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testplan")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.BodyDriver(\\$.*)?")
            .as("step C, M5: the body driver's planning environment is the test planner's alone")
            .check(RUNNER_CLASSES);
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testplan")
            .and().doNotHaveFullyQualifiedName("com.legend.testdoor.TestExecution")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.TestPlanner(\\$.*)?")
            .as("M5: the test planner is the test door's alone (TestExecution.planBody, planProgram)")
            .check(RUNNER_CLASSES);
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testexec")
            .and().doNotHaveFullyQualifiedName("com.legend.testdoor.TestExecution")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testexec\\.TestRunner(\\$.*)?")
            .as("slice 5: the test's run is the test door's alone (TestExecution.runBody)")
            .check(RUNNER_CLASSES);
    }

    /** THE READER OF H2'S TEXT IS THE TEST PLANNER'S ALONE (the setup-SQL build, 2026-12-05; the spike audit's 1a and
     *  1b): {@code testplan.SetupTextReader} is reached from {@code testplan.ForeignSql} alone, which only the test planner's
     *  effect and seed planning call -- never a second SQL reader of the product. ForeignSql's nested classes (its
     *  {@code Body}, its {@code Placed} records) are ForeignSql: the exemption names them, never another class (ruling
     *  7's build, 2026-12-05, which moved a body's statements into {@code ForeignSql.Body}; the confirming audit's
     *  note, the same day). */
    @Test
    void theReaderOfSetupTextIsTheTestPlannersAlone() {
        noClasses()
            .that().haveNameNotMatching("com\\.legend\\.testplan\\.ForeignSql(\\$.*)?")
            .and().haveNameNotMatching("com\\.legend\\.testplan\\.SetupTextReader(\\$.*)?")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.SetupTextReader(\\$.*)?")
            .as("the setup-SQL build: the reader of a test's setup text is reached through ForeignSql alone")
            .check(RUNNER_CLASSES);
        noClasses()
            .that().haveNameNotMatching("com\\.legend\\.testplan\\.(EffectPlanner|TestKinds|ForeignSql)(\\$.*)?")
            // ForeignSql's nested classes too: its Body is ForeignSql (the final audit of the setup-SQL build, 2026-12-06)
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.ForeignSql(\\$.*)?")
            .as("the setup-SQL build: a test's raw setup SQL is routed by the effect and seed planning alone")
            .check(RUNNER_CLASSES);
    }

    /**
     * <strong>THE PLAN/RUN SPLIT, HARD (the plan-as-data design's slice 5, docs/PLAN_AS_DATA_2026_11_07.md section 11,
     * 2026-11-09).</strong> Until slice 5 a report-mode test measured the crossings between the halves and pinned them,
     * shrink-only (278 at its last measure); the package split took them to zero, and these rules keep them there. R1:
     * the test's run ({@code com.legend.testexec}) reaches only the run's libraries and the plan's records -- an
     * allow-list, so a planning library added later is refused too.
     */
    @Test
    void theRunReachesNoPlanning() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.testexec")
            .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "com.legend.base..",
                    "com.legend.diagnostics", "com.legend.error", "com.legend.exec", "com.legend.executionplan",
                    "com.legend.json..", "com.legend.result..", "com.legend.sql", "com.legend.testexecutionplan",
                    "com.legend.testexec", "com.legend.values..")
            .as("R1, slice 5: the test's run reaches no planning library")
            .check(RUNNER_CLASSES);
    }

    /** R3 (slice 5, 2026-11-09): only the test door ({@code com.legend.testdoor.TestExecution}, its own library since the doors'
     *  split the same day) sees both halves -- no other class depends on both the test's planner and the test's run. */
    @Test
    void onlyTheDoorSeesBothHalves() {
        java.util.Set<String> both = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : RUNNER_CLASSES) {
            boolean plans = false;
            boolean runs = false;
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                String pkg = d.getTargetClass().getBaseComponentType().getPackageName();
                plans |= pkg.equals("com.legend.testplan");
                runs |= pkg.equals("com.legend.testexec");
            }
            if (plans && runs && !topLevel(c).equals("com.legend.testdoor.TestExecution")) {
                both.add(c.getName());
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(both.isEmpty(), "R3: a class other than the door depends on both"
                + " the test's planner and the test's run: " + both);
    }

    /** The rule repointed by the edge audit's K16 (2026-11-17) bites a planted product class that reads a canonical
     *  instrument outside the verdict seam ({@code planner.PlantedVerdictReach}); the failure names the planted class.
     *  (Its twin for S144, json-simple's grammar, left with its subject 2026-11-24, B3 step 2.) */
    @Test
    void theRepointedJudgeRulesBite() {
        JavaClasses planted = new ClassFileImporter().importClasses(com.legend.planner.PlantedVerdictReach.class);
        org.junit.jupiter.api.Assertions.assertEquals(1, planted.size(), "the planted class is imported");
        for (com.tngtech.archunit.lang.ArchRule rule : java.util.List.of(hostVerdictRule())) {
            AssertionError e = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                    () -> rule.check(planted), rule.getDescription());
            org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("com.legend.planner.PlantedVerdictReach"),
                    rule.getDescription() + ": " + e.getMessage());
        }
    }

    @Test
    void hostVerdictIsReachableOnlyFromTheVerdictSeam() {
        hostVerdictRule().check(RUNNER_CLASSES);
    }

    static com.tngtech.archunit.lang.ArchRule hostVerdictRule() {
        return noClasses()
            .that().doNotHaveFullyQualifiedName("com.legend.testplan.AssertVerdicts")
            // task #27 (2026-09-21): the verdict seam's two arms — the host judge
            // (Java compare over database rows) and the database judge (the verdict
            // statement) — split out of the router
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.HostJudge")
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.DatabaseJudge")
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.AssertErrorNative")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.PureAsserts")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.TdsCompare")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.CanonicalForm")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.CanonicalDivergence")
            // the four's own nested classes (CanonicalForm$Result's variants implement it; PureAsserts has none)
            .and().haveNameNotMatching("com\\.legend\\.testexec\\.(CanonicalForm|CanonicalDivergence|Equality)\\$.*")
            // THE SEAM'S RUN HALF (measured 2026-11-17, when the rule was repointed from the deleted judge package -- the
            // edge audit's K16): since slice 5 (2026-11-09) the judges are planned in testplan and run in testexec, and
            // these are the run's judges -- the host judge's judgments, an assert's run, the database judge's verdicts --
            // and the host forms that say how the host judge compares numbers across kinds (a hook, HOOK-RULED)
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.HostJudgments")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.AssertRuns")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.DatabaseVerdicts")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.LiteHostForms")
            // the host judge's failed asserts as records (census J29's HostWords and LiteHostWords until 2026-11-21, item
            // 3's S2): each a record of a verdict over Equality's typed grids, never deciding one
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.AssertRecords")
            // testdatagen composes seed SOURCE TEXT via the ONE repr
            // owner — spelling, never an equality decision
            .and().doNotHaveFullyQualifiedName("com.legend.testdatagen.TestDataGenerator")
            // (exec.JsonCompare, the one wire-tree walker of P2-4/P2-6, was exempted here until 2026-10-30: the class
            // was deleted long before -- the ledger's Equality row records it gone -- and the D71 audit found the
            // exemption naming nothing; deleted, a dated note)
            // JUDGING_TWO_MODES step 2: the host judge and the service-test
            // judge are the seam's own (Equality decides; the edge's EqualToJson, moved from test.TestAssertions
            // 2026-11-17 with J11's residue, reads its one float bound)
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.Equality")
            .and().doNotHaveFullyQualifiedName("com.legend.compat.EqualToJson")
            // leg 3.4 (2026-09-20): the verdict seam's SENDING arm — the
            // body's deferred verdict statements as one statement; it
            // counts the census rows the arm counted at the assert
            // (raised, unjudged) and decides nothing (the row's judgment
            // is injected from AssertVerdicts)
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.VerdictBatch")
            // the batch's planned half (the test-is-the-product plan's M7, 2026-11-01) is data since the plan-as-data
            // design's step 5 (2026-11-08): its root loop is the plan's and runs in RootLoops, which makes the census
            // calls the planned half made (raised, unjudged); it decides nothing -- the row's judgment is handed in
            // (com.legend.testexec.DatabaseVerdicts.verdictOf), its appeal heard by number
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.RootLoops")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.RootLoops$Run")
            // (com.legend.testexec.Appeals, a body's held appeals: moved to the edge with the referee, census C2,
            // 2026-11-17 -- its exemption named nothing here, deleted with the K16 repoint)
            // the four live in com.legend.testexec since the judge package's deletion (slice 5, 2026-11-09); the rule
            // read com.legend.judge until 2026-11-17, a package no class is in -- it named nothing (the edge audit's
            // K16, CanonicalDivergence among the four); its exemptions already named them in testexec
            .should().dependOnClassesThat().haveNameMatching(
                "com\\.legend\\.testexec\\.(PureAsserts|CanonicalForm|CanonicalDivergence|Equality)(\\$.*)?")
            .as("V3: host-verdict classes are reachable only from the"
                    + " verdict/referee seam — register a new dependent"
                    + " consciously or route through the DB byte verdict");
    }
}
