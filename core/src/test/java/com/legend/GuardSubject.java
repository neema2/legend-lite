// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

/**
 * WHOSE JARS A JAR-READING GUARD JUDGES (step 9's S6, 2026-11-30). Three guards of {@code //core:guardrails} read a jar
 * list ({@code legend.product.jars}): {@link CompatConstantPoolTest}, {@link CompatResourceTest} and
 * {@code architecture.NoEagerTypeReferencesTest}. The core's target hands them the core's own jars ({@code
 * //core:core_jars}), so the core's guards build and run without the test runner; {@code //test-runner:guardrails}
 * runs the same three over the test runner's jars ({@code //test-runner:jars}) with {@code
 * -Dlegend.guard.subject=test-runner}. A row of a guard is the subject's whose class is: the two runs together judge
 * what one run over both did before, row for row.
 */
final class GuardSubject {

    private GuardSubject() {
    }

    /** The property naming the subject: {@code core} (the default) or {@code test-runner}. */
    static final String PROPERTY = "legend.guard.subject";

    /** Whether this run judges the test runner's jars. */
    static boolean testRunner() {
        String subject = System.getProperty(PROPERTY, "core");
        return switch (subject) {
            case "core" -> false;
            case "test-runner" -> true;
            default -> throw new IllegalStateException("-D" + PROPERTY + "=" + subject + ": core or test-runner");
        };
    }

    /** Whether the class {@code className} (a top class's name) is the test runner's: its four packages and its door's
     *  two classes, which left the core with S5. */
    static boolean ofTestRunner(String className) {
        // (com.legend.probe: the decision probe, the test runner's since step 9's S10, 2026-11-30)
        return className.matches("com\\.legend\\.(test|testplan|testexec|testexecutionplan|probe)\\..*")
                || className.equals("com.legend.testdoor.TestExecution") || className.equals("com.legend.testdoor.ExecuteOptions");
    }

    /** Whether a row of class {@code className} is this run's to judge. */
    static boolean judges(String className) {
        return ofTestRunner(className) == testRunner();
    }
}
