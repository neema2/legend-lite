// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testplan;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testexecutionplan.Failure;

import org.junit.jupiter.api.Test;

/**
 * A PLANNED REFUSAL IS RECORDED, NEVER A CRASH (K9 of the edge audit, 2026-11-17: Failure.Kind named the stale class
 * {@code SqlTextVerdicts$NotAConstant} after it moved, so a planned refusal of a non-constant engine text became an
 * IllegalStateException). The exception names its own kind ({@code Failure.Kinded}); and every kind that names a class
 * names one that loads and is a RuntimeException -- a moved class can no longer leave a stale name behind. (Drafted
 * by F; landed by E-Java.)
 */
class FailureKindsTest {

    // (aNotAConstantRefusalIsRecordedByItsOwnKind: deleted with NotAConstant and its kind, the old SQL-text arm's,
    // the one-seam program's build 1, 2026-12-04)

    @Test
    void everyNamedKindsClassLoadsAndIsARuntimeException() throws Exception {
        ClassLoader loader = FailureKindsTest.class.getClassLoader();
        for (Failure.Kind kind : Failure.Kind.values()) {
            String name = kind.className();
            Class<?> c = Class.forName(name, false, loader);
            assertTrue(RuntimeException.class.isAssignableFrom(c), kind + " names " + name + ", no RuntimeException");
        }
    }

    /** No Java in the test plan (stage B's BE-P, 2026-11-21): a planned failure's kind is one of lite's error families,
     *  never one of Java's own exceptions -- a defect of lite's fails loud, never planned (the user's "defects def fail
     *  loud", and "D"). */
    @Test
    void noKindIsOneOfJavasOwnExceptions() {
        for (Failure.Kind kind : Failure.Kind.values()) {
            String name = kind.className();
            assertTrue(name.startsWith("com.legend."), kind + " names Java's own " + name);
        }
    }
}
