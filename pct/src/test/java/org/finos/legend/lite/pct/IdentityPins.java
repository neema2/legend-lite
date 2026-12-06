// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct;

import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import junit.framework.AssertionFailedError;
import junit.framework.Test;
import junit.framework.TestResult;
import junit.framework.TestSuite;
import org.finos.legend.lite.pct.extension.ReturnedInstances;

/**
 * THE IDENTITY TESTS' PINS, CHECKED BY VALUE (the honest-verdicts build's part 3, T4, 2026-12-05; the audit of the
 * spike, M3: "the 8 identity pins need a witness by value"). A PCT test that asserts an instance's identity
 * ({@code assertIs} against the test's own instance) fails on channel A by construction: lite holds no identity for a
 * written value (register S436), so the interpreter's message names {@code <@_id instanceOf X>} on both sides, and its
 * expected-failure pin cannot tell "identity lost on the wire" from "the wrong instance returned". Each such test is run
 * as before -- legend-pure's runner still holds it to its expected failure -- and then the instances lite returned
 * ({@link ReturnedInstances}) must be exactly the ones the pin names, by their class and their properties: the
 * comparison channel B makes of the same assert (its host judge compares instances by their properties).
 */
final class IdentityPins {

    private IdentityPins() {
    }

    /** {@code pins} restricted to {@code tests}, each of which it must name: a lane whose identity failures are a subset
     *  of the DuckDB lane's holds those alone. */
    static Map<String, List<String>> only(Map<String, List<String>> pins, String... tests) {
        Map<String, List<String>> out = new java.util.LinkedHashMap<>();
        for (String t : tests) {
            List<String> pin = pins.get(t);
            if (pin == null) {
                throw new IllegalStateException("no identity pin names " + t);
            }
            out.put(t, pin);
        }
        return out;
    }

    /** {@code suite} with each test {@code byValue} names (its function's name, as legend-pure names a PCT case) held to
     *  the instances it lists; a name that matches no test, or more than one, fails by name. */
    static TestSuite byValue(TestSuite suite, Map<String, List<String>> byValue) {
        Set<String> found = new HashSet<>();
        TestSuite out = (TestSuite) wrap(suite, byValue, found);
        Set<String> missing = new HashSet<>(byValue.keySet());
        missing.removeAll(found);
        if (!missing.isEmpty()) {
            throw new IllegalStateException("identity pins naming no test of the suite: " + missing);
        }
        return out;
    }

    private static Test wrap(Test t, Map<String, List<String>> byValue, Set<String> found) {
        if (t instanceof TestSuite s) {
            TestSuite copy = new TestSuite(s.getName());
            for (Enumeration<Test> e = s.tests(); e.hasMoreElements(); ) {
                copy.addTest(wrap(e.nextElement(), byValue, found));
            }
            return copy;
        }
        String name = t instanceof junit.framework.TestCase c ? c.getName() : null;
        List<String> expected = name == null ? null : byValue.get(name);
        if (expected == null) {
            return t;
        }
        if (!found.add(name)) {
            throw new IllegalStateException("an identity pin names more than one test: " + name);
        }
        return new ByValue(t, name, expected);
    }

    /** One identity test, run as legend-pure runs it, then held to the instances lite returned. */
    private record ByValue(Test inner, String name, List<String> expected) implements Test {

        @Override
        public int countTestCases() {
            return inner.countTestCases();
        }

        @Override
        public void run(TestResult result) {
            ReturnedInstances.start();
            int failures = result.failureCount() + result.errorCount();
            List<String> returned;
            try {
                inner.run(result);
                returned = new ArrayList<>(ReturnedInstances.returned());
            } finally {
                ReturnedInstances.stop();
            }
            if (result.failureCount() + result.errorCount() != failures) {
                return;   // the expected failure did not hold: legend-pure's runner reported it
            }
            if (!returned.equals(expected)) {
                result.startTest(this);
                result.addFailure(this, new AssertionFailedError(name + ": the identity pin is checked by value, and lite"
                        + " returned " + returned + " where the pin names " + expected));
                result.endTest(this);
            }
        }

        @Override
        public String toString() {
            return name + " (identity pin, by value)";
        }
    }
}
