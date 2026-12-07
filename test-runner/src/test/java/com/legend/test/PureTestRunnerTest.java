// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.test;

import com.legend.database.Databases;
import com.legend.testbackend.TestBackends;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * THE PROOF that the test runner is product surface (upstream boundary batch
 * 7a): a five-line model with two {@code <<test.Test>>} functions and one
 * {@code <<test.BeforePackage>>} setup, discovered and run through the runner
 * against an in-memory DuckDB — no engine checkout, no corpus, no harness.
 * One pass, one fail with the failed assert named, one excluded-by-mark test
 * reported and not run.
 */
class PureTestRunnerTest {

    private static final String MODEL = """
            function <<test.BeforePackage>> t::setUp(): Boolean[1]
            {
              true;
            }
            function <<test.Test>> t::passes(): Boolean[1]
            {
              assertEquals(2, 1 + 1);
            }
            function <<test.Test>> t::fails(): Boolean[1]
            {
              assertEquals(3, 1 + 1);
            }
            function <<test.Test, test.ToFix>> t::later(): Boolean[1]
            {
              assertEquals(1, 1);
            }
            """;

    @Test
    @DisplayName("a user's model: discovered, ordered, run — one pass, one named failure, one mark reported")
    void discoversAndRunsAUsersTests() throws Exception {
        Compiler.ParsedModule parsed = Compiler.parseSources(
                List.of(new Compiler.ModelSource("t.pure", MODEL), new Compiler.ModelSource("storeless.pure",
                        com.legend.testbackend.StorelessRuntime.declaration(Databases.PLATFORM))));
        ModelContext ctx = Compiler.buildModule(parsed.model()).context();
        PureTests.Discovery found = PureTests.discover(parsed.model(), Set.of());
        assertEquals(List.of("t::fails", "t::later", "t::passes"),
                found.tests().stream().map(PureTests.TestCase::fqn).toList());
        assertEquals(List.of("t::fails", "t::passes"),
                found.runnable().stream().map(PureTests.TestCase::fqn).toList(),
                "ToFix is REPORTED, and the caller (here: the runnable view) skips it");
        assertEquals(Map.of("t", List.of("t::setUp")), found.setupsByPackage());
        try (PureTestRunner runner = new PureTestRunner(ctx, com.legend.testbackend.StorelessRuntime.RUNTIME,
                TestBackends.platform()::openSession,
                List.of(), found.setupsByPackage(), TestObserver.NONE)) {
            PureTestRunner.Result fails = runner.run(found.runnable().get(0));
            PureTestRunner.Result passes = runner.run(found.runnable().get(1));
            assertEquals(PureTestRunner.Status.PASS, passes.status(), passes.reason());
            assertEquals(1, passes.verdictCount());
            assertEquals(PureTestRunner.Status.FAIL, fails.status());
            // the platform raises the assert's own failure (expected/actual, whole,
            // on one line); that IS the reason — never truncated, never re-derived
            assertEquals("AssertFailed: expected: 3, actual: 2", fails.reason(),
                    "the failed assert's own message is the reason: " + fails.reason());
            assertEquals(Set.of("t::setUp"), runner.inertSetups(),
                    "a setup with no statement effects is derived inert and never runs");
        }
    }

    /** A setup's fixture program is written through the parser (piece 2(b), decision 4): a name that needs quoting still
     *  parses, to the one call it names. */
    @Test
    @DisplayName("a setup's name that needs quoting is spelled so the parser reads it back")
    void aSetupNameThatNeedsQuotingStillParses() {
        assertEquals("meta::x::setUp", PureTestRunner.spelled("meta::x::setUp"));
        // each name as the model holds it, unquoted: the middle element needs quoting too (the backfill audit of
        // 2026-12-07: it was written already quoted, and the assertion below compared the call with itself)
        for (String fqn : List.of("meta::x::setUp", "meta::my pkg::set Up", "meta::x::it's")) {
            com.legend.protocol.spec.LambdaFunction fixture = (com.legend.protocol.spec.LambdaFunction)
                    Compiler.parseQuery("{|" + PureTestRunner.spelled(fqn) + "(); true;}");
            assertEquals(2, fixture.body().size(), fqn);
            com.legend.protocol.spec.AppliedFunction call = (com.legend.protocol.spec.AppliedFunction)
                    fixture.body().get(0);
            // the round trip: the call the parser reads back names the setup, every element of it
            assertEquals(fqn, call.function(), fqn);
        }
    }
}
