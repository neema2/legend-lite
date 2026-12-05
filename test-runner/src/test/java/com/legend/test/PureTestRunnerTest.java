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

    /** A package whose setup makes a table with one row; four tests run in this order. {@code a}'s FIRST statement
     *  writes a row, {@code b} counts the rows after it; {@code c} binds a constant first and then writes a row, {@code d} counts
     *  after it. */
    private static final String SEEDING = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn
            {
                store: x::DB;
                type: DuckDB;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            ###Pure
            function x::conn(): meta::external::store::relational::runtime::TestDatabaseConnection[1]
            {
              ^meta::external::store::relational::runtime::TestDatabaseConnection(
                  type=meta::relational::runtime::DatabaseType.DuckDB)
            }
            function x::count(): Integer[1]
            {
              x::Firm.all()->project([f|$f.name], ['name'])->size()
            }
            function <<test.BeforePackage>> t::setUp(): Boolean[1]
            {
              meta::relational::metamodel::execute::executeInDb('drop table if exists FIRM;', x::conn(), 0, 1000);
              meta::relational::metamodel::execute::executeInDb('create table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32));', x::conn(), 0, 1000);
              meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (1, \\'Setup\\');', x::conn(), 0, 1000);
              true;
            }
            function <<test.Test>> t::a(): Boolean[1]
            {
              meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (900, \\'A\\');', x::conn(), 0, 1000);
              assertEquals(2, x::count());
            }
            function <<test.Test>> t::b(): Boolean[1]
            {
              assertEquals(1, x::count());
            }
            function <<test.Test>> t::c(): Boolean[1]
            {
              let id = 901;
              meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (901, \\'C\\');', x::conn(), 0, 1000);
              assertEquals(901, $id);
            }
            function <<test.Test>> t::d(): Boolean[1]
            {
              assertEquals(2, x::count());
            }
            """;

    /** THE PRIVATE WORKSPACE OF A BODY WHOSE FIRST STEP REACHES THE DATABASE (the private-seeds build, 2026-12-05; the
     *  user's ruling 9, "Rule3 yes"; the audit's M2): {@code a}'s first statement writes, so it runs on a private
     *  workspace -- a fresh session with the package's setups -- and sees its own row, and the package's next test
     *  does not; {@code c} writes after its first statement, so it runs on the package's shared session, and the next test sees its
     *  row. The rule is the test runner's own, for every test it runs, a user's included. */
    @Test
    @DisplayName("a body whose first statement reaches the database runs on a private workspace its package never sees")
    void aBodyWhoseFirstStepReachesTheDatabaseRunsApartFromItsPackage() throws Exception {
        Compiler.ParsedModule parsed = Compiler.parseSources(List.of(new Compiler.ModelSource("t.pure", SEEDING)));
        ModelContext ctx = Compiler.buildModule(parsed.model()).context();
        PureTests.Discovery found = PureTests.discover(parsed.model(), Set.of());
        assertEquals(List.of("t::a", "t::b", "t::c", "t::d"),
                found.runnable().stream().map(PureTests.TestCase::fqn).toList());
        try (PureTestRunner runner = new PureTestRunner(ctx, "x::RT", TestBackends.platform()::openSession,
                List.of(), found.setupsByPackage(), TestObserver.NONE)) {
            List<PureTestRunner.Result> results = found.runnable().stream().map(runner::run).toList();
            for (PureTestRunner.Result r : results) {
                assertEquals(PureTestRunner.Status.PASS, r.status(), r.fqn() + ": " + r.reason());
            }
            assertTrue(runner.effectFirst("t::a"), "a's first statement reaches a database effect");
            assertTrue(!runner.effectFirst("t::c"), "c's first statement binds a constant");
        }
    }
}
