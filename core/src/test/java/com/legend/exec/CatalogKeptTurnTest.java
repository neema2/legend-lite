// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.Compiler;
import com.legend.ExecuteOptions;
import com.legend.TestExecution;
import com.legend.database.Databases;
import com.legend.diagnostics.Census;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.TestSessions;
import com.legend.testexec.NoEdgeRun;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE MODEL'S ROWS, REGISTERED ONCE FOR THE TEST BODIES THAT SHARE THEM ({@link SystemDatabase#leases(java.util.Set)},
 * 2026-11-29): a test body that reads the metamodel registers its model's rows in the process's catalog; the next
 * body of the SAME model finds them in place and sends nothing; a body of another model, or one that fails, starts
 * from the platform's rows alone, as every body did until this. Measured on the relational corpus on DuckDB, where
 * 226 of 2,613 tests took 82% of the lane re-registering one model.
 */
class CatalogKeptTurnTest {

    private static final String PERSON = "Class test::Person { name: String[1]; }\n";
    private static final String TRADE = "Class test::Trade { id: Integer[1]; }\n";

    /** A test body that counts the classes of one name in the metamodel. */
    private static String counts(int expected, String name) {
        return "|assertEquals(" + expected + ", meta::pure::metamodel::type::Class.all()->filter(c | $c.name == '"
                + name + "')->size());";
    }

    /** {@code body} run over {@code model} through the test door; the statements it sent the catalog. */
    private static long sentTheCatalog(String model, String body) throws Exception {
        long before = Census.keyed("statements", StatementOrigin.SYSTEM.name());
        ExecuteOptions options = ExecuteOptions.NONE;
        try (Connection c = TestBackends.platform().open()) {
            var ctx = Compiler.compileModel(StorelessRuntime.with(model, Databases.PLATFORM));
            TestExecution.runProgram(com.legend.testing.Program.asItsStylesDoorTypes(options).apply(
                    Compiler.query(ctx, body)), StorelessRuntime.RUNTIME, SessionSource.given(TestSessions.over(c)),
                    null, NoEdgeRun.NONE, options);
        }
        return Census.keyed("statements", StatementOrigin.SYSTEM.name()) - before;
    }

    @Test
    void theSameModelsNextBodySendsNoRegistration_anotherModelsStartsClean() throws Exception {
        long first = sentTheCatalog(PERSON, counts(1, "Person"));
        assertTrue(first > 0, "the first body registers its model's rows: " + first);
        // the same model again: its rows are in place, nothing is registered
        assertEquals(0, sentTheCatalog(PERSON, counts(1, "Person")), "the same model's next body");
        assertEquals(0, sentTheCatalog(PERSON, counts(1, "Any")), "and the platform's rows are there as ever");
        // another model: the first's rows are gone before its own are registered
        assertTrue(sentTheCatalog(TRADE, counts(0, "Person")) > 0, "another model registers its own");
        assertEquals(0, sentTheCatalog(TRADE, counts(1, "Trade")));
        // and back: registered once more, never twice (a second copy would count 2)
        assertTrue(sentTheCatalog(PERSON, counts(1, "Person")) > 0);
        assertEquals(0, sentTheCatalog(PERSON, counts(0, "Trade")));
    }

    @Test
    void aBodyThatFailsLeavesNothingASecondBodyCouldMisread() throws Exception {
        sentTheCatalog(PERSON, counts(1, "Person"));
        // an assert that does not hold: the body fails after its registration ran
        assertThrows(com.legend.error.AssertFailed.class, () -> sentTheCatalog(PERSON, counts(7, "Person")));
        // whatever the failed body left, the next body of the model counts its class once, and another model's none
        sentTheCatalog(PERSON, counts(1, "Person"));
        sentTheCatalog(TRADE, counts(0, "Person"));
    }
}
