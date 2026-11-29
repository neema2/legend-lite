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
import com.legend.testexecutionplan.TestPlan;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WHOEVER OWNS A SESSION SETS IT UP; A RUN ONLY USES IT -- the catalog's as the database's (2026-11-29;
 * docs/records/corpus-speed-2026-11-29.md). A test body that reads the metamodel registers its model's rows on the
 * process's catalog. Run on a hold its caller owns ({@code SystemDatabase.leases()}, handed to
 * {@code TestExecution.runBody}), the rows it registered are in place for the caller's next body, which sends the
 * catalog nothing; when the caller closes the hold they are rolled back. A body run with no hold of a caller's owns
 * one for its own length, and registers and rolls back by itself, as every run did until this.
 *
 * <p>Each test below opens and closes its own hold, so none depends on what ran before it in the JVM.
 */
class CatalogHoldTest {

    private static final String PERSON = "Class test::Person { name: String[1]; }\n";
    private static final String TRADE = "Class test::Trade { id: Integer[1]; }\n";

    /** A test body that counts the classes of one name in the metamodel. */
    private static String counts(int expected, String name) {
        return "|assertEquals(" + expected + ", meta::pure::metamodel::type::Class.all()->filter(c | $c.name == '"
                + name + "')->size());";
    }

    /** {@code body} over {@code model}, run on {@code catalog} (a caller's hold; null: the run's own): the statements
     *  it sent the catalog. */
    private static long sentTheCatalog(String model, String body, SystemDatabase.Leases catalog) throws Exception {
        ExecuteOptions options = ExecuteOptions.NONE;
        var ctx = Compiler.compileModel(StorelessRuntime.with(model, Databases.PLATFORM));
        TestPlan plan = TestExecution.planBody(com.legend.testing.Program.asItsStylesDoorTypes(options).apply(
                Compiler.query(ctx, body)), StorelessRuntime.RUNTIME, options);
        long before = Census.keyed("statements", StatementOrigin.SYSTEM.name());
        try (Connection c = TestBackends.platform().open()) {
            if (catalog == null) {
                TestExecution.runBody(plan, TestSessions.over(c), null, NoEdgeRun.NONE, options, null);
            } else {
                TestExecution.runBody(plan, TestSessions.over(c), catalog, null, NoEdgeRun.NONE, options, null);
            }
        }
        return Census.keyed("statements", StatementOrigin.SYSTEM.name()) - before;
    }

    @Test
    void onAHoldItsCallerOwns_theModelIsRegisteredOnce_andEveryLaterBodyFindsIt() throws Exception {
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            assertTrue(sentTheCatalog(PERSON, counts(1, "Person"), catalog) > 0, "the first body registers the model");
            assertEquals(0, sentTheCatalog(PERSON, counts(1, "Person"), catalog), "the next finds it in place");
            assertEquals(0, sentTheCatalog(PERSON, counts(1, "Any"), catalog), "beside the platform's own rows");
        }
    }

    @Test
    void closingTheHoldRollsBackWhatItsBodiesRegistered() throws Exception {
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            sentTheCatalog(PERSON, counts(1, "Person"), catalog);
        }
        // another owner, another model: the first model's class is gone, and its own is registered afresh
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            assertTrue(sentTheCatalog(TRADE, counts(0, "Person"), catalog) > 0);
            assertEquals(0, sentTheCatalog(TRADE, counts(1, "Trade"), catalog));
        }
        // and the first model again, on a new hold: registered once more, never left twice (two copies would count 2)
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            assertTrue(sentTheCatalog(PERSON, counts(1, "Person"), catalog) > 0);
            assertEquals(0, sentTheCatalog(PERSON, counts(0, "Trade"), catalog));
        }
    }

    @Test
    void aBodyWithNoOwnersHoldOwnsItsOwn_andRegistersAndRollsBackEachTime() throws Exception {
        assertTrue(sentTheCatalog(PERSON, counts(1, "Person"), null) > 0);
        assertTrue(sentTheCatalog(PERSON, counts(1, "Person"), null) > 0, "nothing of the run before is left");
        assertTrue(sentTheCatalog(TRADE, counts(0, "Person"), null) > 0);
    }

    @Test
    void aBodyThatFailsOnTheHoldLeavesTheNextBodyRight() throws Exception {
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            sentTheCatalog(PERSON, counts(1, "Person"), catalog);
            // an assert that does not hold: the body fails after it read the catalog
            assertThrows(com.legend.error.AssertFailed.class,
                    () -> sentTheCatalog(PERSON, counts(7, "Person"), catalog));
            // the model is counted once, whether the failed body left its rows or the next registered them again
            sentTheCatalog(PERSON, counts(1, "Person"), catalog);
            sentTheCatalog(PERSON, counts(0, "Trade"), catalog);
        }
    }

    @Test
    void aSecondHoldOnTheCatalogWhileOneIsOpenOnTheThreadIsRefusedByName() throws Exception {
        try (SystemDatabase.Leases catalog = SystemDatabase.leases()) {
            sentTheCatalog(PERSON, counts(1, "Person"), catalog);
            // a run that owns its own hold, inside the owner's: its rollback would undo the owner's registration
            IllegalStateException refused = assertThrows(IllegalStateException.class,
                    () -> sentTheCatalog(PERSON, counts(1, "Person"), null));
            assertTrue(refused.getMessage().contains("inside another run's turn"), refused.getMessage());
            // and the owner's hold is as it was
            assertEquals(0, sentTheCatalog(PERSON, counts(1, "Person"), catalog));
        }
    }
}
