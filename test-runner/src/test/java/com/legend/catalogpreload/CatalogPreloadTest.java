// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.catalogpreload;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.diagnostics.Census;
import com.legend.exec.StatementOrigin;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.TestSessions;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.testexec.NoEdgeRun;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TestPlanJson;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CORPUS'S PRELOAD (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): a runner made for ONE model makes
 * the process's catalog once, named for that model and holding its rows ({@code TestExecution.preloadCatalog}), and
 * every body planned over it ({@code ExecuteOptions.withCatalogPreloaded}) names that catalog and carries no rows: its
 * run sends the catalog nothing to register and reads the rows where the preload put them. Every mistake is refused by
 * the catalog's NAME, never answered: a body planned over a preload nothing made, a body planned without the preload in
 * a process that holds one, a body of another model, a second model's preload.
 *
 * <p>The catalog is the PROCESS's, so the whole story is one test, in order, in a package of its own: this class's JVM is
 * its alone ({@code runner_tests_catalogpreload}).
 */
class CatalogPreloadTest {

    private static final String PERSON = "Class test::Person { name: String[1]; }\n";
    private static final String TRADE = "Class test::Trade { id: Integer[1]; }\n";

    /** (Over the preload or not was the run's option until piece 2A's spike, 2026-12-05: it is a fact of the model
     *  now, SystemCatalog.catalog -- a body is planned over its model's preload once the process made it.) */
    private static final ExecuteOptions OVER = ExecuteOptions.NONE;

    /** A test body that counts the classes named {@code name} in the metamodel. */
    private static String counts(int expected, String name) {
        return "|assertEquals(" + expected + ", meta::pure::metamodel::type::Class.all()->filter(c | $c.name == '"
                + name + "')->size());";
    }

    private static TestPlan plan(com.legend.compiler.element.ModelContext ctx, String body, ExecuteOptions options) {
        return TestExecution.planBody(com.legend.testing.Program.liteDoor(options).apply(
                Compiler.query(ctx, body)), StorelessRuntime.RUNTIME, options);
    }

    private static long systemStatements() {
        return Census.keyed("statements", StatementOrigin.SYSTEM.name());
    }

    /** {@code plan} run on a fresh platform session: the statements it sent the catalog to make or register rows. */
    private static long run(TestPlan plan, ExecuteOptions options) throws Exception {
        long before = systemStatements();
        try (Connection c = TestBackends.platform().open()) {
            TestExecution.runBody(plan, TestSessions.over(c), null, NoEdgeRun.NONE, options, null);
        }
        return systemStatements() - before;
    }

    /** The refusal {@code work} raises, which names the catalog's mistake {@code says} (on the refusal or a cause it
     *  carries: the run may wrap it). */
    private static void refused(String says, org.junit.jupiter.api.function.Executable work) {
        RuntimeException refused = assertThrows(RuntimeException.class, work);
        StringBuilder all = new StringBuilder();
        for (Throwable t = refused; t != null; t = t.getCause()) {
            all.append(t.getMessage()).append(" <- ");
        }
        assertTrue(all.toString().contains(says), all.toString());
    }

    @Test
    void theOneModelsCatalogIsMadeOnce_itsBodiesReadIt_andEveryMistakeIsRefusedByTheCatalogsName() throws Exception {
        var person = Compiler.compileModel(StorelessRuntime.with(PERSON, Databases.PLATFORM));
        // (piece 2A's spike: a body planned over a preload nothing made, and the same body planned without the preload
        // in a process that holds it, can no longer be written -- the catalog a body names is its model's fact, decided
        // by the preload itself; the two refusals that tested them are gone with the option)

        // 1. the preload makes the model's catalog, once, with its rows
        TestExecution.preloadCatalog(person, StorelessRuntime.RUNTIME);

        // 2. a body planned now names the catalog made for its model, and carries no row
        TestPlan overThePreload = plan(person, counts(1, "Person"), OVER);
        String json = TestPlanJson.write(overThePreload);
        assertTrue(json.contains("preloaded"), "it names the preloaded catalog");
        assertFalse(json.contains("\"PER_TRANSACTION\"") || json.contains("\"ONCE\""),
                "it carries no load of the catalog's");

        // 3. the body reads them and sends the catalog nothing, run after run, the platform's rows beside them
        assertEquals(0, run(overThePreload, OVER), "a body over the preload registers nothing");
        assertEquals(0, run(overThePreload, OVER), "the next run neither; the class counted once");
        assertEquals(0, run(plan(person, counts(1, "Any"), OVER), OVER), "the platform's rows beside the model's");

        // 4. a body of ANOTHER model names its own model's catalog: refused, never the first's rows
        var trade = Compiler.compileModel(StorelessRuntime.with(TRADE, Databases.PLATFORM));
        refused("a second catalog", () -> run(plan(trade, counts(1, "Trade"), OVER), OVER));

        // 5. another model's preload: refused; the first model's catalog is as it was
        refused("a second catalog", () -> TestExecution.preloadCatalog(trade, StorelessRuntime.RUNTIME));
        assertEquals(0, run(overThePreload, OVER), "and the first model's catalog reads as before");
    }
}
