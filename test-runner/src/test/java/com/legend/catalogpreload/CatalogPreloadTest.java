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
import com.legend.testexec.PreloadedCatalog;
import com.legend.testexecutionplan.TestPlan;
import com.legend.testexecutionplan.TestPlanJson;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CORPUS'S PRELOAD (2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): a runner made for ONE model
 * commits that model's catalog rows once ({@code TestExecution.preloadCatalog}), and every body planned with the proof it
 * returns places no registration of them -- its plan carries no rows and its run sends the catalog nothing, its reads
 * finding the rows where the preload put them. Every other path is loud: a body of the same model planned without the
 * proof registers the rows again, and the catalog's keys refuse them; a body of another model planned with the proof is
 * refused where it is planned; a second model's preload is refused by name.
 *
 * <p>The preload is the PROCESS's (one model a process, as the corpus runs), so the whole story is one test, in order, in
 * a package of its own: this class's JVM is its alone ({@code runner_tests_catalogpreload}), and no other test sees the
 * rows it commits.
 */
class CatalogPreloadTest {

    private static final String PERSON = "Class test::Person { name: String[1]; }\n";
    private static final String TRADE = "Class test::Trade { id: Integer[1]; }\n";

    /** A test body that counts the classes named {@code name} in the metamodel. */
    private static String counts(int expected, String name) {
        return "|assertEquals(" + expected + ", meta::pure::metamodel::type::Class.all()->filter(c | $c.name == '"
                + name + "')->size());";
    }

    private static TestPlan plan(com.legend.compiler.element.ModelContext ctx, String body, ExecuteOptions options) {
        return TestExecution.planBody(com.legend.testing.Program.asItsStylesDoorTypes(options).apply(
                Compiler.query(ctx, body)), StorelessRuntime.RUNTIME, options);
    }

    /** {@code plan} run on a fresh platform session: the statements it sent under the catalog's registration mark. */
    private static long registrationsSent(TestPlan plan, ExecuteOptions options) throws Exception {
        long before = Census.keyed("statements", StatementOrigin.SYSTEM.name());
        try (Connection c = TestBackends.platform().open()) {
            TestExecution.runBody(plan, TestSessions.over(c), null, NoEdgeRun.NONE, options, null);
        }
        return Census.keyed("statements", StatementOrigin.SYSTEM.name()) - before;
    }

    @Test
    void theOneModelIsPreloadedOnce_itsBodiesRegisterNothing_andEveryOtherPathIsLoud() throws Exception {
        var ctx = Compiler.compileModel(StorelessRuntime.with(PERSON, Databases.PLATFORM));

        // 1. the preload commits the model's rows; the same model's again sends nothing
        PreloadedCatalog preloaded = TestExecution.preloadCatalog(ctx, StorelessRuntime.RUNTIME);
        long before = Census.keyed("statements", StatementOrigin.SYSTEM.name());
        TestExecution.preloadCatalog(ctx, StorelessRuntime.RUNTIME);
        assertEquals(before, Census.keyed("statements", StatementOrigin.SYSTEM.name()),
                "a second preload of the same model sends nothing");

        // 2. a body planned over the preload: no registration in its plan, nothing sent to register, the rows read --
        //    the model's class counted once, beside the platform's own classes, run after run
        ExecuteOptions over = ExecuteOptions.NONE.withPreloadedCatalog(preloaded);
        TestPlan person = plan(ctx, counts(1, "Person"), over);
        assertFalse(TestPlanJson.write(person).contains("PER_TRANSACTION"),
                "a body planned over the preload carries no registration of the model's rows");
        assertEquals(0, registrationsSent(person, over), "and its run registers nothing");
        assertEquals(0, registrationsSent(person, over), "the next run neither, the class still counted once");
        assertEquals(0, registrationsSent(plan(ctx, counts(1, "Any"), over), over), "the platform's rows beside them");

        // 3. the same body planned WITHOUT the proof registers the rows again, and the catalog's keys refuse them: loud,
        //    never a second copy; its turn rolls back, and the preloaded body reads as before
        TestPlan unproven = plan(ctx, counts(1, "Person"), ExecuteOptions.NONE);
        assertTrue(TestPlanJson.write(unproven).contains("PER_TRANSACTION"),
                "a body planned without the proof places the registration, as every body did before the preload");
        RuntimeException refused = assertThrows(RuntimeException.class,
                () -> registrationsSent(unproven, ExecuteOptions.NONE));
        assertTrue(String.valueOf(refused.getMessage()).toLowerCase(java.util.Locale.ROOT).contains("key"),
                "refused by the catalog's keys: " + refused.getMessage());
        assertEquals(0, registrationsSent(person, over), "the catalog as the preload left it");

        // 4. a body of ANOTHER model planned with the proof is refused where it is planned: it would read the preloaded
        //    model's rows as its own
        var trade = Compiler.compileModel(StorelessRuntime.with(TRADE, Databases.PLATFORM));
        IllegalStateException another = assertThrows(IllegalStateException.class,
                () -> plan(trade, counts(1, "Trade"), over));
        assertTrue(another.getMessage().contains("preload of another model"), another.getMessage());

        // 5. another model's preload in the process is refused by name: its rows would sit beside the first's
        IllegalStateException second = assertThrows(IllegalStateException.class,
                () -> TestExecution.preloadCatalog(trade, StorelessRuntime.RUNTIME));
        assertTrue(second.getMessage().contains("one model a process"), second.getMessage());
        assertEquals(0, registrationsSent(person, over), "and the first model's catalog is as it was");
    }
}
