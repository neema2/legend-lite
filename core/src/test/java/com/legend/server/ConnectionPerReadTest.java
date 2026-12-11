// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.executionplan.ExecutionPlan;
import com.legend.result.Batch;
import com.legend.result.Output;
import com.legend.result.ResultSink;
import com.legend.testing.Collector;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A READ ON THE SERVER'S IN-MEMORY DuckDB PROJECT DATABASE HOLDS ONLY ITS OWN CONNECTION (the connection-per-read spike,
 * 2026-12-10, docs/CONNECTION_PER_READ_DESIGN_2026_12_10.md; step 1 of neema2/legend-lite#171; proposed by the
 * contributor, awaiting the owner's ruling). Until the spike a request took the kept session's lock for its whole run
 * ({@code Sessions.locked}, docs/DATA_DELIVERY_DESIGN_2026_11_10.md §3 rule 4), so a reader that stopped reading held
 * every other request on the same model. Each request now opens its own connection onto the one kept database
 * ({@code DuckDBConnection.duplicate()}): the slow reader holds its own, and the other request runs past it.
 *
 * <p>Deterministic, no timing comparison: reader A's writer blocks inside the run, on its first batch, until the test
 * lets it go; reader B must finish while A is blocked. On the locked design B waits on A's lock and this test fails at
 * its bound, naming why.
 */
class ConnectionPerReadTest {

    /** An in-memory DuckDB connection: the project database the server keeps for the model, made once. */
    private static final String MODEL = """
            ###Pure
            Class model::Person { firstName: String[1]; }

            ###Relational
            Database store::PerReadDatabase (
                Table T_PER_READ ( ID INTEGER PRIMARY KEY, FIRST_NAME VARCHAR(100) )
            )

            ###Mapping
            Mapping model::PersonMapping (
                model::Person: Relational {
                    ~mainTable [store::PerReadDatabase] T_PER_READ
                    firstName: [store::PerReadDatabase] T_PER_READ.FIRST_NAME
                }
            )

            ###Connection
            RelationalDatabaseConnection store::PerReadConnection {
                type: DuckDB;
                specification: DuckDB { };
                auth: Test;
            }

            ###Runtime
            Runtime test::PerReadRuntime {
                mappings: [ model::PersonMapping ];
                connections: [ store::PerReadDatabase: [ environment: store::PerReadConnection ] ];
            }
            """;

    private static final String QUERY = "|model::Person.all()->project(~[name: p|$p.firstName])->sort(~name->ascending())";

    private static final List<List<Object>> ROWS = List.of(List.of("Alice"), List.of("Bob"), List.of("Carol"));

    /** How long reader B may take while A is blocked: far above a read of three rows, far below a test's limit. */
    private static final long BOUND_SECONDS = 20;

    @BeforeAll
    static void seed() {
        Seed.sql(MODEL, "CREATE OR REPLACE TABLE T_PER_READ (ID INTEGER PRIMARY KEY, FIRST_NAME VARCHAR(100))",
                "test::PerReadRuntime");
        Seed.sql(MODEL, "INSERT INTO T_PER_READ VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')", "test::PerReadRuntime");
    }

    /** The query run on the server's project databases, its answer written into {@code sink}. */
    private static void read(ResultSink sink) throws Exception {
        com.legend.Execution.runOnProjectDatabases(
                com.legend.Compiler.query(com.legend.Compiler.compileModel(MODEL), QUERY), "test::PerReadRuntime",
                new Output.Rows(sink));
    }

    /** A collector whose first batch blocks the run until {@code release}, after counting down {@code inside}. */
    private static final class Stalled implements ResultSink {
        private final Collector rows = new Collector();
        private final CountDownLatch inside;
        private final CountDownLatch release;

        Stalled(CountDownLatch inside, CountDownLatch release) {
            this.inside = inside;
            this.release = release;
        }

        @Override
        public void answers(com.legend.result.Answer answer) {
            rows.answers(answer);
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) {
            rows.columns(columns);
        }

        @Override
        public void batch(Batch batch) throws java.io.IOException {
            rows.batch(batch);
            inside.countDown();
            try {
                if (!release.await(2 * BOUND_SECONDS, TimeUnit.SECONDS)) {
                    throw new java.io.IOException("the test never released the stalled reader");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new java.io.IOException("interrupted while stalled", e);
            }
        }

        @Override
        public void end() {
            rows.end();
        }
    }

    @Test
    @DisplayName("a reader that stops reading holds only its own connection: another request runs past it")
    void aStalledReaderHoldsOnlyItsOwnConnection() throws Exception {
        // warm: the project database made (once, single-flight) before either reader runs
        Collector warm = new Collector();
        read(warm);
        assertEquals(ROWS, warm.collected().rows());

        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Stalled stalled = new Stalled(inside, release);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> a = pool.submit(() -> {
                read(stalled);
                return null;
            });
            if (!inside.await(BOUND_SECONDS, TimeUnit.SECONDS)) {
                fail("reader A never reached its first batch");
            }
            Collector other = new Collector();
            Future<?> b = pool.submit(() -> {
                read(other);
                return null;
            });
            try {
                b.get(BOUND_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException waited) {
                release.countDown();
                fail("reader B waited " + BOUND_SECONDS + " s behind reader A, which had stopped reading: the project"
                        + " database is held by one request at a time (Sessions.locked)");
            }
            assertFalse(a.isDone(), "reader A is still stalled while B ran");
            assertEquals(ROWS, other.collected().rows(), "reader B's whole answer, read past the stalled reader");
            release.countDown();
            a.get(BOUND_SECONDS, TimeUnit.SECONDS);
            assertEquals(ROWS, stalled.rows.collected().rows(), "reader A's whole answer, once it reads again");
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("many readers at once on one project database each get the whole answer")
    void manyReadersAtOnceEachGetTheWholeAnswer() throws Exception {
        int readers = 32;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<List<List<Object>>>> answers = new ArrayList<>();
            for (int i = 0; i < readers; i++) {
                answers.add(pool.submit(() -> {
                    start.await();
                    Collector c = new Collector();
                    read(c);
                    return c.collected().rows();
                }));
            }
            start.countDown();
            for (Future<List<List<Object>>> answer : answers) {
                assertEquals(ROWS, answer.get(60, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
