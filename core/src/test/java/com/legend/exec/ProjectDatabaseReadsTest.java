// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.executionplan.ExecutionPlan;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.ConnectionSpecification;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.legend.exec.PlanRunnerTest.inMemory;
import static com.legend.exec.PlanRunnerTest.plan;
import static com.legend.exec.PlanRunnerTest.run;
import static com.legend.exec.PlanRunnerTest.statement;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE SESSIONS A REQUEST GETS ON A PROJECT'S KEPT IN-MEMORY DATABASE (the connection-per-read spike, 2026-12-10,
 * docs/CONNECTION_PER_READ_DESIGN_2026_12_10.md, step 1 of neema2/legend-lite#171; proposed by the contributor, awaiting
 * the owner's ruling): on DuckDB, a connection of the request's own onto the one database made for the project; on
 * SQLite, still the kept session's one connection, one request at a time. The door-level witness that a stalled reader
 * holds no other request is {@code server.ConnectionPerReadTest}.
 */
class ProjectDatabaseReadsTest {

    /** A project's database on {@code type}, in memory, made once with a table of two rows (its ONCE load), and
     *  {@code perAcquisition} as a load each acquisition establishes. */
    private static ExecutionPlan.Target projectTarget(DatabaseType type, String table,
            ExecutionPlan.LoadStep... perAcquisition) {
        ExecutionPlan.Database db = new ExecutionPlan.Database.Declared(com.legend.planner.ConnectionPlans.of(
                inMemory("s::PerRead", type, new ConnectionSpecification.InMemory())),
                new ExecutionPlan.Project("per-read/" + java.util.UUID.randomUUID(), null));
        ExecutionPlan.Target bare = bare(db);
        ExecutionPlan.Load made = com.legend.planner.LoadPlanner.load(ExecutionPlan.Load.Cadence.ONCE, List.of(
                statement("CREATE TABLE " + table + " (ID INTEGER)"),
                statement("INSERT INTO " + table + " VALUES (1), (2)")), bare);
        List<ExecutionPlan.Load> loads = perAcquisition.length == 0 ? List.of(made) : List.of(made,
                com.legend.planner.LoadPlanner.load(ExecutionPlan.Load.Cadence.PER_ACQUISITION,
                        List.of(perAcquisition), bare));
        return new ExecutionPlan.Target(db, List.of(), loads, null, bare.settings(), null);
    }

    private static ExecutionPlan.Target bare(ExecutionPlan.Database db) {
        return new ExecutionPlan.Target(db, List.of(), List.of(), null, TestBackends.settings(db.type()), null);
    }

    /** {@code table}'s row count read on {@code session}, by a statement of the database's bare target. */
    private static String count(Sessions.Session session, ExecutionPlan.Target target, String table) throws Exception {
        return run(plan("SELECT CAST(COUNT(*) AS VARCHAR) FROM " + table, bare(target.database())),
                PlanSessions.of(session));
    }

    @Test
    void onDuckDbEachRequestReadsOnAConnectionOfItsOwnOntoTheOneMadeDatabase() throws Exception {
        ExecutionPlan.Target target = projectTarget(DatabaseType.DuckDB, "PER_READ_T");
        Sessions.Session first = PlanSessions.projectDatabase(target);
        Sessions.Session second = PlanSessions.projectDatabase(target);
        try {
            // both open at once, on one thread: two connections, neither waiting on the other's lock
            assertNotEquals(Sessions.identity(first), Sessions.identity(second), "a connection of each request's own");
            assertEquals("2", count(first, target, "PER_READ_T"), "the table the project's database was made with");
            assertEquals("2", count(second, target, "PER_READ_T"), "the same database, read on the other connection");
        } finally {
            first.close();
        }
        assertTrue(Sessions.closed(first), "a request's connection closes with it");
        assertEquals("2", count(second, target, "PER_READ_T"), "another request's connection reads on");
        second.close();
        try (Sessions.Session next = PlanSessions.projectDatabase(target)) {
            assertEquals("2", count(next, target, "PER_READ_T"), "the kept database outlives its requests");
        }
    }

    @Test
    void onDuckDbALoadEachAcquisitionWouldRunIsRefusedByName() {
        ExecutionPlan.Target target = projectTarget(DatabaseType.DuckDB, "PER_READ_SETUP_T",
                statement("DROP TABLE IF EXISTS PER_READ_SETUP_T"));
        var refused = assertThrows(IllegalStateException.class, () -> PlanSessions.projectDatabase(target));
        assertTrue(refused.getMessage().contains("load(s) on every acquisition of the DuckDB project database"),
                refused.getMessage());
    }

    @Test
    void onSqliteARequestIsStillAViewOfTheKeptConnection() throws Exception {
        ExecutionPlan.Target target = projectTarget(DatabaseType.SQLite, "PER_READ_SQLITE_T");
        // (the lock is reentrant: one thread's two views wait on nothing)
        try (Sessions.Session first = PlanSessions.projectDatabase(target);
                Sessions.Session second = PlanSessions.projectDatabase(target)) {
            assertSame(Sessions.identity(first), Sessions.identity(second), "one connection, one request at a time");
            assertEquals("2", count(first, target, "PER_READ_SQLITE_T"));
        }
    }
}
