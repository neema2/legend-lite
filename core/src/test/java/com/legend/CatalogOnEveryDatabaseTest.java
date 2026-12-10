// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.database.Databases;
import com.legend.executionplan.ExecutionPlan;
import com.legend.model.ConnectionDefinition.DatabaseType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * EVERY CATALOG STATEMENT ON THE PROCESS'S IN-PROCESS CATALOG (B4, 2026-11-11, the user's ruling "B4 sounds good for
 * now", reconfirmed that day: the server forms of the system metamodel store deleted, census M5 and M6): on every
 * relational database, a query, a program and a test body reading the store alone are planned onto the catalog of the
 * runtime's own engine where the platform runs it in process, the platform's own engine's for a server -- written in
 * that catalog's dialect, so the plan is the one the catalog's own engine makes -- and a statement of a body on a server
 * reading the store alone is routed there beside the body's own database. Planning only: the embedded and cloud
 * servers run these on their lanes (the Postgres matrix's catalog cells, {@code DataDeliveryMatrixPostgresTest}).
 */
// step 9's S4 (2026-11-30): the three tests that plan a test body are CatalogOnEveryDatabaseProgramTest's, on the test runner's list
class CatalogOnEveryDatabaseTest {

    private static final String CATALOG = "meta::pure::metamodel::type::Class.all()->filter(c|$c.name == 'Item')"
            + "->project(~[name: c|$c.name])";

    private static String model(DatabaseType type) {
        return """
                Class s::Item { id: Integer[1]; name: String[0..1]; }
                ###Relational
                Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(20) ) )
                ###Mapping
                Mapping s::M ( *s::Item: Relational { ~mainTable [s::DB] T id: [s::DB] T.ID, name: [s::DB] T.NAME } )
                ###Connection
                RelationalDatabaseConnection s::Conn
                {
                    store: s::DB;
                    type: %s;
                    specification: LocalH2 { };
                    auth: DefaultH2;
                }
                ###Runtime
                Runtime s::RT { mappings: [s::M]; connections: [ s::DB: [ c1: s::Conn ] ]; }
                """.formatted(type.name());
    }

    /** The engine of the catalog a runtime on {@code type} reads the store on: its own in process, else the
     *  platform's. */
    private static DatabaseType catalogOf(DatabaseType type) {
        return Databases.dialect(type).inProcess() ? type : Databases.PLATFORM;
    }

    private static boolean onTheCatalogOf(ExecutionPlan.Target target, DatabaseType type) {
        return target.database() instanceof ExecutionPlan.Database.System s
                && com.legend.planner.ConnectionPlans.model(s.type()) == catalogOf(type);
    }

    /** A product query and a writing program reading the store alone: on the catalog, its plan the catalog's own
     *  engine's. */
    @Test
    void aQueryAndAProgramReadingTheStoreRunOnTheCatalog() {
        for (DatabaseType type : Databases.relational()) {
            var ctx = Compiler.compileModel(model(type));
            var onCatalog = Compiler.compileModel(model(catalogOf(type)));
            for (String query : List.of("|" + CATALOG,
                    "{|let s = " + CATALOG + "->meta::legend::lite::stage(); $s;}")) {
                ExecutionPlan plan = Compiler.query(ctx, query).executionPlan("s::RT");
                for (ExecutionPlan.Sql sql : sqls(plan.root())) {
                    assertTrue(onTheCatalogOf(sql.target(), type), type + " " + query + ": " + sql.target());
                }
                assertEquals(com.legend.executionplan.PlanJson.write(Compiler.query(onCatalog, query)
                        .executionPlan("s::RT")), com.legend.executionplan.PlanJson.write(plan), type + " " + query);
            }
        }
    }

    /**
     * A writing program reading the system store in one statement and the user's store in another is refused by name
     * on every database, whichever comes first (the B4 audit's finding 3): as the second statement is prepared, before
     * it is written -- the catalog's read first, on the catalog's pass; the user's first, on the runtime's (where the
     * runtime's dialect stages no query's rows, its own refusal of the user's statement comes first).
     */
    @Test
    void aProgramReadingTheStoreBesideTheUsersIsRefusedByName() {
        String catalog = "let c = " + CATALOG + "->meta::legend::lite::stage();";
        String user = "let u = s::Item.all()->project(~[n:x|$x.name])->meta::legend::lite::stage();";
        for (DatabaseType type : Databases.relational()) {
            var ctx = Compiler.compileModel(model(type));
            for (String program : List.of("{| " + catalog + " " + user + " $u;}", "{| " + user + " " + catalog
                    + " $c;}")) {
                RuntimeException refused = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                        () -> Compiler.query(ctx, program).executionPlan("s::RT"), type + " " + program);
                boolean named = refused instanceof com.legend.error.NotImplementedException
                        && refused.getMessage().contains("system metamodel store beside another source");
                boolean userFirstOnItsOwn = program.indexOf(user) < program.indexOf(catalog)
                        && refused instanceof com.legend.sql.DialectCapability
                        && refused.getMessage().contains("temporary table");
                assertTrue(named || userFirstOnItsOwn, type + " " + program + ": " + refused);
            }
        }
    }

    /** Every SQL statement {@code node} sends. */
    private static List<ExecutionPlan.Sql> sqls(ExecutionPlan.Node node) {
        return switch (node) {
            case ExecutionPlan.TdsResult t -> List.of(t.sql());
            case ExecutionPlan.Check c -> List.of(c.sql());
            case ExecutionPlan.Update u -> List.of(u.sql());
            case ExecutionPlan.Effect e -> List.of(e.sql());
            case ExecutionPlan.Keyed k -> List.of(k.keys(), k.body());
            case ExecutionPlan.Load l -> List.of();
            case ExecutionPlan.Constant c -> List.of();
            case ExecutionPlan.Sequence q -> q.steps().stream().flatMap(n -> sqls(n).stream()).toList();
        };
    }

}
