// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.testbackend.TestBackends;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A LET IS EVALUATED WHERE IT IS WRITTEN (the let-order fix, 2026-12-06): Pure binds a let's value at its statement, so
 * a let that reads a table holds the rows as they were there, whatever a later statement writes. Each case its own
 * package -- a fresh session, its setup making a table with one row.
 */
class LetOrderTest {

    private static String model(String db) {
        String conn = "x::conn()";
        return """
                Class x::Firm { name: String[1]; }
                ###Relational
                Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
                ###Mapping
                Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
                ###Connection
                RelationalDatabaseConnection x::Conn
                {
                    store: x::DB;
                    type: DBTYPE;
                    specification: LocalH2 { };
                    auth: DefaultH2;
                }
                ###Runtime
                Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
                ###Pure
                function x::conn(): meta::external::store::relational::runtime::TestDatabaseConnection[1]
                {
                  ^meta::external::store::relational::runtime::TestDatabaseConnection(
                      type=meta::relational::runtime::DatabaseType.DBTYPE)
                }
                function x::count(): Integer[1]
                {
                  x::Firm.all()->project([f|$f.name], ['name'])->size()
                }
                function x::fresh(): Boolean[1]
                {
                  meta::relational::metamodel::execute::executeInDb('drop table if exists FIRM;', CONN, 0, 1000);
                  meta::relational::metamodel::execute::executeInDb('create table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32));', CONN, 0, 1000);
                  meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (1, \\'Setup\\');', CONN, 0, 1000);
                  true;
                }
                function <<test.BeforePackage>> a::setUp(): Boolean[1] { x::fresh() }
                function <<test.Test>> a::letThenEffect(): Boolean[1]
                {
                  let before = x::count();
                  meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (900, \\'A\\');', CONN, 0, 1000);
                  assertEquals(1, $before);
                }
                function <<test.BeforePackage>> b::setUp(): Boolean[1] { x::fresh() }
                function <<test.Test>> b::letReadAroundAnEffect(): Boolean[1]
                {
                  let n = x::count();
                  assertEquals(1, $n);
                  meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (901, \\'B\\');', CONN, 0, 1000);
                  assertEquals(1, $n);
                  assertEquals(2, x::count());
                }
                function <<test.BeforePackage>> d::setUp(): Boolean[1] { x::fresh() }
                function <<test.Test>> d::aLetReadThroughAnotherLet(): Boolean[1]
                {
                  let a = x::count();
                  let b = $a + 1;
                  meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (902, \\'D\\');', CONN, 0, 1000);
                  assertEquals(2, $b);
                }
                function <<test.BeforePackage>> e::setUp(): Boolean[1] { x::fresh() }
                function <<test.Test>> e::aLambdaLetReadsWhereItIsApplied(): Boolean[1]
                {
                  let q = {|x::count()};
                  meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (903, \\'E\\');', CONN, 0, 1000);
                  assertEquals(2, $q->eval());
                }
                function <<test.BeforePackage>> c::setUp(): Boolean[1] { x::fresh() }
                function <<test.Test>> c::letWithNoEffectAfter(): Boolean[1]
                {
                  let n = x::count();
                  assertEquals(1, $n);
                }
                """.replace("DBTYPE", db).replace("CONN", conn);
    }

    private static final String CONN = "^meta::external::store::relational::runtime::TestDatabaseConnection("
            + "type=meta::relational::runtime::DatabaseType.DuckDB)";

    /** The plan of {@code body} (a lambda over {@link #model}'s DuckDB), written as the test plan's JSON. */
    private static String planned(String body) {
        ModelContext ctx = Compiler.compileModel(model("DuckDB"));
        return com.legend.testexecutionplan.TestPlanJson.write(com.legend.testdoor.TestExecution.planBody(
                Compiler.query(ctx, body), "x::RT", com.legend.testdoor.ExecuteOptions.NONE));
    }

    @org.junit.jupiter.api.Test
    void aLetWithNoEffectAfterItStaysASplice_itsValueHeldOnlyAcrossAnEffect() {
        String insert = "meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (9,"
                + " \\'E\\');', " + CONN + ", 0, 1000);";
        String splice = planned("{|let n = x::count(); assertEquals(1, $n); " + insert
                + " assertEquals(2, x::count());}");
        assertEquals(false, splice.contains("legend_stage_n_value"),
                "read before the effect: spliced into its reader, no table made -- the SQL as before the fix");
        String held = planned("{|let n = x::count(); " + insert + " assertEquals(1, $n);}");
        assertEquals(true, held.contains("legend_stage_n_value0"),
                "read after the effect: computed into a temporary table at its turn, its reader reading that cell");
    }

    @org.junit.jupiter.api.Test
    void aLetOfRowsReadAfterAnEffectIsRefusedByName() {
        String body = "{|let r = x::Firm.all()->project([f|$f.name], ['name']);"
                + " meta::relational::metamodel::execute::executeInDb('insert into FIRM (ID, NAME) values (9,"
                + " \\'E\\');', " + CONN + ", 0, 1000);"
                + " assertEquals(1, $r->size());}";
        RuntimeException e = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> planned(body));
        org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("the let 'r' reads the database, and"
                + " statement 3 reads it after the database effect at statement 2"), e.getMessage());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"duckdb", "h2"})
    void aLetHoldsTheRowsAsTheyWereWhereItIsWritten(String lane) throws Exception {
        com.legend.testbackend.TestBackend backend = TestBackends.named(lane);
        String db = backend.type().name();
        Compiler.ParsedModule parsed = Compiler.parseSources(List.of(new Compiler.ModelSource("t.pure", model(db))));
        ModelContext ctx = Compiler.buildModule(parsed.model()).context();
        PureTests.Discovery found = PureTests.discover(parsed.model(), Set.of());
        try (PureTestRunner runner = new PureTestRunner(ctx, "x::RT",
                backend::openSession,
                List.of(), found.setupsByPackage(), TestObserver.NONE)) {
            List<String> failed = new java.util.ArrayList<>();
            for (PureTests.TestCase t : found.runnable()) {
                PureTestRunner.Result r = runner.run(t);
                if (r.status() != PureTestRunner.Status.PASS) {
                    failed.add(r.fqn() + ": " + r.reason());
                }
            }
            assertEquals(List.of(), failed, db);
        }
    }
}
