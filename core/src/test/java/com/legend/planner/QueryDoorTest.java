// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.database.Databases;
import com.legend.error.NotImplementedException;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;

/**
 * THE QUERY DOOR (the test-is-the-product plan's M3c, B12 item 1, B6): a product query holding a kind only a test's
 * program holds is refused by name before anything is planned; {@code fail} (a raise) and the plan's own runtime's
 * test data (its target's setup) are the product's, as M3a measured them in working queries.
 */
class QueryDoorTest {

    private static final String CONN_LET =
            "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                    + "type=meta::relational::runtime::DatabaseType.DuckDB);\n";

    /** Two runtimes over one store: {@code x::Seeded}'s connection declares test data, {@code x::Plain}'s none. */
    private static final String SEEDED = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::SeededConn
            {
                store: x::DB;
                type: H2;
                specification: LocalH2 { testDataSetupCSV: 'default\\nFIRM\\nID,NAME\\n1,Acme\\n'; };
                auth: DefaultH2;
            }
            RelationalDatabaseConnection x::PlainConn
            {
                store: x::DB;
                type: H2;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::Seeded { mappings: [x::M]; connections: [ x::DB: [ env: x::SeededConn ] ]; }
            Runtime x::Plain { mappings: [x::M]; connections: [ x::DB: [ env: x::PlainConn ] ]; }
            """;

    private static TypedQuery storeless(String body) {
        return Compiler.query(Compiler.compileModel(StorelessRuntime.with("", Databases.PLATFORM)), body);
    }

    private static String refusal(TypedQuery query, String runtime) {
        return assertThrows(NotImplementedException.class, () -> query.executionPlan(runtime)).getMessage();
    }

    @Test
    void anAssertIsRefusedByName() {
        assertEquals("an assert in a query: asserts are a test's, and the product's query door plans none",
                refusal(storeless("|assert(1 == 1)"), StorelessRuntime.RUNTIME));
        assertEquals("an assert in a query: asserts are a test's, and the product's query door plans none",
                refusal(storeless("{|let x = 1; assertEquals(1, $x);}"), StorelessRuntime.RUNTIME));
    }

    @Test
    void anAssertErrorIsRefusedByItsName() {
        assertEquals("an assertError in a query: asserts are a test's, and the product's query door plans none",
                refusal(storeless("{|assertError(|[1,2]->at(3), 'x')}"), StorelessRuntime.RUNTIME));
    }

    @Test
    void anEffectIsRefusedByName() {
        assertEquals("an effect in a query: effects run in a test's program, and the product's query door plans none",
                refusal(storeless(CONN_LET + "meta::relational::metamodel::execute::executeInDb('Create Table q(i INT);',"
                        + " $c, 0, 1000); 1;}"), StorelessRuntime.RUNTIME));
    }

    /** An {@code executeInDb}'s read -- a statement's own SQL text -- is the TEST road's: every product door refuses
     *  it by name, before anything is planned (2026-11-13, the user's ruling (a) on the orchestrator's item 5: until
     *  then a product query planned it, its text sent as written); its writes are effects, refused above. The test
     *  door's scan does not hold it, so a test's program plans it (TestDoorTest). */
    @Test
    void anExecuteInDbsReadIsRefusedByNameOnEveryProductDoor() {
        String refused = "an executeInDb's SQL in a query: a statement's own SQL text is the test road's (PCT and the"
                + " corpus); the product's one authored SQL is the playground, and the product's query door plans none";
        String rows = CONN_LET + "meta::relational::metamodel::execute::executeInDb('select 7 as A', $c)"
                + ".rows->map(r|$r.values);}";
        String names = CONN_LET + "meta::relational::metamodel::execute::executeInDb('select 7 as A', $c).columnNames;}";
        String grid = CONN_LET + "meta::relational::metamodel::execute::executeInDb('select 7 as A', $c, 0, 1000);}";
        for (String body : java.util.List.of(rows, names, grid)) {
            assertEquals(refused, refusal(storeless(body), StorelessRuntime.RUNTIME), body);
            assertEquals(refused, assertThrows(NotImplementedException.class,
                    () -> storeless(body).plan(StorelessRuntime.RUNTIME)).getMessage(), body);
            assertEquals(refused, assertThrows(NotImplementedException.class,
                    () -> storeless(body).projectPlan(StorelessRuntime.RUNTIME)).getMessage(), body);
        }
        // the hosts' doors: a snapshot's stream and copy, each over the query a request carries (a table output's rows
        // are planned through executionPlan too, OutputPlan, once they read one of the page's tables)
        String model = StorelessRuntime.with("", Databases.PLATFORM);
        String lambda = com.legend.parser.SpecParser.lambdaJson(grid, false);
        java.util.Map<String, Object> copy = new java.util.LinkedHashMap<>();
        copy.put("databaseType", "DuckDB");
        copy.put("model", model);
        copy.put("runtime", StorelessRuntime.RUNTIME);
        copy.put("lambda", lambda);
        copy.put("table", "snapped");
        assertEquals(refused, assertThrows(NotImplementedException.class,
                () -> planner.Boundary.snapCopy(com.legend.json.Json.toCompact(copy))).getMessage());
        java.util.Map<String, Object> stream = new java.util.LinkedHashMap<>(copy);
        stream.put("plane", "warehouse");
        assertEquals(refused, assertThrows(NotImplementedException.class,
                () -> planner.Boundary.snapStream(com.legend.json.Json.toCompact(stream))).getMessage());
        // the test door's scan: no test-only kind, so a test's program plans the statement
        TypedQuery read = storeless(rows);
        assertNull(new QueryDoor.Scan(read, StorelessRuntime.RUNTIME).of(read.body().get(1)));
        assertEquals(QueryDoor.TestOnly.RAW_SQL,
                new QueryDoor.Scan(read, StorelessRuntime.RUNTIME).refusedByTheProduct(read.body().get(1)));
    }

    @Test
    void aLetBoundExecuteIsRefusedAndAFailIsNoAssert() {
        TypedQuery let = Compiler.query(Compiler.compileModel(SEEDED), "{| let r = meta::pure::router::execute("
                + "|x::Firm.all()->project([f|$f.name], ['name']), x::M, x::Plain.runtimeValue, []);\n"
                + "$r.values;}");
        assertEquals("a let-bound execute(...) in a query: Pure runs it at the let, a test's eager run; a query reads"
                + " an execute(...)'s result inline, and the product's query door plans none", refusal(let, "x::Plain"));
        // fail is a raise, not a verdict: a Cypher write's guard calls it (M3a)
        TypedQuery raise = storeless("|fail('no')");
        assertNull(new QueryDoor.Scan(raise, StorelessRuntime.RUNTIME).of(raise.body().get(0)));
    }

    @Test
    void anotherRuntimesTestDataIsRefusedAndThePlansOwnIsItsSetup() {
        String read = "|x::Firm.all()->project([f|$f.name], ['name'])->from(x::M, x::Seeded)";
        assertEquals("the test data of a runtime that is not the plan's in a query: seeds are a test's; the plan's own"
                + " runtime's are its target's setup, and the product's query door plans none",
                refusal(Compiler.query(Compiler.compileModel(SEEDED), read), "x::Plain"));
        // the plan's own runtime: its test data is its target's setup step
        ExecutionPlan own = Compiler.query(Compiler.compileModel(SEEDED), read).executionPlan("x::Seeded");
        assertInstanceOf(ExecutionPlan.TdsResult.class, own.root());
        assertFalse(own.answerSql().target().loads().isEmpty(), "the declared rows, the target's load");
    }

    /** M3f, D15: an inline execute(...)'s result read lazily is the product's: planned as its chain, its activity's
     *  comment the reading statement's own stamp. */
    @Test
    void anInlineLazyExecuteReadIsPlanned() {
        String model = SEEDED.replace("type: H2;", "type: DuckDB;");
        String run = "meta::pure::router::execute(|x::Firm.all()->project([f|$f.name], ['name']), x::M,"
                + " x::Seeded.runtimeValue, [])";
        ExecutionPlan values = Compiler.query(Compiler.compileModel(model), "|" + run + ".values")
                .executionPlan("x::Seeded");
        assertInstanceOf(ExecutionPlan.TdsResult.class, values.root());
        assertNull(values.answerSql().stamp(), "no activity read, no stamp");
        ExecutionPlan comment = Compiler.query(Compiler.compileModel(model), "|" + run
                + ".activities->at(0)->cast(@meta::relational::mapping::RelationalActivity).comment")
                .executionPlan("x::Seeded");
        assertEquals("#stamp0", comment.answerSql().stamp(), "the reader runs the frame: its own stamp");
    }

    /** SPIKE 5 round 2 (scratch, never lands): the instanceOf-filtered activities shape through the product door. */
    @Test
    void spike5ProductActivitySqlShapes() {
        String model = SEEDED.replace("type: H2;", "type: DuckDB;");
        String run = "meta::pure::router::execute(|x::Firm.all()->project([f|$f.name], ['name']), x::M,"
                + " x::Seeded.runtimeValue, [])";
        java.util.List<String> shapes = java.util.List.of(
                run + ".activities->filter(a|$a->instanceOf(meta::relational::mapping::RelationalActivity))->at(0)"
                        + "->cast(@meta::relational::mapping::RelationalActivity).sql",
                run + ".activities->at(0)->cast(@meta::relational::mapping::RelationalActivity).sql");
        for (String q : shapes) {
            com.legend.compiler.spec.ResultEnvelopeSplice.SPIKE5.clear();
            String out;
            try {
                ExecutionPlan p = Compiler.query(Compiler.compileModel(model), "|" + q).executionPlan("x::Seeded");
                String r = String.valueOf(p.root());
                out = "root=" + p.root().getClass().getSimpleName() + " :: " + r.substring(0, Math.min(600, r.length()));
            } catch (RuntimeException e) {
                out = "REFUSED " + e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            System.out.println("[spike5-product] " + q.substring(run.length()) + " :: arms="
                    + com.legend.compiler.spec.ResultEnvelopeSplice.SPIKE5.keySet() + " :: " + out);
        }
    }

    /** The M3 audit's gap: an assert reached through a user function's body is refused at the query door too. */
    @Test
    void anAssertInsideAUserFunctionIsRefused() {
        TypedQuery query = Compiler.query(Compiler.compileModel(StorelessRuntime.with(
                "function x::check(i: Integer[1]): Boolean[1] { assert($i > 0) }", Databases.PLATFORM)),
                "|x::check(1)");
        assertEquals("an assert in a query: asserts are a test's, and the product's query door plans none",
                refusal(query, StorelessRuntime.RUNTIME));
    }
}
