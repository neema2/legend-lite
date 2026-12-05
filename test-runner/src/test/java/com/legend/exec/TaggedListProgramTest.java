package com.legend.exec;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.database.Databases;
import com.legend.executionplan.ExecutionPlan;
import com.legend.plan.QueryPlan;
import com.legend.testbackend.TestBackends;
import com.legend.testcases.PlanRoundTrip;
import com.legend.testing.Lean;
import com.legend.testing.Program;
import com.legend.testbackend.StorelessRuntime;
import com.legend.values.PureDateLiteral;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tagged lists in a test body (step 9's S4, 2026-11-30: split from {@link TaggedListTest}, whose queries go through
 * the product's plans): a let-bound {@code execute(...)} read in the body, an {@code executeInDb} grid, and asserts
 * under each judge -- a test's, so these run through the test runner, on its list.
 */
class TaggedListProgramTest {

    private static final String MODEL = TaggedListTest.MODEL;

    /** A query on a session the program's own connection literal names, as the corpus's tests do (its rows ordered:
     *  a row's cells read in a lambda are aggregated in the scan's order, and a union's is the planner's). */
    static final String CONN_LET =
            "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                    + "type=meta::relational::runtime::DatabaseType.DuckDB);\n"
                    + "let rs = meta::relational::metamodel::execute::executeInDb("
                    + "'select * from (select 1 as A, \\'x\\' as B union all select 2, \\'y\\') t order by A', $c);\n";

    private static Object program(Connection c, String body) throws Exception {
        return Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), CONN_LET + body + "}",
                StorelessRuntime.RUNTIME, c).one();
    }

    /** A store, a mapping and a runtime on the platform's DuckDB: the corpus's whole-TDS idiom over TYPED columns
     *  (an executeInDb grid's columns are untyped and take the variant lane: the test above). */
    private static final String STORE_MODEL = """
            Class t::Person { name: String[1]; age: Integer[1]; }
            ###Relational
            Database t::DB ( Table P (ID INTEGER PRIMARY KEY, NAME VARCHAR(200), AGE INTEGER) )
            ###Mapping
            Mapping t::M ( *t::Person : Relational { ~mainTable [t::DB] P name: P.NAME, age: P.AGE } )
            ###Connection
            RelationalDatabaseConnection t::C { store: t::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime t::RT { mappings: [t::M]; connections: [ t::DB: [ c0: t::C ] ]; }
            """;

    private static Object stored(Connection c, String body) throws Exception {
        return Program.last(STORE_MODEL, body, "t::RT", c).one();
    }

    @Test
    void aTypedRelationsCellsKeepTheRelationsOrder() throws Exception {
        // the tagged flatten over TYPED columns (ValueCollections.rowMajorTaggedList; the L2 audit, 2026-10-29):
        // rows numbered by the relation's own sort keys, a sorted star frame's too (a sorted table threw)
        try (Connection c = TestBackends.platform().open()) {
            try (java.sql.Statement st = c.createStatement()) {
                st.execute("CREATE TABLE P (ID INTEGER, NAME VARCHAR(200), AGE INTEGER)");
                st.execute("INSERT INTO P VALUES (10, 'p1', 30), (20, 'p2', 40)");
            }
            String project = "{|let result = execute(|t::Person.all()->project([p|$p.name, p|$p.age], ['name','age'])";
            String tail = ", t::M, t::RT.runtimeValue, []);";
            assertEquals(true, stored(c, project + "->sort(desc('name'))" + tail
                    + " ['p2', 40, 'p1', 30] == $result.values.rows.values;}"));
            assertEquals(false, stored(c, project + "->sort(desc('name'))" + tail
                    + " ['p1', 30, 'p2', 40] == $result.values.rows.values;}"));
            assertEquals(true, stored(c, project + "->sort(asc('name'))" + tail
                    + " ['p1', 30, 'p2', 40] == $result.values.rows.values;}"));
            // a relation of no order of its own: its cells in all-columns order (register S124)
            assertEquals(true, stored(c, project + tail + " ['p1', 30, 'p2', 40] == $result.values.rows.values;}"));
            assertEquals(4L, stored(c, project + tail + " $result.values.rows.values->size();}"));
            // a sorted STAR frame (a table's own columns, no projection): the finding's crash
            assertEquals(true, stored(c, "{|[20, 'p2', 40, 10, 'p1', 30] == #>{t::DB.P}#->sort(~NAME->descending());}"));
            assertEquals(false, stored(c, "{|[10, 'p1', 30, 20, 'p2', 40] == #>{t::DB.P}#->sort(~NAME->descending());}"));
        }
    }

    @Test
    void aFailingMultisetOverARawGridFailsUnderEachJudge() throws Exception {
        String[][] cases = {
                {"select * from (select 1 as A, \\'x\\' as B union all select 2, \\'y\\') t order by A",
                        "[1, 'x', 2, 'z']", "expected the elements [1, \"x\", 2, \"z\"] in any order, got [1, \"x\", 2, \"y\"]"},
                {"select 10 as A union all select 2", "[2, 11]", "expected the elements [2, 11] in any order, got [10, 2]"},
                {"select \\'b\\' as A union all select \\'a\\'", "['a', 'c']",
                        "expected the elements [\"a\", \"c\"] in any order, got [\"b\", \"a\"]"},
                {"select 10 as A, \\'b\\' as B union all select 2, \\'a\\'", "[2, 'a', 11, 'b']",
                        "expected the elements [2, \"a\", 11, \"b\"] in any order, got [10, \"b\", 2, \"a\"]"}};
        try (Connection c = TestBackends.platform().open()) {
            for (String[] q : cases) {
                String let = "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType.DuckDB);\n"
                        + "let rs = meta::relational::metamodel::execute::executeInDb('" + q[0] + "', $c);\n";
                for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                        com.legend.testplan.PlanningOptions.JudgeMode.DATABASE, com.legend.testplan.PlanningOptions.JudgeMode.BOTH)) {
                    Exception failed = assertThrows(Exception.class, () -> Program.last(
                            StorelessRuntime.with(MODEL, Databases.PLATFORM),
                            // assertSameElements (B3 step 4, 2026-11-24: a raw grid's order is the SQL text's, which the
                            // planner does not read, so an in-order assertEquals over it is refused)
                            let + "assertSameElements(" + q[1] + ", $rs.rows.values);}", StorelessRuntime.RUNTIME, c,
                            com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(mode)), mode + " " + q[1]);
                    // lite's own sentence, each side in its own order, the same under every judge (the user's judge
                    // model and the orchestrator's ruling, 2026-11-17: neither judge sorts for the message)
                    assertEquals(q[2], failed.getMessage(), mode + " " + q[1]);
                }
            }
        }
    }

    /** A raw grid's cell (an {@code executeInDb} grid's, its kind the wire's: no slot) as an assert's side beside a
     *  fused assert, under BOTH (G10, 2026-11-16, the corpus's {@code ddl::dropAndCreateTable}): the side keeps its own
     *  statement, decided by its shape at planning (DatabaseAsserts.attachHost). Fused, its column in the verdict
     *  statement took the other member's NULL pad of no type (DuckDB's JSON), which no Pure type names. */
    @Test
    void aRawGridCellBesideAFusedAssertHoldsUnderBoth() throws Exception {
        String body = "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType.DuckDB);\n"
                + "let rs = meta::relational::metamodel::execute::executeInDb("
                + "'select count(*) as N from (select 1 union all select 2) t', $c);\n"
                + "assertSize([1, 2], 2);\n"
                // (its one row read by toOne(), not at(0): a raw grid's order is its SQL text's, which the planner does
                // not read -- a position read of it is refused, ruling 5 of 2026-12-05; toOne() holds exactly when the
                // grid has the one row the SQL makes)
                + "assertEquals(2, $rs.rows->toOne().getInteger('N'));}";
        try (Connection c = TestBackends.platform().open()) {
            for (com.legend.testplan.PlanningOptions.JudgeMode mode : java.util.List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.BOTH)) {
                Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), body, StorelessRuntime.RUNTIME, c,
                        com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(mode));
            }
        }
    }

    @Test
    void anUntypedGridsCellsAreReadOnTheVariantLane() throws Exception {
        // the corpus's whole-TDS idiom (testUsingSameAggFunctionTwice: a literal list against $result.values.rows
        // .values, under == and under assertEquals) over an executeInDb grid, whose columns are UNTYPED: the
        // variant lane, one LIST over the grid in its own order (the typed columns' tagged flatten is the test
        // above; the L2 audit, 2026-10-29, found this test named for the flatten it never reached)
        try (Connection c = TestBackends.platform().open()) {
            // a raw grid's order is its SQL text's, which the planner does not read (B3 step 4, 2026-11-24): == compares
            // in order, so it is refused by name, as the assert of the same side is (the edition program's step 6,
            // 2026-11-27, the third review's M1: until then the cells were compared in the order they arrived, whatever
            // "order by" the text held); hasSameElements compares them in any order
            com.legend.error.ModelException unordered = org.junit.jupiter.api.Assertions.assertThrows(
                    com.legend.error.ModelException.class, () -> program(c, "[1, 'x', 2, 'y'] == $rs.rows.values;"));
            assertTrue(unordered.getMessage().contains("== compares two lists in order")
                    && unordered.getMessage().contains("hasSameElements"), unordered.getMessage());
            assertEquals(true, program(c, "hasSameElements([1, 'x', 2, 'y'], $rs.rows.values);"));
            assertEquals(true, program(c, "hasSameElements([2, 'y', 1, 'x'], $rs.rows.values);"));
            assertEquals(false, program(c, "hasSameElements([1.0, 'x', 2, 'y'], $rs.rows.values);"));
            assertEquals(false, program(c, "hasSameElements([1, 'x', 2], $rs.rows.values);"));
            assertEquals(4L, program(c, "$rs.rows.values->size();"));
            assertEquals(true, program(c, "$rs.rows.values->contains('y');"));
            assertEquals(false, program(c, "$rs.rows.values->contains('1');"));
            // under both judges (the database judge's canon over the cells as rows of a tagged value); order-free, as a
            // raw grid's order is the SQL text's, which the planner does not read (B3 step 4, 2026-11-24)
            Lean.Result both = Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM),
                    CONN_LET + "assertSameElements([1, 'x', 2, 'y'], $rs.rows.values);}", StorelessRuntime.RUNTIME, c,
                    com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.BOTH));
            assertEquals(true, both.one());
            // and under the database judge alone (the core program's 100% check, 2026-11-04: under BOTH a database
            // decline is the host's to decide, so the BOTH case alone does not show the database judge decides it)
            Lean.Result database = Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM),
                    CONN_LET + "assertSameElements([1, 'x', 2, 'y'], $rs.rows.values);}", StorelessRuntime.RUNTIME, c,
                    com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.DATABASE));
            assertEquals(true, database.one());
            // a row's cells read in a lambda are on the variant carrier: the literal list meets them there
            assertEquals(List.of(true, false), Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM),
                    CONN_LET + "$rs.rows->map(r | [1, 'x'] == $r.values);}", StorelessRuntime.RUNTIME, c)
                    .rows().stream().map(r -> r.get(0)).toList());
            // and under any operation over the rows, as any column is read (the planner-driver seam program's S3c,
            // 2026-10-31: the rows are the lists of their cells, the grid's report): a filter keeps the one row
            assertEquals(1L, program(c, "$rs.rows->filter(r | [2, 'y'] == $r.values)->size();"));
            // a row read both as its cells and by a column's name: refused by name, never a guess
            Exception mixed = assertThrows(Exception.class, () -> program(c,
                    "$rs.rows->map(r | ([1, 'x'] == $r.values) && ($r.A == 1));"));
            assertTrue(String.valueOf(mixed.getMessage()).contains("both as its cells"), mixed.toString());
            // the S3c audit (2026-10-31): one grid's names and cells in one statement are one grid's reports (until
            // then two reports' grids were compared by their rendered text, each with an alias of its own, and refused
            // as two grids)
            assertEquals(6L, program(c, "$rs.columnNames->size() + $rs.rows.values->size();"));
            // a second grid read by a column's name keeps its columns beside one read as cells (until then the
            // statement-wide decision made every raw grid of the statement its rows' cells)
            assertEquals(10L, program(c, "let rs2 = meta::relational::metamodel::execute::executeInDb("
                    + "'select 9 as Z', $c);\n"
                    + "$rs.rows->filter(r | [1, 'x'] == $r.values)->size()"
                    + " + $rs2.rows->map(x | $x.Z)->toOne()->cast(@Integer);"));
            // a raw grid's text: the product writes a relation's toString in the database (stage B's B2b S5a,
            // 2026-11-24), but a raw grid's columns exist only when the plan runs, so its text is refused by name (until
            // then the product refused any relation's toString at lowering, B17)
            Exception text = assertThrows(Exception.class, () -> program(c, "$rs->toString();"));
            assertTrue(String.valueOf(text.getMessage()).contains("a relation's toString over a raw grid (executeInDb):"
                    + " its columns exist only when the plan runs"), text.toString());
            // its CSV (stage B's B2b S5b, 2026-11-25; the review of S5b): the grid's report read when the plan runs, lite's
            // own CSV -- an empty text a String's, written "" (register S420) -- and under renderTdsNull refused by name,
            // the flag quoting a String's cell alone and the grid's types existing only when the plan runs
            assertEquals("A,B\n1,x\n2,y\n", program(c, "$rs->meta::relational::tests::csv::toCSV();"));
            // (a body of its own: a grid let and never read is a step before the last, which the program road refuses)
            assertEquals("E,F\n\"\",a b\n", Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM),
                    CONN_LET.substring(0, CONN_LET.indexOf("let rs")) + "meta::relational::metamodel::execute::executeInDb("
                    + "'select \\'\\' as E, \\'a b\\' as F', $c)->meta::relational::tests::csv::toCSV();}",
                    StorelessRuntime.RUNTIME, c).one());
            // no rows: the header line alone; one row whose one cell is null: an empty field and its own newline (the
            // user's ruling of 2026-11-25, Q-C, "Okay to both csv ones"; the review of e4bfa8677 asked for the grid's pins)
            String noConn = CONN_LET.substring(0, CONN_LET.indexOf("let rs"));
            assertEquals("A\n", Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), noConn
                    + "meta::relational::metamodel::execute::executeInDb('select 1 as A where 1 = 0', $c)"
                    + "->meta::relational::tests::csv::toCSV();}", StorelessRuntime.RUNTIME, c).one());
            assertEquals("A\n\n", Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), noConn
                    + "meta::relational::metamodel::execute::executeInDb('select cast(null as varchar) as A', $c)"
                    + "->meta::relational::tests::csv::toCSV();}", StorelessRuntime.RUNTIME, c).one());
            Exception flagged = assertThrows(Exception.class, () -> program(c,
                    "$rs->meta::relational::tests::csv::toCSV(true);"));
            assertTrue(String.valueOf(flagged.getMessage()).contains("a relation's toCSV with renderTdsNull over a raw"
                    + " grid (executeInDb): its columns' types exist only when the plan runs"), flagged.toString());
            // (on the edge a raw grid's text is refused by name: TaggedListEdgeTest, the edge's test -- F's census
            // line A5, 2026-11-17: a product test names no edge class)
        }
    }
}
