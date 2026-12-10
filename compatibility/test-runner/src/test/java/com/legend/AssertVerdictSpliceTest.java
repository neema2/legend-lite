// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testdoor.ExecuteOptions;
import com.legend.testing.Lean;
import com.legend.testing.Program;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * V7 batch 2, the SPLICE PIN (V7_ASSERT_VERDICT_CHARTER §5-4): a
 * statement-root assert whose ARGUMENTS read an {@code execute()}
 * handle adjudicates through the production verdict path — the
 * result-envelope splice ({@code ResultEnvelopeSplice}) serves the
 * verdict side evaluation exactly as it serves ordinary statements
 * (audit 19d B2: the platform's result frame owns the envelope).
 * Before this leg the verdict lane compiled {@code $result.values}
 * reads as raw variable reads and walled ("no row scope") — the
 * corpus dual-channel census's largest decline class.
 */
class AssertVerdictSpliceTest {

    private static final String MODEL = """
            Class e::Person { name: String[1]; age: Integer[1]; nick: String[0..1]; }
            function meta::pure::functions::asserts::assertEquals(expected:Any[*], actual:Any[*]):Boolean[1]
            {
                if(eq($expected->size(), 1) && eq($actual->size(), 1),
                   | assertEquals($expected, $actual, '\\nexpected: %r\\nactual:   %r', [$expected->toOne(), $actual->toOne()]),
                   | assertEquals($expected, $actual, '\\nexpected: %s\\nactual:   %s', [$expected->map(x | $x->toRepresentation())->joinStrings('[', ', ', ']'), $actual->map(x | $x->toRepresentation())->joinStrings('[', ', ', ']')]));
            }
            function meta::pure::functions::asserts::assertEquals(expected:Any[*], actual:Any[*], formatString:String[1], formatArgs:Any[*]):Boolean[1]
            {
                assert(equal($expected, $actual), $formatString, $formatArgs);
            }
            function meta::pure::functions::asserts::assert(condition:Boolean[1], formatString:String[1], formatArgs:Any[*]):Boolean[1]
            {
                assert($condition, | format($formatString, $formatArgs));
            }
            function meta::pure::functions::asserts::assertSize(collection:Any[*], size:Integer[1]):Boolean[1]
            {
                assertSize($collection, $size, '%s', ['size']);
            }
            function meta::pure::functions::asserts::assertSize(collection:Any[*], size:Integer[1], formatString:String[1], formatArgs:Any[*]):Boolean[1]
            {
                assert($collection->size() == $size, $formatString, $formatArgs);
            }
            function meta::pure::functions::asserts::assertContains(collection:Any[*], value:Any[1]):Boolean[1]
            {
                assertContains($collection, $value, 'does not contain');
            }
            function meta::pure::functions::asserts::assertContains(collection:Any[*], value:Any[1], message:String[1]):Boolean[1]
            {
                assert($collection->contains($value), $message);
            }
            function meta::relational::mapping::sql(result:meta::pure::mapping::Result<Any|*>[1]):String[1]
            {
                $result->meta::relational::mapping::sql(0)
            }
            function meta::relational::mapping::sql(result:meta::pure::mapping::Result<Any|*>[1], activityNumber:Integer[1]):String[1]
            {
                $result.activities->filter(a | $a->instanceOf(meta::relational::mapping::RelationalActivity))->at($activityNumber)->cast(@meta::relational::mapping::RelationalActivity).sql
            }
            function meta::relational::mapping::sqlRemoveFormatting(result:meta::pure::mapping::Result<Any|*>[1]):String[1]
            {
                $result->meta::relational::mapping::sqlRemoveFormatting(0);
            }
            function meta::relational::mapping::sqlRemoveFormatting(result:meta::pure::mapping::Result<Any|*>[1], activityNumber:Integer[1]):String[1]
            {
                $result->meta::relational::mapping::sql($activityNumber)->meta::relational::mapping::sqlRemoveFormatting()
            }
            function meta::relational::mapping::sqlRemoveFormatting(sql:String[1]):String[1]
            {
                $sql->replace('\\n', '')->replace('\\t', '')
            }
            ###Relational
            Database e::DB (
              Table P (ID INTEGER PRIMARY KEY, NAME VARCHAR(200), AGE INTEGER, NICK VARCHAR(50))
            )
            ###Mapping
            Mapping e::M (
              *e::Person : Relational { ~mainTable [e::DB] P
                name: P.NAME,
                age: P.AGE,
                nick: P.NICK }
            )
            ###Connection
            RelationalDatabaseConnection e::DBDuckDB { store: e::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime e::RT { mappings: [e::M]; connections: [ e::DB: [ c0: e::DBDuckDB ] ]; }
            """;

    private static Connection conn;

    @BeforeAll
    static void setUp() throws SQLException {
        conn = TestBackends.platform().open();
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE P (ID INTEGER, NAME VARCHAR(200),"
                    + " AGE INTEGER, NICK VARCHAR(50))");
            st.execute("INSERT INTO P VALUES (10,'p1',30,NULL),"
                    + "(20,'p2',40,NULL)");
        }
    }

    @AfterAll
    static void tearDown() throws SQLException {
        conn.close();
    }

    /** {@code query} in the compatibility edge's plan style: these read an activity's SQL, which is lite's own SQL
     *  for the database it ran on (C14, 2026-12-03; legend-engine's text until A2, 2026-11-19). */
    private static Lean.Result run(String query) throws SQLException {
        return com.legend.testing.EdgeProgram.last(MODEL, query, "e::RT", conn, com.legend.testing.EdgeProgram.upstream());
    }

    /** {@code query} in the product's own plan style, the lane's judge: where the product's form decides (a relation
     *  counted as one value is refused at planning, before any engine text is asked for). */
    private static Lean.Result runProduct(String query) throws SQLException {
        return Program.last(MODEL, query, "e::RT", conn, Program.defaults());
    }

    /** {@code query} under backwards-compatibility mode's rules (upstream's), the lane's judge. */
    private static Lean.Result runCompat(String query) throws SQLException {
        // on the edge's door: its style and its run hook together (census C1, 2026-11-17: whose words a run writes is
        // the style's at planning and the hook's at run, one choice)
        return com.legend.testing.EdgeProgram.run(MODEL, query, "e::RT", conn).side();
    }

    @Test
    @DisplayName("assertEquals over $result.values reads adjudicates (splice pin)")
    void assertOverExecuteHandleAdjudicates() throws Exception {
        Object v = run(
                "{|let result = execute(|e::Person.all()"
                + "->filter(p|$p.age > 0), e::M, e::RT.runtimeValue, []);"
                + " assertEquals(['p1','p2'],"
                + " $result.values.name->sort());}").one();
        assertEquals(Boolean.TRUE, v);
    }

    @Test
    @DisplayName("sql(result) reads the activity log — the frame's own"
            + " rendered SQL (engine helperFunctions bodies, verbatim)")
    void sqlReadFoldsToFrameRender() throws Exception {
        Object v = run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name], ['name']), e::M, e::RT.runtimeValue, []);"
                + " $result.activities->filter(a|$a->instanceOf("
                + "meta::relational::mapping::RelationalActivity))->at(0)"
                + "->cast(@meta::relational::mapping::RelationalActivity)"
                + ".sql;}").one();
        // lite's own SQL for the database it ran on (DuckDB here), on every door since C14 (2026-12-03, the user: "yes
        // the sql lite ran!"); the edge's H2 dialect's text from A2 (2026-11-19) until then
        assertEquals(PRODUCT_ACTIVITY_SQL, v);
    }

    @Test
    @DisplayName("S310: on every door the activity's sql is lite's own SQL, what ran -- never engine's text")
    void theProductsActivitySqlIsLitesOwn() throws Exception {
        // S310 (RULED by the user 2026-11-14, DE2 (a)): the product's style reports the chain's own statement, the
        // product's lowering in the runtime database's (DuckDB's) product dialect; the edge's door reports the same
        // since C14 (2026-12-03, the user: "yes the sql lite ran!"; its H2 dialect's text until then, legend-engine's
        // until A2, 2026-11-19)
        String query = "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name], ['name']), e::M, e::RT.runtimeValue, []);"
                + " $result.activities->filter(a|$a->instanceOf("
                + "meta::relational::mapping::RelationalActivity))->at(0)"
                + "->cast(@meta::relational::mapping::RelationalActivity)"
                + ".sql;}";
        String product = String.valueOf(Program.last(MODEL, query, "e::RT", conn,
                ExecuteOptions.NONE.withJudgeMode(Program.laneJudge())).one());
        assertEquals(PRODUCT_ACTIVITY_SQL, product);
        assertEquals(product, run(query).one(), "the edge's door reports what ran, as the product's does");
    }

    /** lite's own DuckDB SQL for {@code Person.all()->project([p|$p.name], ['name'])} (S310). */
    private static final String PRODUCT_ACTIVITY_SQL = "SELECT t0.NAME AS name\nFROM P AS t0";

    @Test
    @DisplayName("sqlRemoveFormatting($result) through the VERBATIM helper"
            + " functions folds at the call (exact FQN, pre-inline)")
    void sqlProducerCallFolds() throws Exception {
        Object v = (run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name], ['name']), e::M, e::RT.runtimeValue, []);"
                + " meta::relational::mapping::sqlRemoveFormatting($result);}"))
                .value();
        // lite's own SQL for the database it ran on since C14 (2026-12-03), its line breaks removed by the verbatim
        // helper
        assertEquals(PRODUCT_ACTIVITY_SQL.replace("\n", ""), v);
    }

    @Test
    @DisplayName("polarity: a failing spliced assert still fails")
    void splicedAssertKeepsPolarity() {
        com.legend.error.AssertFailed e = assertThrows(
                com.legend.error.AssertFailed.class, () -> run(
                "{|let result = execute(|e::Person.all()"
                + "->filter(p|$p.age > 0), e::M, e::RT.runtimeValue, []);"
                + " assertEquals(['zz'],"
                + " $result.values.name->sort());}"));
        assertTrue(String.valueOf(e.getMessage()).contains("zz"),
                e.getMessage());
    }

    @Test
    @DisplayName("D3 order view: an UNSORTED store read compares as a multiset"
            + " (DB-incidental order); a SORTED read stays strict")
    void incidentalOrderPolicy() throws Exception {
        // golden written in the REVERSED order of arrival — engine
        // goldens encode H2's incidental order, ours is DuckDB's
        Object v = run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertEquals([40, 30], $result.values.age);}").one();
        assertEquals(Boolean.TRUE, v);
        // a SORTED chain pins the order — the reversed golden FAILS
        com.legend.error.AssertFailed e = assertThrows(
                com.legend.error.AssertFailed.class, () -> run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertEquals([40, 30], $result.values.age->sort());}"));
        assertTrue(String.valueOf(e.getMessage()).contains("40"),
                e.getMessage());
    }

    @Test
    @DisplayName("a join of an UNSORTED store read against a golden text compares its pieces as a multiset at either"
            + " door: the join read as its code wrote it, whatever function its edition writes")
    void joinOfAnUnsortedReadIsOrderFree() throws Exception {
        // legend-engine's edition writes L->makeString(sep) as makeStringWritingEmpty(L, sep, word) (L4 of the
        // one-edition program); the door's rewrite read the call's own name until 2026-12-03, so at legend-engine's
        // door the join was compared in order and a golden in another order failed (the corpus's
        // testQualifierWithForkAndOrWithInline and three more on DuckDB, PR #148's CI)
        Object v = run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertEquals('p2,p1', $result.values.name->makeString(','));}").one();
        assertEquals(Boolean.TRUE, v);
    }

    @Test
    @DisplayName("D3 grid pair: two relation-stamped sides adjudicate via the"
            + " grid owner (columns + rows), not a byte decline")
    void gridPairVerdict() throws Exception {
        Object v = runProduct(
                "{|assertEquals(#TDS\n  age\n  30\n  40\n#,"
                + " e::Person.all()->project([p|$p.age], ['age'])"
                + "->sort('age')->from(e::M, e::RT));}").one();
        assertEquals(Boolean.TRUE, v);
        com.legend.error.AssertFailed e = assertThrows(
                com.legend.error.AssertFailed.class, () -> runProduct(
                "{|assertEquals(#TDS\n  age\n  30\n  41\n#,"
                + " e::Person.all()->project([p|$p.age], ['age'])"
                + "->sort('age')->from(e::M, e::RT));}"));
        // upstream's words under either judge (2026-11-03, the core parity program)
        // lite's own sentence over two grids' rows (the user's judge model, 2026-11-17)
        assertTrue(String.valueOf(e.getMessage()).contains("expected: [[30], [41]]"),
                e.getMessage());
    }

    @Test
    @DisplayName("assertSize envelope rule: $r.values of a relation execute is ONE"
            + " carrier (upstream's count, backwards-compatibility mode; lite refuses it, S137);"
            + " a rows read counts rows; assertContains judges membership")
    void sizeEnvelopeAndContains() throws Exception {
        String envelope = "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.age], ['age']), e::M, e::RT.runtimeValue, []);"
                + " assertSize($result.values, 1);}";
        Object one = runCompat(envelope).one();
        assertEquals(Boolean.TRUE, one);
        // the product refuses the relation counted as one value (register S137, the user's ruling of 2026-11-05; the
        // edge's style counts it as upstream does, census C1, 2026-11-17)
        com.legend.error.ModelException refused = assertThrows(com.legend.error.ModelException.class,
                () -> runProduct(envelope));
        assertTrue(refused.getMessage().contains("assertSize over a relation counts the relation as ONE value"),
                refused.getMessage());
        Object rows = run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.age], ['age']), e::M, e::RT.runtimeValue, []);"
                + " assertSize($result.values.rows, 2);}").one();
        assertEquals(Boolean.TRUE, rows);
        Object member = run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertContains($result.values.age, 30);}").one();
        assertEquals(Boolean.TRUE, member);
        com.legend.error.AssertFailed miss = assertThrows(
                com.legend.error.AssertFailed.class, () -> run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertContains($result.values.age, 99);}"));
        assertTrue(String.valueOf(miss.getMessage()).contains("99"),
                miss.getMessage());
    }

    @Test
    @DisplayName("§8 leg 1 flat cells: the product refuses an unsorted read compared in order; sorted, the order is"
            + " the verdict's; the compatibility door compares upstream's as an explicit assertSameElements")
    void flatCellsRowCohesion() throws Exception {
        String unsorted = "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name, p|$p.age], ['name','age']),"
                + " e::M, e::RT.runtimeValue, []);";
        String prefix = "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name, p|$p.age], ['name','age'])->sort('name'),"
                + " e::M, e::RT.runtimeValue, []);";
        // B3 step 4 (2026-11-24): the rows' order is the database's arrival order, so the product refuses the ordered
        // compare at planning, naming the fixes (OrderedAsserts; until then the host judge compared it as a row
        // multiset)
        com.legend.error.ModelException refused = assertThrows(com.legend.error.ModelException.class,
                () -> runProduct(unsorted + " assertEquals(['p1', 30, 'p2', 40], $result.values.rows.values);}"));
        assertTrue(String.valueOf(refused.getMessage()).contains("sort it, or say assertSameElements"),
                refused.getMessage());
        Object ordered = runProduct(prefix
                + " assertEquals(['p1', 30, 'p2', 40],"
                + " $result.values.rows.values);}").one();
        assertEquals(Boolean.TRUE, ordered);
        // sorted, a whole-row swap is a different order: it FAILS
        assertThrows(com.legend.error.AssertFailed.class, () -> runProduct(prefix
                + " assertEquals(['p2', 40, 'p1', 30],"
                + " $result.values.rows.values);}"));
        // a cross-row CELL shuffle: same loose cells, broken rows -- FAILS
        com.legend.error.AssertFailed e = assertThrows(
                com.legend.error.AssertFailed.class, () -> runProduct(prefix
                + " assertEquals(['p1', 40, 'p2', 30],"
                + " $result.values.rows.values);}"));
        assertTrue(String.valueOf(e.getMessage()).contains("p1"), e.getMessage());
        // upstream's unsorted ordered compare at the compatibility door: compared as ROWS (the user, 2026-11-25: "should
        // we somehow tuple compare?" -- compat.UpstreamTestBodies.asRows: the golden cut into a table of the result's
        // columns, the two tables a multiset of rows) -- the row swap holds, a cell moved between rows fails
        assertEquals(Boolean.TRUE, run(unsorted + " assertEquals(['p2', 40, 'p1', 30],"
                + " $result.values.rows.values);}").one());
        assertThrows(com.legend.error.AssertFailed.class, () -> run(unsorted + " assertEquals(['p1', 40, 'p2', 30],"
                + " $result.values.rows.values);}"));
    }

    @Test
    @DisplayName("§8 leg 1: the golden's TDSNull sentinel, ^TDSNull(), matches a NULL"
            + " cell (expected direction, byte + host)")
    void flatCellsTdsNullSentinel() throws Exception {
        Object v = run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name, p|$p.nick], ['name','nick']),"
                + " e::M, e::RT.runtimeValue, []);"
                // the typed sentinel ^TDSNull() (C5 step C, C-2's fix, 2026-11-17: a WRITTEN 'TDSNull' is a text, as
                // upstream's String is no TDSNull instance -- in the edge corpus it equals legend-engine's printed cell)
                + " assertEquals(['p1', ^meta::pure::tds::TDSNull(), 'p2', ^meta::pure::tds::TDSNull()],"
                + " $result.values.rows.values);}").one();
        assertEquals(Boolean.TRUE, v);
    }

    @Test
    @DisplayName("§8 leg 1: assertSameElements over flat cells is the"
            + " LOOSE cell pool (cross-row shuffle holds there)")
    void flatCellsSameElementsLoosePool() throws Exception {
        Object v = run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name, p|$p.age], ['name','age']),"
                + " e::M, e::RT.runtimeValue, []);"
                + " assertSameElements(['p1', 40, 'p2', 30],"
                + " $result.values.rows.values);}").one();
        assertEquals(Boolean.TRUE, v);
        com.legend.error.AssertFailed miss = assertThrows(
                com.legend.error.AssertFailed.class, () -> run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.name, p|$p.age], ['name','age']),"
                + " e::M, e::RT.runtimeValue, []);"
                + " assertSameElements(['p1', 41, 'p2', 30],"
                + " $result.values.rows.values);}"));
        assertTrue(String.valueOf(miss.getMessage()).contains("41"),
                miss.getMessage());
    }

    @Test
    @DisplayName("§8 leg 1: emptiness of a TABULAR side's rows is its row count (the relation itself refused, S137)")
    void gridEmptiness() throws Exception {
        Object notEmpty = run(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.age], ['age']), e::M, e::RT.runtimeValue, []);"
                + " assertNotEmpty($result.values.rows);}").one();
        assertEquals(Boolean.TRUE, notEmpty);
        Object emptied = run(
                "{|let result = execute(|e::Person.all()"
                + "->filter(p|$p.age > 99)"
                + "->project([p|$p.age], ['age']), e::M, e::RT.runtimeValue, []);"
                + " assertEmpty($result.values.rows);}").one();
        assertEquals(Boolean.TRUE, emptied);
        // the relation itself: upstream counts it as one value, so the product refuses it (register S137; the edge's
        // style counts it as upstream does, census C1, 2026-11-17)
        assertThrows(com.legend.error.ModelException.class, () -> runProduct(
                "{|let result = execute(|e::Person.all()"
                + "->project([p|$p.age], ['age']), e::M, e::RT.runtimeValue, []);"
                + " assertNotEmpty($result.values);}"));
    }

    @Test
    @DisplayName("§8 leg 2: a serialize execute's Result carries the inner"
            + " query's multiplicity — .values types String[1] and the"
            + " strict JSON signature accepts it")
    void resultMultiplicityRefinesForJsonAssert() throws Exception {
        Object v = run(
                "{|let result = execute(|e::Person.all()"
                + "->graphFetch(#{e::Person{name}}#)"
                + "->serialize(#{e::Person{name}}#), e::M, e::RT.runtimeValue, []);"
                + " assertJsonStringsEqual("
                + "'[{\"name\":\"p1\"},{\"name\":\"p2\"}]',"
                + " $result.values);}").one();
        assertEquals(Boolean.TRUE, v);
        com.legend.error.AssertFailed miss = assertThrows(
                com.legend.error.AssertFailed.class, () -> run(
                "{|let result = execute(|e::Person.all()"
                + "->graphFetch(#{e::Person{name}}#)"
                + "->serialize(#{e::Person{name}}#), e::M, e::RT.runtimeValue, []);"
                + " assertJsonStringsEqual("
                + "'[{\"name\":\"zz\"},{\"name\":\"p2\"}]',"
                + " $result.values);}"));
        assertTrue(String.valueOf(miss.getMessage()).contains("zz"),
                miss.getMessage());
    }

    @Test
    @DisplayName("assert condition + assertSize over frame reads adjudicate")
    void conditionAndSizeLanesSplice() throws Exception {
        Object c = run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assert($result.values.name->size() == 2);}").one();
        assertEquals(Boolean.TRUE, c);
        Object s = run(
                "{|let result = execute(|e::Person.all(), e::M, e::RT.runtimeValue, []);"
                + " assertSize($result.values.age, 2);}").one();
        assertEquals(Boolean.TRUE, s);
    }
}
