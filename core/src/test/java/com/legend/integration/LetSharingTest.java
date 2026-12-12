// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A RELATION READ MORE THAN ONCE IS WRITTEN ONCE (2026-11-04, {@code lowering.SharedRelations}): a let's value is
 * spliced at every read of its name, so a relation bound once and read twice is one node of the statement, and it
 * lowers to one common table expression the reads name. Before, its SQL was pasted at each read, and a let read twice
 * in a function called three deep was pasted eight times.
 */
class LetSharingTest extends AbstractDatabaseTest {

    /** A let read twice: the relation joined to itself (a 1:1 join on the key, so its rows are its own). */
    private static final String FUNCTIONS = """
            ###Pure
            function test::selfJoined(t: Relation<(ID:Integer, AGE_VAL:Integer)>[1]): Relation<(ID:Integer, AGE_VAL:Integer)>[1]
            {
              let base = $t->filter(r|$r.AGE_VAL > 0);
              $base->join($base->rename(~ID, ~ID2)->rename(~AGE_VAL, ~AGE2), meta::pure::functions::relation::JoinKind.INNER,
                          {a, b|$a.ID == $b.ID2})->select(~[ID, AGE_VAL]);
            }
            """;

    /** A let of a union read twice (2026-11-06), each member a filter of the same rows. */
    private static final String UNIONED = """
            ###Pure
            function test::unionJoined(t: Relation<(ID:Integer, AGE_VAL:Integer)>[1]): Relation<(ID:Integer, AGE_VAL:Integer)>[1]
            {
              let u = $t->filter(r|$r.AGE_VAL > 29)->concatenate($t->filter(r|$r.AGE_VAL < 29));
              $u->join($u->rename(~ID, ~ID2)->rename(~AGE_VAL, ~AGE2), meta::pure::functions::relation::JoinKind.INNER,
                       {a, b|$a.ID == $b.ID2})->select(~[ID, AGE_VAL]);
            }
            """;

    /** A function GENERIC over relations (its body typed into each call, Overloads' expansion) whose let is read
     *  twice: each row joined to its table's total (2026-12-12; the shape of the timeseries library's exponential
     *  average, whose block totals join back onto the rows they total). */
    private static final String GENERIC = """
            ###Pure
            function test::withTotal<T,V,O>(t: Relation<T>[1], value: ColSpec<V⊆T>[1], out: ColSpec<O>[1]): Relation<T+O>[1]
            {
              let b = $t->extend(~[k:r|1, v:r|$r->read($value)]);
              $b->join($b->groupBy(~[k], ~tt:x|$x.v:y|$y->plus())->rename(~k, ~tk),
                       meta::pure::functions::relation::JoinKind.INNER, {a, c|$a.k == $c.tk})
                ->without(~[k, v, tk])->rename(~tt, $out);
            }
            """;

    private static final String PEOPLE =
            "#>{store::PersonDatabase.T_PERSON}#->select(~[ID, AGE_VAL])";

    /** The table itself, a read never shared (SharedRelations: no larger than a reference to it). */
    private static final String TABLE = "#>{store::PersonDatabase.T_PERSON}#";

    @BeforeEach
    void setUp() throws SQLException {
        connection = backend().open();
        setupDatabase();
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (connection != null) {
            connection.close();
        }
    }

    @Override
    protected String getCompletePureModelWithRuntime() {
        return super.getCompletePureModelWithRuntime() + "\n" + FUNCTIONS + "\n" + UNIONED + "\n" + GENERIC;
    }

    private static int count(String sql, String pattern) {
        Matcher m = Pattern.compile(pattern).matcher(sql);
        int n = 0;
        while (m.find()) {
            n++;
        }
        return n;
    }

    private static int tableReads(String sql) {
        return count(sql, "(?i)\"?T_PERSON\"?\\s");
    }

    @Test
    @DisplayName("a let read twice is one common table expression: the table read once, the rows the same")
    void aLetReadTwiceIsWrittenOnce() throws SQLException {
        String q = "test::selfJoined(" + PEOPLE + ")->sort(ascending(~ID))->from(test::TestRuntime)";
        String sql = generateSql(q);
        assertEquals(1, tableReads(sql), sql);
        assertTrue(sql.contains("__let0"), sql);
        var result = executeRelation(q);
        assertEquals(List.of(List.of(1, 30), List.of(2, 28), List.of(3, 45)),
                result.rows().stream().map(r -> List.of(((Number) r.get(0)).intValue(),
                        ((Number) r.get(1)).intValue())).toList());
    }

    @Test
    @DisplayName("a let read twice inside a function called three deep: one table read, not eight")
    void nestedCallsStayLinear() throws SQLException {
        String q = "test::selfJoined(test::selfJoined(test::selfJoined(" + PEOPLE + ")))"
                + "->sort(ascending(~ID))->from(test::TestRuntime)";
        String sql = generateSql(q);
        assertEquals(1, tableReads(sql), sql);
        assertEquals(3, count(sql, "__let\\d+\\s+AS\\s*\\("), sql);
        var result = executeRelation(q);
        assertEquals(List.of(List.of(1, 30), List.of(2, 28), List.of(3, 45)),
                result.rows().stream().map(r -> List.of(((Number) r.get(0)).intValue(),
                        ((Number) r.get(1)).intValue())).toList());
    }

    @Test
    @DisplayName("a let read twice in a function generic over relations is one common table expression: its body is"
            + " typed into the call, the let bound once")
    void aGenericFunctionsLetReadTwiceIsWrittenOnce() throws SQLException {
        // until 2026-12-12 the expansion spliced the let's source at each read, so each read was typed, inlined and
        // written apart: the table read twice, no common table expression
        String q = "test::withTotal(" + TABLE + ", ~AGE_VAL, ~TOTAL)->select(~[ID, AGE_VAL, TOTAL])"
                + "->sort(ascending(~ID))->from(test::TestRuntime)";
        String sql = generateSql(q);
        assertEquals(1, tableReads(sql), sql);
        assertEquals(1, count(sql, "__let\\d+\\s+AS\\s*\\("), sql);
        var result = executeRelation(q);
        assertEquals(List.of(List.of(1, 30, 103), List.of(2, 28, 103), List.of(3, 45, 103)),
                result.rows().stream().map(r -> List.of(((Number) r.get(0)).intValue(),
                        ((Number) r.get(1)).intValue(), ((Number) r.get(2)).intValue())).toList());
    }

    @Test
    @DisplayName("a generic function's let read twice, the function called three deep: one table read, not eight")
    void aGenericFunctionsNestedCallsStayLinear() throws SQLException {
        String q = "test::withTotal(test::withTotal(test::withTotal(" + TABLE + ", ~AGE_VAL, ~T1), ~AGE_VAL, ~T2),"
                + " ~T1, ~T3)->select(~[ID, AGE_VAL, T1, T2, T3])->sort(ascending(~ID))->from(test::TestRuntime)";
        String sql = generateSql(q);
        assertEquals(1, tableReads(sql), sql);
        assertEquals(3, count(sql, "__let\\d+\\s+AS\\s*\\("), sql);
        var result = executeRelation(q);
        assertEquals(List.of(List.of(1, 30, 103, 103, 309), List.of(2, 28, 103, 103, 309),
                        List.of(3, 45, 103, 103, 309)),
                result.rows().stream().map(r -> List.of(((Number) r.get(0)).intValue(),
                        ((Number) r.get(1)).intValue(), ((Number) r.get(2)).intValue(),
                        ((Number) r.get(3)).intValue(), ((Number) r.get(4)).intValue())).toList());
    }

    @Test
    @DisplayName("a shared relation that binds a parameter: written once, or in place where the database loses the"
            + " value inside a WITH (SharedRelationsInPlaceTest), each copy binding it")
    void aSharedRelationThatBindsAParameter() {
        String sql = com.legend.Compiler.query(com.legend.Compiler.compileModel(getCompletePureModelWithRuntime()),
                        "{min: Integer[1] | test::selfJoined(" + PEOPLE + "->filter(r|$r.AGE_VAL > $min))}")
                .executionPlan("test::TestRuntime").answerSql().statement();
        int expressions = count(sql, "__let\\d+\\s+AS\\s*\\(");
        assertTrue(expressions == 1 && tableReads(sql) == 1 || expressions == 0 && tableReads(sql) == 2, sql);
        assertEquals(tableReads(sql), count(sql, "\\?"), sql);
    }

    @Test
    @DisplayName("a union read twice is written at each read, what its members read shared: a common table expression carries"
            + " no order, and a graph envelope serializes a union's members in theirs (UnionSerialOrder)")
    void aUnionReadTwiceIsWrittenAtEachRead() throws SQLException {
        // CI on #81, 2026-11-06: a graph fetch's union written once, the envelope over its read found no union to
        // order by, and testUnionWithQualifiedProperty's employees came in another order on each runner
        String q = "test::unionJoined(" + PEOPLE + ")->sort(ascending(~ID))->from(test::TestRuntime)";
        String sql = generateSql(q);
        assertEquals(2, count(sql, "UNION ALL"), sql);
        // what the members read is still written once: the table's one expression, read by each member
        assertEquals(1, count(sql, "__let\\d+\\s+AS\\s*\\("), sql);
        assertEquals(1, tableReads(sql), sql);
        var result = executeRelation(q);
        assertEquals(List.of(List.of(1, 30), List.of(2, 28), List.of(3, 45)),
                result.rows().stream().map(r -> List.of(((Number) r.get(0)).intValue(),
                        ((Number) r.get(1)).intValue())).toList());
    }

    @Test
    @DisplayName("a relation read once is written where it stands: no common table expression")
    void aRelationReadOnceIsNotShared() {
        String sql = generateSql(PEOPLE + "->filter(r|$r.AGE_VAL > 0)->from(test::TestRuntime)");
        assertFalse(sql.contains("__let"), sql);
    }
}
