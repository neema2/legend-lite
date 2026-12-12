// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.Compiler;
import com.legend.sql.NameQuoting;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlRewriter;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A STORED COLUMN READ THROUGH A NARROWED STAR (2026-12-12): a relation with a windowed {@code extend}, joined to
 * another read of its table and its columns then selected by name, lowers to a subselect {@code SELECT t0.*, <window>}
 * whose window no one reads; the lowering's pruning drops it and narrows the star to the columns read
 * (SubselectPrune), each now the subselect's own label. The reads above it were stamped from the star, a stored
 * column's spelling: where the store declared the column bare and the database folds a bare name to the other case,
 * the read was written folded and the label as declared, and the database refused the statement -- Postgres "column
 * t1.sym does not exist" (declared {@code SYM}), Snowflake "invalid identifier '"t1".SYM'" (declared {@code sym}). Each
 * read is now spelled as its label; a column declared quoted kept its case all along.
 */
class NarrowedStarReadsTest {

    private static final String POSTGRES = "type: Postgres; specification: DuckDB { }; auth: Test;";

    private static final String SNOWFLAKE = "type: Snowflake; specification: Snowflake { name: 'D'; account: 'acct';"
            + " warehouse: 'wh'; region: 'us-east-1'; }; auth: SnowflakePublic { publicUserName: 'u';"
            + " privateKeyVaultReference: 'vault/k'; passPhraseVaultReference: 'vault/pp'; };";

    /** The table {@code p} declared bare with columns {@code sym}, {@code d}, {@code x} in that case, read by a query
     *  over {@code connection}: a running count by line and date beside each row, a left join to the table's own lines
     *  and dates, the row's columns selected (the count unread). The SQL planned. */
    private static String planned(String connection, String sym, String d, String x) {
        return planned(connection, sym, d, x, "DOUBLE");
    }

    /** {@link #planned(String, String, String, String)} with {@code x} of the type {@code xType}. */
    private static String planned(String connection, String sym, String d, String x, String xType) {
        String model = "###Relational\nDatabase e::DB ( Table p ( " + sym + " VARCHAR(8), " + d + " DATE, " + x
                + " " + xType + " ) )\n###Connection\nRelationalDatabaseConnection e::Conn { store: e::DB; " + connection
                + " }\n###Runtime\nRuntime e::RT { mappings: []; connections: [ e::DB: [ c1: e::Conn ] ]; }\n";
        String query = "#>{e::DB.p}#->extend(over(~" + sym + ", [~" + d + "->ascending()], rows(unbounded(), 0)),"
                + " ~n:{p,f,r|$r." + x + "}:y|$y->count())"
                + "->join(#>{e::DB.p}#->select(~[" + sym + ", " + d + "])->rename(~" + sym + ", ~S2)->rename(~" + d
                + ", ~D2), meta::pure::functions::relation::JoinKind.LEFT,"
                + " {a,b|($a." + sym + " == $b.S2) && ($a." + d + " == $b.D2)})"
                + "->select(~[" + sym + ", " + d + ", " + x + "])";
        return Compiler.query(Compiler.compileModel(model), query).plan("e::RT").sql();
    }

    @Test
    void postgresReadsEachColumnAsItsLabel() {
        // declared upper case: the subselect labels "SYM", which a read folded to sym does not name
        assertEquals("""
                SELECT "t1"."SYM" AS "SYM", "t1"."D" AS "D", "t1"."X" AS "X"
                FROM (
                  SELECT "t0".sym AS "SYM", "t0".d AS "D", "t0".x AS "X"
                  FROM p AS "t0"
                ) AS "t1"
                LEFT OUTER JOIN (
                  SELECT "t2".sym AS "S2", "t2".d AS "D2"
                  FROM p AS "t2"
                ) AS "t4" ON ("t1"."SYM" IS NOT DISTINCT FROM "t4"."S2") AND ("t1"."D" IS NOT DISTINCT FROM "t4"."D2")\
                """, planned(POSTGRES, "SYM", "D", "X"));
        assertEquals("""
                SELECT "t1"."sym" AS "sym", "t1"."d" AS "d", "t1"."x" AS "x"
                FROM (
                  SELECT "t0".sym AS "sym", "t0".d AS "d", "t0".x AS "x"
                  FROM p AS "t0"
                ) AS "t1"
                LEFT OUTER JOIN (
                  SELECT "t2".sym AS "S2", "t2".d AS "D2"
                  FROM p AS "t2"
                ) AS "t4" ON ("t1"."sym" IS NOT DISTINCT FROM "t4"."S2") AND ("t1"."d" IS NOT DISTINCT FROM "t4"."D2")\
                """, planned(POSTGRES, "sym", "d", "x"));
    }

    @Test
    void snowflakeReadsEachColumnAsItsLabel() {
        // declared lower case: the subselect labels "sym", which a read folded to "SYM" does not name
        assertEquals("""
                SELECT "t1"."sym" AS "sym", "t1"."d" AS "d", "t1"."x" AS "x"
                FROM (
                  SELECT "t0"."SYM" AS "sym", "t0"."D" AS "d", "t0"."X" AS "x"
                  FROM "P" AS "t0"
                ) AS "t1"
                LEFT OUTER JOIN (
                  SELECT "t2"."SYM" AS "S2", "t2"."D" AS "D2"
                  FROM "P" AS "t2"
                ) AS "t4" ON ("t1"."sym" IS NOT DISTINCT FROM "t4"."S2") AND ("t1"."d" IS NOT DISTINCT FROM "t4"."D2")\
                """, planned(SNOWFLAKE, "sym", "d", "x"));
        assertEquals("""
                SELECT "t1"."SYM" AS "SYM", "t1"."D" AS "D", "t1"."X" AS "X"
                FROM (
                  SELECT "t0"."SYM" AS "SYM", "t0"."D" AS "D", "t0"."X" AS "X"
                  FROM "P" AS "t0"
                ) AS "t1"
                LEFT OUTER JOIN (
                  SELECT "t2"."SYM" AS "S2", "t2"."D" AS "D2"
                  FROM "P" AS "t2"
                ) AS "t4" ON ("t1"."SYM" IS NOT DISTINCT FROM "t4"."S2") AND ("t1"."D" IS NOT DISTINCT FROM "t4"."D2")\
                """, planned(SNOWFLAKE, "SYM", "D", "X"));
    }

    /** A stored DECIMAL read through the narrowed star at the root is held as its store declares it, as the star's
     *  read of it was: the label passes the column on unchanged, so the root states no cast of it (RootNumericTypes;
     *  Postgres keeps a stored numeric's precision through a subquery). */
    @Test
    void aStoredDecimalReadThroughTheNarrowedStarIsNotCastAtTheRoot() {
        String sql = planned(POSTGRES, "SYM", "D", "X", "DECIMAL(10, 2)");
        assertEquals(false, sql.contains("CAST("), sql);
        assertEquals(true, sql.startsWith("SELECT \"t1\".\"SYM\" AS \"SYM\", \"t1\".\"D\" AS \"D\", \"t1\".\"X\" AS \"X\""), sql);
    }

    /** The rule where it lives, on the tree: a star over a table's stored columns, narrowed by the pruning to the
     *  columns read above it, makes each the subselect's own label (DERIVED), and every read of it under the
     *  subselect's alias -- a projection's, a WHERE's -- is stamped so, a read of the label's output. */
    @Test
    void theReadsOfANarrowedStarAreStampedAsItsLabels() {
        OutputCol sym = new OutputCol("SYM", SqlType.Scalar.VARCHAR, true, OutputCol.Origin.PHYSICAL);
        OutputCol d = new OutputCol("D", SqlType.Scalar.DATE, true, OutputCol.Origin.PHYSICAL);
        OutputCol x = new OutputCol("X", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.PHYSICAL);
        SqlSource table = new SqlSource.Table("p", "t0", List.of(sym, d, x), false, Map.of(), NameQuoting.BARE);
        SqlSelect inner = SqlSelect.starOf(table).withProjections(
                List.of(new SqlSelect.Projection(new SqlExpr.Star("t0"), null, null)));
        SqlSource.Subselect sub = new SqlSource.Subselect(inner, "t1", null);
        // the reads as the lowering stamps them, from the star's outputs: PHYSICAL
        SqlSelect outer = new SqlSelect(List.of(new SqlSelect.Projection(SqlExpr.Column.of("t1", sym), "SYM", sym)),
                false, sub, SqlExpr.Call.of(com.legend.sql.SqlFn.IS_NOT_NULL, SqlExpr.Column.of("t1", d)), List.of(),
                null, null, List.of(), null, null, List.of());
        SqlQuery pruned = com.legend.lowering.SubselectPrune.prune(outer, true);

        SqlSelect narrowed = (SqlSelect) ((SqlSource.Subselect) ((SqlSelect) pruned).from()).inner();
        assertEquals(List.of("SYM", "D"), narrowed.outputs().stream().map(OutputCol::name).toList(), "X unread");
        assertEquals(List.of(OutputCol.Origin.DERIVED, OutputCol.Origin.DERIVED),
                narrowed.outputs().stream().map(OutputCol::origin).toList(), "each the subselect's own label");
        List<SqlExpr.Column> reads = new ArrayList<>();
        new SqlRewriter() {
            @Override
            protected SqlExpr expr(SqlExpr e) {
                if (e instanceof SqlExpr.Column c && "t1".equals(c.table())) {
                    reads.add(c);
                }
                return e;
            }
        }.rewrite(pruned);
        assertEquals(List.of("SYM:DERIVED:VARCHAR", "D:DERIVED:DATE"), reads.stream().map(c -> c.name() + ":"
                + c.origin() + ":" + ((com.legend.sql.TypeFact.Typed) c.type()).type()).toList());
    }
}
