// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.sql.SqlType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies SQL rendering of {@link SqlFn#ERF} across dialects:
 * native {@code erf(...)} on Postgres 16+ and ClickHouse, one-call {@code normal_cdf} on Trino,
 * inline Sun {@code fdlibm}/Cody expansion on DuckDB for single-level expressions with scalar-subquery
 * binding on nested {@code erf}, scalar-subquery binding on SQLite and BigQuery, and simple-only
 * expansion with compound-argument refusal elsewhere.
 */
class ErfSqlTest {

    private static String renderSelect(AnsiSqlRenderer dialect, SqlExpr expr) {
        SqlSelect select = new SqlSelect(
                List.of(new SqlSelect.Projection(expr, "v", new OutputCol("v", SqlType.Scalar.DOUBLE, true))),
                false,
                new SqlSource.Dual(),
                null, List.of(), null, null, List.of(), null, null, List.of());
        return dialect.renderStatement(select).sql();
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) != -1) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private static SqlExpr qualifiedCol() {
        return SqlExpr.Column.of("t", "x", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.DERIVED);
    }

    private static SqlExpr compoundExpr() {
        return SqlExpr.Call.of(SqlFn.PLUS, qualifiedCol(), new SqlExpr.FloatLit(12.345));
    }

    @Test
    void postgresUsesNativeErfOnce() {
        String sql = renderSelect(new Postgres(), SqlExpr.Call.of(SqlFn.ERF, compoundExpr()));
        assertTrue(sql.contains("erf("), "Expected native erf() in Postgres SQL: " + sql);
        assertEquals(1, countOccurrences(sql, "12.345"), "Expected 1 argument copy in Postgres: " + sql);
        assertFalse(sql.contains("0.84375"), "Postgres should not expand Cody polynomial: " + sql);
    }

    @Test
    void clickHouseUsesNativeErfWithFloat64CoercionOnce() {
        String sql = renderSelect(new ClickHouse(), SqlExpr.Call.of(SqlFn.ERF, compoundExpr()));
        assertTrue(sql.contains("erf(toFloat64("), "Expected erf(toFloat64(...)) in ClickHouse SQL: " + sql);
        assertEquals(1, countOccurrences(sql, "12.345"), "Expected 1 argument copy in ClickHouse: " + sql);
        assertFalse(sql.contains("0.84375"), "ClickHouse should not expand Cody polynomial: " + sql);

        SqlExpr decLit = new SqlExpr.DecimalLit(new java.math.BigDecimal("0.5"));
        String decSql = renderSelect(new ClickHouse(), SqlExpr.Call.of(SqlFn.ERF, decLit));
        assertTrue(decSql.contains("erf(toFloat64("), "Decimal argument must be wrapped in toFloat64 on ClickHouse: " + decSql);
    }

    @Test
    void trinoUsesNormalCdfOnce() {
        String sql = renderSelect(new Trino(), SqlExpr.Call.of(SqlFn.ERF, compoundExpr()));
        assertTrue(sql.contains("normal_cdf(0, 0.7071067811865475,"),
                "Expected normal_cdf(0, 0.7071067811865475, ...) in Trino SQL: " + sql);
        assertEquals(1, countOccurrences(sql, "12.345"), "Expected 1 argument copy in Trino: " + sql);
        assertFalse(sql.contains("0.84375"), "Trino should not expand Cody polynomial: " + sql);
    }

    @Test
    void duckDbExpandsSingleLevelInlineWithoutListLambda() {
        String sql = renderSelect(new DuckDb(), SqlExpr.Call.of(SqlFn.ERF, compoundExpr()));
        assertFalse(sql.contains("list_transform("), "DuckDB should not use list_transform: " + sql);
        assertTrue(sql.contains("0.84375"), "Expected fdlibm/Cody expansion in DuckDB SQL: " + sql);
        assertFalse(sql.contains("pi()"), "Should use 1/sqrt(pi) constant instead of pi(): " + sql);
        assertEquals(77, countOccurrences(sql, "12.345"), "Expected exact 77 inline copies on DuckDB");
    }

    @Test
    void sqliteAndBigQueryBindCompoundArgOnceAndAllNonNativeDialectsRefuseWindowOrAggregate() {
        for (AnsiSqlRenderer dialect : List.of(new SQLite(), new BigQuery())) {
            String sql = renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, compoundExpr()));
            assertEquals(1, countOccurrences(sql, "12.345"),
                    "Compound arg should be evaluated once in scalar subquery on " + dialect.getClass().getSimpleName());
            SqlExpr unqualified = SqlExpr.Call.of(SqlFn.PLUS,
                    SqlExpr.Column.of(null, "x", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.DERIVED),
                    new SqlExpr.FloatLit(12.345));
            String uqSql = renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, unqualified));
            assertEquals(1, countOccurrences(uqSql, "12.345"),
                    "Unqualified outer column should bind once without shadowing __erf_x on " + dialect.getClass().getSimpleName());
        }

        SqlExpr winArg = new SqlExpr.WindowCall(
                new com.legend.sql.SqlAgg.RankingFn(com.legend.sql.SqlAgg.Fn.ROW_NUMBER, List.of()),
                List.of(), List.of(), null);
        SqlExpr aggArg = com.legend.sql.SqlAgg.Reducer.of(com.legend.sql.SqlAgg.Fn.SUM, qualifiedCol());
        SqlExpr randArg = new SqlExpr.Call(SqlFn.RANDOM, List.of());
        SqlExpr nestedRandArg = SqlExpr.Call.of(SqlFn.PLUS, randArg, new SqlExpr.FloatLit(0.25));
        for (AnsiSqlRenderer dialect : List.of(
                new DuckDb(), new SQLite(), new BigQuery(), new H2(), new Snowflake(), new Databricks(), new MySql(), new MariaDb())) {
            DialectCapability winEx = assertThrows(DialectCapability.class,
                    () -> renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, winArg)));
            assertTrue(winEx.getMessage().contains("window or aggregate")
                    && winEx.getMessage().contains("subquery column"), winEx.getMessage());

            DialectCapability aggEx = assertThrows(DialectCapability.class,
                    () -> renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, aggArg)));
            assertTrue(aggEx.getMessage().contains("window or aggregate")
                    && aggEx.getMessage().contains("subquery column"), aggEx.getMessage());

            DialectCapability randEx = assertThrows(DialectCapability.class,
                    () -> renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, randArg)));
            assertTrue(randEx.getMessage().contains("volatile")
                    && randEx.getMessage().contains("subquery column"), randEx.getMessage());

            DialectCapability nestedRandEx = assertThrows(DialectCapability.class,
                    () -> renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, nestedRandArg)));
            assertTrue(nestedRandEx.getMessage().contains("volatile")
                    && nestedRandEx.getMessage().contains("subquery column"), nestedRandEx.getMessage());
        }

        for (AnsiSqlRenderer nativeDialect : List.of(new Postgres(), new ClickHouse(), new Trino())) {
            String rSql = renderSelect(nativeDialect, SqlExpr.Call.of(SqlFn.ERF, randArg)).toLowerCase(java.util.Locale.ROOT);
            assertEquals(1, countOccurrences(rSql, "rand"),
                    "Native dialect must evaluate random() once inside erf(): " + rSql);
        }
    }

    @Test
    void otherDialectsExpandSimpleNegatedGroupedAndParamAndRefuseCompoundByName() {
        for (AnsiSqlRenderer dialect : List.of(
                new H2(), new MySql(), new MariaDb(), new Snowflake(), new Databricks())) {
            String simpleSql = renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, new SqlExpr.FloatLit(0.5)));
            assertTrue(simpleSql.contains("0.84375"),
                    dialect.getClass().getSimpleName() + " should expand simple literal: " + simpleSql);
            assertFalse(simpleSql.contains("erf("),
                    dialect.getClass().getSimpleName() + " should not emit unverified native erf()");
            if (dialect instanceof H2) {
                assertEveryFloatLiteralIsCastToDouble(simpleSql);
                assertEveryFloatLiteralIsCastToDouble(renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, qualifiedCol())));
            }

            for (SqlExpr simpleVariant : List.of(
                    qualifiedCol(),
                    SqlExpr.Call.of(SqlFn.NEGATE, qualifiedCol()),
                    new SqlExpr.Group(qualifiedCol()),
                    new SqlExpr.PlanParam("p0", SqlExpr.PlanParam.ValueType.FLOAT, true,
                            new com.legend.sql.TypeFact.Typed(SqlType.Scalar.DOUBLE, true), null))) {
                String vSql = renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, simpleVariant));
                assertTrue(vSql.contains("0.84375"),
                        dialect.getClass().getSimpleName() + " should expand simple variant: " + simpleVariant);
            }

            DialectCapability ex = assertThrows(DialectCapability.class,
                    () -> renderSelect(dialect, SqlExpr.Call.of(SqlFn.ERF, compoundExpr())),
                    dialect.getClass().getSimpleName() + " must refuse compound erf() argument");
            assertTrue(ex.getMessage().contains("materialized subquery column"), ex.getMessage());
        }
    }

    /**
     * H2 reads a bare literal with a decimal point as NUMERIC, and one NUMERIC operand makes the whole expression
     * NUMERIC: erf would be computed in decimal arithmetic. So EVERY float literal of the expansion is cast, the
     * polynomial's coefficients, the region bounds and the argument alike; one left bare is enough to promote.
     */
    private static void assertEveryFloatLiteralIsCastToDouble(String sql) {
        java.util.regex.Pattern cast = java.util.regex.Pattern.compile("CAST\\(-?[0-9][0-9.]*(?:E-?[0-9]+)? AS DOUBLE PRECISION\\)");
        java.util.regex.Matcher casts = cast.matcher(sql);
        int count = 0;
        while (casts.find()) {
            count++;
        }
        assertTrue(count > 60, "Expected the expansion's coefficients as DOUBLE PRECISION casts, found " + count + ": " + sql);
        String rest = cast.matcher(sql).replaceAll("#");
        java.util.regex.Matcher bare = java.util.regex.Pattern.compile("[0-9]+\\.[0-9]+(?:E-?[0-9]+)?|[0-9]+E-?[0-9]+").matcher(rest);
        assertFalse(bare.find(), () -> "H2 erf() expansion holds a float literal that is not cast to DOUBLE PRECISION: "
                + bare.group() + " in " + rest);
    }

    @Test
    void nestedDepthThreeErfGrowsLinearlyAcrossAllSupportedCompoundDialects() {
        SqlExpr depth1 = SqlExpr.Call.of(SqlFn.ERF, compoundExpr());
        SqlExpr depth2 = SqlExpr.Call.of(SqlFn.ERF,
                SqlExpr.Call.of(SqlFn.PLUS, depth1, new SqlExpr.FloatLit(0.25)));
        SqlExpr depth3 = SqlExpr.Call.of(SqlFn.ERF,
                SqlExpr.Call.of(SqlFn.PLUS, depth2, new SqlExpr.FloatLit(0.5)));

        for (AnsiSqlRenderer dialect : List.of(
                new Postgres(), new ClickHouse(), new Trino(), new DuckDb(), new SQLite(), new BigQuery())) {
            String sql1 = renderSelect(dialect, depth1);
            String sql3 = renderSelect(dialect, depth3);
            String unquoted = sql3.replace("\"", "").replace("`", "");
            int copies = countOccurrences(unquoted, "t.x");
            int expectedCopies = dialect instanceof DuckDb ? 77 : 1;
            assertEquals(expectedCopies, copies,
                    "Depth-3 nested erf should keep exact " + expectedCopies + " copies of t.x on "
                            + dialect.getClass().getSimpleName() + ", got " + copies);
            assertTrue(sql3.length() < 4 * Math.max(sql1.length(), 256),
                    "Depth-3 nested erf SQL must stay O(depth) on " + dialect.getClass().getSimpleName()
                            + " (sql1=" + sql1.length() + " B, sql3=" + sql3.length() + " B)");
        }
    }

    @Test
    void unloweredErfInDialectArmThrows() {
        assertThrows(IllegalStateException.class,
                () -> new H2().call(null, SqlExpr.Call.of(SqlFn.ERF, new SqlExpr.FloatLit(0.5)), 0));
    }
}
