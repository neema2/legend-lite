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
import com.legend.sql.SqlWith;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Snowflake dialect's spellings no local database runs, pinned on the rendered text; each measured on the
 * Snowflake lane.
 */
class SnowflakeDialectTest {

    private static SqlSelect selectOne(SqlSource from) {
        return new SqlSelect(List.of(new SqlSelect.Projection(new SqlExpr.IntLit(1), "one", null)), false, from, null,
                List.of(), null, null, List.of(), null, null, List.of());
    }

    /**
     * A Float's text is its shortest digits that read back as the same double, as DuckDB's cast writes it (2026-10-21):
     * Snowflake's own cast writes ten significant digits (EXP(1) '2.718281828') and its formatter caps a double at
     * sixteen, and is not correctly rounded at seventeen, so the exact DECFLOAT's mantissa is rounded to 15, 16 and 17
     * digits, a tie to the even digit, each read back; the value is written once, carried by one-element TRANSFORMs
     * (Snowflake refuses a correlated subquery). Measured against Java's text on the lane.
     */
    /** A guarded parse's raise takes the conversion's type (round 73: a VARCHAR raise beside CAST(x AS BIGINT) unified
     *  to a scaled NUMBER, parseInteger('17') read back as 17.00000 in the database judge's statement). */
    @Test
    void aParseGuardsRaiseIsTypedAsItsConversion() {
        SqlExpr s = SqlExpr.Column.of("t", "s", SqlType.Scalar.VARCHAR, true, OutputCol.Origin.PHYSICAL);
        SqlSource t = new SqlSource.Table("t", "t", List.of(new OutputCol("s", SqlType.Scalar.VARCHAR, true)), false,
                Map.of(), com.legend.sql.NameQuoting.BARE);
        String i = rendered(t, SqlExpr.Call.of(SqlFn.PARSE_INT, s), List.of());
        assertTrue(i.contains("ELSE CAST(CHR(31) || "), i);
        assertTrue(i.contains("|| CHR(31) AS BIGINT) END"), i);
        assertFalse(i.contains("AS INTEGER) AS VARCHAR)"), i);
        String f = rendered(t, new SqlExpr.Cast(s, SqlType.Scalar.DOUBLE, SqlExpr.Reason.USER), List.of());
        assertTrue(f.contains("|| CHR(31) AS DOUBLE) END"), f);
        assertFalse(f.contains("AS INTEGER) AS VARCHAR)"), f);
    }

    @Test
    void aDateTimesTextKeepsItsNineDigits() {
        // the edition program's step 8, B3 (2026-11-28): a TIMESTAMP's text asks TO_CHAR for nine fraction digits and
        // trims the trailing zeros, where six dropped digits seven to nine; no PCT test reaches the line, so it is
        // pinned here (the top-down audit of part A, 2026-11-30, finding 5)
        SqlExpr ts = SqlExpr.Column.of("t", "ts", SqlType.Scalar.TIMESTAMP, true, OutputCol.Origin.PHYSICAL);
        String sql = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(
                new SqlExpr.Cast(ts, SqlType.Scalar.VARCHAR, SqlExpr.Reason.USER), "s", null)), false,
                new SqlSource.Table("t", "t", List.of(new OutputCol("ts", SqlType.Scalar.TIMESTAMP, true)), false,
                        Map.of(), com.legend.sql.NameQuoting.BARE),
                null, List.of(), null, null, List.of(), null, null, List.of()));
        assertTrue(sql.contains("REGEXP_REPLACE(TO_CHAR(\"t\".\"TS\", 'YYYY-MM-DD HH24:MI:SS.FF9'), '\\\\.?0+$', '')"), sql);
        assertFalse(sql.contains("FF6"), sql);
    }

    @Test
    void aFloatsTextIsItsShortestDigitsThatReadBack() {
        SqlExpr x = SqlExpr.Column.of("t", "x", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.PHYSICAL);
        String sql = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(
                new SqlExpr.Cast(x, SqlType.Scalar.VARCHAR, SqlExpr.Reason.USER), "s", null)), false, new SqlSource.Table("t", "t",
                List.of(new OutputCol("x", SqlType.Scalar.DOUBLE, true)), false, Map.of(), com.legend.sql.NameQuoting.BARE),
                null, List.of(), null, null, List.of(), null, null, List.of()));
        // the value written once; its exact decimal by a power of two's scaling and an exact NUMBER, never its own cast
        // to a DECFLOAT, which rounds to 18 digits at run time
        assertTrue(sql.contains("CAST(GET(TRANSFORM(ARRAY_CONSTRUCT(OBJECT_CONSTRUCT_KEEP_NULL('v', \"t\".\"X\")), "), sql);
        assertTrue(sql.split("\"t\"\\.\"X\"", -1).length - 1 == 1, sql);
        assertTrue(sql.contains(" AS NUMBER(38, 28)) AS DECFLOAT) * POWER(CAST(2 AS DECFLOAT), -"), sql);
        assertTrue(sql.contains("AS DECFLOAT) AS NUMBER(38, 37)))"), sql);
        for (int places = 14; places <= 16; places++) {
            assertTrue(sql.contains("AS NUMBER(38, 37)), " + places + ", 'HALF_TO_EVEN')"), sql);
        }
        assertTrue(sql.contains(" BETWEEN -4 AND 15 THEN "), sql);
        assertFalse(sql.contains("'FM"), sql);
        assertFalse(sql.contains("(SELECT"), sql);
    }

    /** A coalesce of a JSON value and a text parses the text and reads the JSON as a VARIANT (the zips). (Its Float
     *  canon half went with SqlFn.FLOAT_CANON, 2026-11-16, W10 (b).) */
    @Test
    void aCoalesceOfJsonAndTextIsOneType() {
        SqlExpr j = SqlExpr.Column.of("t", "j", SqlType.Scalar.JSON, true, OutputCol.Origin.PHYSICAL);
        String sql = new Snowflake().render(new SqlSelect(List.of(
                new SqlSelect.Projection(SqlExpr.Call.of(SqlFn.COALESCE, j, new SqlExpr.StringLit("[]")), "z", null)),
                false, new SqlSource.Table("t", "t", List.of(new OutputCol("j", SqlType.Scalar.JSON, true)), false,
                        Map.of(), com.legend.sql.NameQuoting.BARE),
                null, List.of(), null, null, List.of(), null, null, List.of()));
        assertTrue(sql.contains("coalesce(TO_VARIANT(\"t\".\"J\"), PARSE_JSON('[]'))"), sql);
    }

    /**
     * The product's text of a Float is six decimals trimmed, with no shortest-digits machinery. (Until 2026-11-26 this
     * test also held Snowflake's own spelling of FLOAT_SHORTEST_TEXT, legend-pure's print of a Float from its digits
     * read once: the node and that spelling are deleted, the edition program's step 8 -- legend-pure's print of a
     * Float is Java's at a last step, at the compatibility edge; no SQL composes it.)
     */
    @Test
    void aFloatsTextIsSixDecimalsTrimmed_noShortestDigits() {
        SqlExpr x = SqlExpr.Column.of("t", "x", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.PHYSICAL);
        // the product's text (D1.2, 2026-11-15; the user's ruling of 2026-11-10): six decimals trimmed, NaN and the
        // infinities by name, no shortest-digits machinery
        String product = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(
                SqlExpr.Call.of(SqlFn.FLOAT_TO_TEXT, x), "p", null)), false, new SqlSource.Table("t", "t",
                List.of(new OutputCol("x", SqlType.Scalar.DOUBLE, true)), false, Map.of(),
                com.legend.sql.NameQuoting.BARE), null, List.of(), null, null, List.of(), null, null, List.of()));
        // below 1e32 NUMBER(38, 6), the -0.000000 of a value rounding to zero written 0.000000; from 1e32 the leading
        // digits and zeros (round 56, 2026-11-15), then .0; below, a whole value's .000000 marked .# before the trim
        // and written 0 after (S311 amended, the user's ruling of 2026-11-23, "I think we do it as 2.0"; B2a,
        // 2026-11-24)
        assertTrue(product.contains("REPLACE(RTRIM(REPLACE(REPLACE(CAST(CAST(\"t\".\"X\" AS NUMBER(38, 6)) AS VARCHAR),"
                + " '-0.000000', '0.000000'), '.000000', '.#'), '0'), '#', '0')")
                && product.contains("WHEN ABS(\"t\".\"X\") >= 1E32 THEN")
                && product.contains("- 20) || '.0' ELSE "), product);
        assertFalse(product.contains("NUMBER(38, 28)"), product);
    }

    /**
     * A ranking window with no order is ordered by a constant (2026-10-21): Snowflake refuses ROW_NUMBER() OVER ()
     * ("requires ORDER BY in window specification"), which the judges' verdict numbers a side with -- 261 channel B
     * tests on the lane at 08ac296d. A value's type is its VARIANT's TYPEOF, a DATE's 'DATE' (SYSTEM$TYPEOF aborted
     * the judges' statement with an internal error, measured at a76cffee).
     */
    @Test
    void aRankingWindowWithNoOrderIsOrderedByAConstant_andAValuesTypeIsItsBaseName() {
        SqlExpr rn = new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.RankingFn(com.legend.sql.SqlAgg.Fn.ROW_NUMBER,
                List.of()), List.of(), List.of(), null, com.legend.sql.SqlTyping.UNKNOWN);
        SqlExpr x = SqlExpr.Column.of("t", "d", SqlType.Scalar.DATE, true, OutputCol.Origin.PHYSICAL);
        SqlExpr isDate = new SqlExpr.Call(SqlFn.EQUAL, List.of(new SqlExpr.Call(SqlFn.TYPEOF, List.of(x)),
                new SqlExpr.TypeNameLit(SqlType.Scalar.DATE)));
        String sql = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(rn, "n", null),
                new SqlSelect.Projection(isDate, "b", null)), false, new SqlSource.Table("t", "t",
                List.of(new OutputCol("d", SqlType.Scalar.DATE, true)), false, Map.of(), com.legend.sql.NameQuoting.BARE),
                null, List.of(), null, null, List.of(), null, null, List.of()));
        assertTrue(sql.contains("ROW_NUMBER() OVER (ORDER BY NULL)"), sql);
        assertTrue(sql.contains("TYPEOF(TO_VARIANT(\"t\".\"D\")) = 'DATE'"), sql);
    }

    /**
     * A projection that IS error() is raised in its column's type, as a CASE branch is (2026-10-21): a bare raise is
     * text, and the TDS text's date print of the column, TO_CHAR with a format, was refused before the statement ran
     * (testNewDateError's {@code date(2016, 13)}, on the lane at 6c8de4e).
     */
    @Test
    void aProjectedRaiseIsTypedAsItsColumn() {
        SqlExpr raise = new SqlExpr.Call(SqlFn.ERROR, List.of(new SqlExpr.StringLit("Invalid month: 13")));
        String sql = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(raise, "value",
                new OutputCol("value", SqlType.Scalar.TIMESTAMP, false))), false, new SqlSource.Dual(), null,
                List.of(), null, null, List.of(), null, null, List.of()));
        assertTrue(sql.contains("('Invalid month: 13') || CHR(31) AS TIMESTAMP_NTZ) AS \"value\""), sql);
    }

    /**
     * A CTE's name is quoted at its head as at every reference (2026-10-21): written bare it folds to upper case, and
     * the database judge's verdict reads its CTEs as tables, which Snowflake quotes -- "Object '"__se"' does not
     * exist" on every channel B test of the lane at 6c8de4e.
     */
    @Test
    void aCteIsNamedAsItIsRead() {
        List<OutputCol> outs = List.of(new OutputCol("n", SqlType.Scalar.BIGINT, false));
        SqlSource asTable = new SqlSource.Table("__se", "e", outs, false, Map.of(), com.legend.sql.NameQuoting.BARE);
        SqlSource asCte = new SqlSource.Cte("__se", "a", outs);
        String sql = new Snowflake().render(new SqlWith(List.of(new SqlWith.Cte("__se", selectOne(new SqlSource.Dual()))),
                selectOne(new SqlSource.Join(asTable, asCte, SqlSource.Join.Kind.CROSS, null))));
        // the fold (2026-12-05, D8's exact shape): a CTE's name keeps its case, and a table read that names it is read
        // as the CTE (CteReadsAsCtes), never folded as a store's name
        assertTrue(sql.startsWith("WITH \"__se\" AS ("), sql);
        assertTrue(sql.contains("\"__se\" AS \"e\""), sql);
        assertTrue(sql.contains("\"__se\" AS \"a\""), sql);
        assertFalse(sql.matches("(?s).*[^\"]__se[^\"].*") || sql.contains("__SE"), sql);
    }

    /** A CTE's own query reads only the CTEs before it as CTEs, as SQL scopes them; a recursive WITH reads all of them
     *  (the confirming audit of the setup-SQL build, 2026-12-05): a later CTE's name there is a store's table. */
    @Test
    void aCtesQueryReadsOnlyTheCtesBeforeIt_unlessTheWithIsRecursive() {
        List<OutputCol> outs = List.of(new OutputCol("n", SqlType.Scalar.BIGINT, false));
        SqlSource later = new SqlSource.Table("b", "t", outs, false, Map.of(), com.legend.sql.NameQuoting.BARE);
        List<SqlWith.Cte> ctes = List.of(new SqlWith.Cte("a", selectOne(later), false),
                new SqlWith.Cte("b", selectOne(new SqlSource.Dual()), false));
        com.legend.sql.SqlQuery body = selectOne(new SqlSource.Cte("a", "x", outs));
        String plain = new Snowflake().render(new SqlWith(ctes, body, false));
        assertTrue(plain.contains("\"B\" AS \"t\""), plain);
        String recursive = new Snowflake().render(new SqlWith(ctes, body, true));
        assertTrue(recursive.contains("\"b\" AS \"t\"") && !recursive.contains("\"B\""), recursive);
    }

    /**
     * A continuous quantile over a window is interpolated as DuckDB and the engine do, over the partition's values
     * sorted in the quantile's order (2026-10-21): Snowflake's own window PERCENTILE_CONT computes another last bit
     * (testPercentile_Relation_Window: 1.7999999999999998 for 1.8, measured on the lane).
     */
    @Test
    void aWindowsContinuousQuantileIsTheReferencesInterpolation() {
        SqlExpr v = SqlExpr.Column.of("t", "v", SqlType.Scalar.DOUBLE, true, OutputCol.Origin.PHYSICAL);
        SqlExpr k = SqlExpr.Column.of("t", "k", SqlType.Scalar.BIGINT, true, OutputCol.Origin.PHYSICAL);
        SqlExpr q = new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(com.legend.sql.SqlAgg.Fn.QUANTILE_CONT,
                List.of(v, new SqlExpr.FloatLit(0.6)), false, List.of(new SqlSelect.SortKey(v, false, null, null))),
                List.of(k), List.of(), null, com.legend.sql.SqlTyping.UNKNOWN);
        String sql = new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(q, "p", null)), false,
                new SqlSource.Table("t", "t", List.of(new OutputCol("v", SqlType.Scalar.DOUBLE, true),
                        new OutputCol("k", SqlType.Scalar.BIGINT, true)), false, Map.of(), com.legend.sql.NameQuoting.BARE),
                null, List.of(), null, null, List.of(), null, null, List.of()));
        assertTrue(sql.contains("ARRAY_SORT(ARRAY_COMPACT(ARRAY_AGG(\"t\".\"V\") OVER (PARTITION BY \"t\".\"K\")), FALSE)"),
                sql);
        assertTrue(sql.contains(" - FLOOR("), sql);
        assertFalse(sql.contains("PERCENTILE_CONT"), sql);
    }

    private static SqlSource.Table table(String name, String... doubles) {
        List<OutputCol> cols = new java.util.ArrayList<>();
        for (String c : doubles) {
            cols.add(new OutputCol(c, SqlType.Scalar.DOUBLE, true));
        }
        return new SqlSource.Table(name, name, cols, false, Map.of(), com.legend.sql.NameQuoting.BARE);
    }

    private static SqlExpr col(String table, String name) {
        return SqlExpr.Column.of(table, name, SqlType.Scalar.DOUBLE, true, OutputCol.Origin.PHYSICAL);
    }

    private static String rendered(SqlSource from, SqlExpr projection, List<SqlExpr> groupBy) {
        return new Snowflake().render(new SqlSelect(List.of(new SqlSelect.Projection(projection, "p", null)), false,
                from, null, groupBy, null, null, List.of(), null, null, List.of()));
    }

    /**
     * An as-of join's condition parenthesized, with a condition that reads its right side only (the #TS library's
     * lag, {@code u IS NOT NULL AND t >= u}, 2026-11-07, docs/TS_DECISIONS_2026_11_07.md item 10): the inequality is
     * the MATCH_CONDITION, the equality the ON, and the right side's own condition filters it before the join (the
     * ON of Snowflake's ASOF JOIN takes equalities alone).
     */
    @Test
    void anAsOfJoinsRightSidesOwnConditionFiltersIt() {
        SqlExpr match = new SqlExpr.Group(SqlExpr.Call.of(SqlFn.AND, SqlExpr.Call.of(SqlFn.IS_NOT_NULL, col("r", "u")),
                SqlExpr.Call.of(SqlFn.GREATER_EQUAL, col("l", "t"), col("r", "u"))));
        SqlExpr on = SqlExpr.Call.of(SqlFn.AND, SqlExpr.Call.of(SqlFn.EQUAL, col("l", "k"), col("r", "k")), match);
        String sql = rendered(new SqlSource.Join(table("l", "k", "t"), table("r", "k", "u"),
                SqlSource.Join.Kind.ASOF_LEFT, on), new SqlExpr.IntLit(1), List.of());
        assertTrue(sql.contains("MATCH_CONDITION (\"l\".\"T\" >= \"r\".\"U\") ON (\"l\".\"K\" = \"r\".\"K\")"), sql);
        assertTrue(sql.contains("WHERE \"r\".\"U\" IS NOT NULL"), sql);
    }

    /**
     * CORR and the covariances under an ordered window are their frame's sums (2026-11-07, item 10): Snowflake takes
     * them over a whole partition alone ("Sliding window frame unsupported for function CORR", measured); over a whole
     * partition they are its own.
     */
    @Test
    void aPairsMomentsUnderAnOrderedWindowAreTheirFramesSums() {
        SqlExpr a = col("t", "a");
        SqlExpr b = col("t", "b");
        SqlExpr k = col("t", "k");
        List<SqlSelect.SortKey> order = List.of(new SqlSelect.SortKey(col("t", "o"), true, null, null));
        SqlExpr.WindowCall.Frame three = new SqlExpr.WindowCall.Frame(SqlExpr.WindowCall.Frame.Kind.ROWS,
                SqlExpr.WindowCall.Frame.Bound.Preceding.of(2), new SqlExpr.WindowCall.Frame.Bound.CurrentRow());
        String corr = rendered(table("t", "a", "b", "k", "o"), new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.CORR, List.of(a, b), false, List.of()), List.of(k), order, three), List.of());
        assertFalse(corr.contains("CORR("), corr);
        assertTrue(corr.contains("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"), corr);
        assertTrue(corr.contains("/ NULLIF(SQRT(GREATEST("), corr);
        String covar = rendered(table("t", "a", "b", "k", "o"), new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.COVAR_SAMP, List.of(a, b), false, List.of()), List.of(k), order, null), List.of());
        assertFalse(covar.contains("COVAR_SAMP("), covar);
        assertTrue(covar.contains(" < 2 THEN NULL ELSE ("), covar);
        String whole = rendered(table("t", "a", "b", "k", "o"), new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.CORR, List.of(a, b), false, List.of()), List.of(k), List.of(), null), List.of());
        assertTrue(whole.contains("CORR(\"t\".\"A\", \"t\".\"B\") OVER (PARTITION BY \"t\".\"K\")"), whole);
    }

    /**
     * A group's continuous percentile of a level that is no literal (the #TS library's {@code n / 100}) is the
     * group's values sorted and interpolated, as a window's is: Snowflake's PERCENTILE_CONT takes a constant
     * ("argument 0 to function PERCENTILE_CONT needs to be constant", measured 2026-11-07, item 10); a literal level
     * keeps it.
     */
    @Test
    void aGroupsPercentileOfALevelThatIsNoLiteralIsInterpolated() {
        SqlExpr v = col("t", "v");
        SqlExpr level = SqlExpr.Call.of(SqlFn.DIVIDE, new SqlExpr.FloatLit(50.0), new SqlExpr.IntLit(100));
        String sql = rendered(table("t", "v", "k"), new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.QUANTILE_CONT, List.of(v, level), false, List.of()), List.of(col("t", "k")));
        assertFalse(sql.contains("PERCENTILE_CONT"), sql);
        assertTrue(sql.contains("ARRAY_SORT(ARRAY_COMPACT(ARRAY_AGG(\"t\".\"V\")), TRUE)"), sql);
        String literal = rendered(table("t", "v", "k"), new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.QUANTILE_CONT, List.of(v, new SqlExpr.FloatLit(0.5)), false, List.of()),
                List.of(col("t", "k")));
        assertTrue(literal.contains("PERCENTILE_CONT("), literal);
    }

    /**
     * A window of a ROWS frame past Snowflake's 1000 rows is a RANGE frame over its rows' numbers, numbered below the
     * select after its WHERE (2026-11-07, item 10: "window frame size of 250000 rows exceeds limit (1000 rows)"; RANGE
     * over a row number has no limit, measured); an aggregate not measured so is refused by name, and a frame within
     * the limit is written as it is.
     */
    @Test
    void aWindowOfRowsPastTheLimitIsARangeOverTheRowsNumbers() {
        SqlExpr v = col("t", "v");
        SqlExpr k = col("t", "k");
        List<SqlSelect.SortKey> order = List.of(new SqlSelect.SortKey(col("t", "o"), true, null, null));
        java.util.function.Function<Integer, SqlExpr.WindowCall.Frame> back = n -> new SqlExpr.WindowCall.Frame(
                SqlExpr.WindowCall.Frame.Kind.ROWS, SqlExpr.WindowCall.Frame.Bound.Preceding.of(n),
                new SqlExpr.WindowCall.Frame.Bound.CurrentRow());
        SqlSelect filtered = new SqlSelect(List.of(new SqlSelect.Projection(new SqlExpr.WindowCall(
                new com.legend.sql.SqlAgg.Reducer(com.legend.sql.SqlAgg.Fn.AVG, List.of(v), false, List.of()),
                List.of(k), order, back.apply(249_999)), "p", null)), false, table("t", "v", "k", "o"),
                SqlExpr.Call.of(SqlFn.IS_NOT_NULL, v), List.of(), null, null, List.of(), null, null, List.of());
        String sql = new Snowflake().render(filtered);
        assertTrue(sql.contains("ROW_NUMBER() OVER (PARTITION BY \"t\".\"K\" ORDER BY \"t\".\"O\""), sql);
        assertTrue(sql.contains("RANGE BETWEEN 249999 PRECEDING AND CURRENT ROW"), sql);
        // the fold (2026-12-05): above the rows' subselect a column is the subselect's own label (this fixture's
        // table declares no origin, so below it is the label's spelling too), never the folded store name
        assertTrue(sql.contains("\"t\".\"v\" AS \"v\"") && sql.contains("AVG(\"t\".\"v\") OVER (PARTITION BY \"t\".\"k\""),
                sql);
        assertFalse(sql.contains("ROWS BETWEEN 249999"), sql);
        // the WHERE below the numbers: a row it drops is never numbered
        assertTrue(sql.indexOf("IS NOT NULL") > sql.indexOf("ROW_NUMBER()"), sql);
        String within = rendered(table("t", "v", "k", "o"), new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.AVG, List.of(v), false, List.of()), List.of(k), order, back.apply(999)),
                List.of());
        assertTrue(within.contains("ROWS BETWEEN 999 PRECEDING AND CURRENT ROW"), within);
        assertFalse(within.contains("ROW_NUMBER()"), within);
        DialectCapability refused = org.junit.jupiter.api.Assertions.assertThrows(DialectCapability.class,
                () -> rendered(table("t", "v", "k", "o"), new SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                        com.legend.sql.SqlAgg.Fn.MEDIAN, List.of(v), false, List.of()), List.of(k), order,
                        back.apply(2000)), List.of()));
        assertTrue(refused.getMessage().contains("MEDIAN over a ROWS frame of more than 1000 rows"),
                refused.getMessage());
    }
}
