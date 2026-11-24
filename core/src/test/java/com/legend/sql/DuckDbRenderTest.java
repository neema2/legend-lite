package com.legend.sql;

import com.legend.sql.dialect.DuckDb;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Golden renderer pins for the DuckDB dialect: exact SQL text (the leanness is
 * IN the goldens — clause layout, quote-only-when-needed, minimal parens) plus
 * engine-style flatness counts ({@code count(sql, "SELECT")}).
 */
class DuckDbRenderTest {

    private final DuckDb duck = new DuckDb();

    private static final SqlSource.Table T_PERSON =
            new SqlSource.Table("T_PERSON", "t0", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE);

    private static SqlExpr col(String name) {
        return new SqlExpr.Column("t0", name);
    }

    private int count(String sql, String keyword) {
        int c = 0;
        for (int i = sql.indexOf(keyword); i >= 0; i = sql.indexOf(keyword, i + keyword.length())) c++;
        return c;
    }

    @Test
    @DisplayName("minimal: SELECT * FROM table")
    void minimalStar() {
        assertEquals("""
                SELECT *
                FROM T_PERSON AS t0""",
                duck.render(SqlSelect.starOf(T_PERSON)));
    }

    @Test
    @DisplayName("every clause folds into ONE SELECT, canonical order")
    void fullSingleSelect() {
        SqlSelect s = SqlSelect.starOf(T_PERSON)
                .withProjections(List.of(
                        new SqlSelect.Projection(col("FIRM"), null, null),
                        new SqlSelect.Projection(SqlAgg.Reducer.of(SqlAgg.Fn.SUM, col("AGE")), "totalAge", null)))
                .withWhere(SqlExpr.Call.of(SqlFn.GREATER, col("AGE"), new SqlExpr.IntLit(30)))
                .withGroupBy(List.of(col("FIRM")))
                .withHaving(SqlExpr.Call.of(SqlFn.GREATER,
                        SqlAgg.Reducer.of(SqlAgg.Fn.COUNT), new SqlExpr.IntLit(2)))
                .withOrderBy(List.of(SqlSelect.SortKey.desc(col("FIRM"))))
                .withLimit(10L)
                .withOffset(5L);
        String sql = duck.render(s);
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.FIRM AS FIRM, SUM(t0.AGE) AS totalAge
                FROM T_PERSON AS t0
                WHERE t0.AGE > 30
                GROUP BY t0.FIRM
                HAVING COUNT(*) > 2
                ORDER BY t0.FIRM DESC NULLS FIRST
                LIMIT 10
                OFFSET 5""",
                sql);
        assertEquals(1, count(sql, "SELECT"), "flat: exactly 1 SELECT");
    }

    @Test
    @DisplayName("identifiers quote ONLY when necessary")
    void leanQuoting() {
        SqlSelect s = SqlSelect.starOf(new SqlSource.Table("my table", "t0", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE))
                .withProjections(List.of(
                        new SqlSelect.Projection(new SqlExpr.Column("t0", "NAME"), null, null),
                        new SqlSelect.Projection(new SqlExpr.Column("t0", "order"), null, null),
                        new SqlSelect.Projection(new SqlExpr.Column("t0", "first name"), null, null)));
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS NAME, t0."order" AS "order", t0."first name" AS "first name"
                FROM "my table" AS t0""",
                duck.render(s));
    }

    @Test
    @DisplayName("minimal parens: precedence drives grouping")
    void minimalParens() {
        // (a OR b) AND NOT c — OR needs parens under AND; comparisons never do.
        SqlExpr pred = SqlExpr.Call.of(SqlFn.AND,
                SqlExpr.Call.of(SqlFn.OR,
                        SqlExpr.Call.of(SqlFn.EQUAL, col("A"), new SqlExpr.IntLit(1)),
                        SqlExpr.Call.of(SqlFn.EQUAL, col("B"), new SqlExpr.IntLit(2))),
                SqlExpr.Call.of(SqlFn.NOT,
                        SqlExpr.Call.of(SqlFn.LESS, col("C"), new SqlExpr.IntLit(3))));
        assertEquals("(t0.A = 1 OR t0.B = 2) AND NOT t0.C < 3",
                duck.render(SqlSelect.starOf(T_PERSON).withWhere(pred)).lines()
                        .filter(l -> l.startsWith("WHERE")).findFirst().orElseThrow()
                        .substring("WHERE ".length()));
    }

    @Test
    @DisplayName("a null test is parenthesized under an operator that binds tighter, and only there")
    void nullTestParens() {
        SqlExpr isNull = SqlExpr.Call.of(SqlFn.IS_NULL, col("B"));
        SqlExpr isNotNull = SqlExpr.Call.of(SqlFn.IS_NOT_NULL, col("B"));
        // 2026-11-24: bare, t0.A = t0.B IS NULL is read (t0.A = t0.B) IS NULL, a different question that answered
        // wrong rows with no error
        assertEquals("t0.A = (t0.B IS NULL)", renderExpr(SqlExpr.Call.of(SqlFn.EQUAL, col("A"), isNull)));
        assertEquals("(t0.B IS NOT NULL) = t0.A", renderExpr(SqlExpr.Call.of(SqlFn.EQUAL, isNotNull, col("A"))));
        assertEquals("t0.A <> (t0.B IS NOT NULL)", renderExpr(SqlExpr.Call.of(SqlFn.NOT_EQUAL, col("A"), isNotNull)));
        assertEquals("(t0.A IS DISTINCT FROM (t0.B IS NULL))",
                renderExpr(SqlExpr.Call.of(SqlFn.IS_DISTINCT_FROM, col("A"), isNull)));
        assertEquals("(t0.A IS NOT DISTINCT FROM (t0.B IS NOT NULL))",
                renderExpr(SqlExpr.Call.of(SqlFn.NULL_SAFE_EQUAL, col("A"), isNotNull)));
        assertEquals("(t0.B IS NULL) IN (TRUE)",
                renderExpr(SqlExpr.Call.of(SqlFn.IN, isNull, new SqlExpr.BoolLit(true))));
        // bare where nothing binds tighter: under AND, OR and NOT, and as a whole value
        assertEquals("t0.A = 1 AND t0.B IS NULL OR NOT t0.B IS NOT NULL",
                renderExpr(SqlExpr.Call.of(SqlFn.OR,
                        SqlExpr.Call.of(SqlFn.AND,
                                SqlExpr.Call.of(SqlFn.EQUAL, col("A"), new SqlExpr.IntLit(1)), isNull),
                        SqlExpr.Call.of(SqlFn.NOT, isNotNull))));
        assertEquals("t0.B IS NOT NULL", renderExpr(isNotNull));
        // a null test of a null test stays as it was written before (DuckDB reads it the one way)
        assertEquals("t0.B IS NULL IS NOT NULL", renderExpr(SqlExpr.Call.of(SqlFn.IS_NOT_NULL, isNull)));
        // a comparison is a null test's operand as it is written: IS binds looser
        assertEquals("t0.A = 1 IS NULL",
                renderExpr(SqlExpr.Call.of(SqlFn.IS_NULL,
                        SqlExpr.Call.of(SqlFn.EQUAL, col("A"), new SqlExpr.IntLit(1)))));
    }

    @Test
    @DisplayName("literals: escaping, dates, booleans, arrays")
    void literals() {
        SqlSelect s = SqlSelect.starOf(T_PERSON).withProjections(List.of(
                new SqlSelect.Projection(new SqlExpr.StringLit("O'Brien"), "s", null),
                new SqlSelect.Projection(new SqlExpr.DateLit("2024-01-15"), "d", null),
                new SqlSelect.Projection(new SqlExpr.TimestampLit("2024-01-15 10:30:00"), "ts", null),
                new SqlSelect.Projection(new SqlExpr.BoolLit(true), "b", null),
                new SqlSelect.Projection(new SqlExpr.NullLit(), "n", null),
                new SqlSelect.Projection(new SqlExpr.ArrayLit(List.of(
                        new SqlExpr.IntLit(1), new SqlExpr.IntLit(2))), "arr", null)));
        assertEquals("SELECT 'O''Brien' AS s, DATE '2024-01-15' AS d,"
                        + " TIMESTAMP '2024-01-15 10:30:00' AS ts, TRUE AS b, NULL AS n,"
                        + " [1, 2] AS arr",
                duck.render(s).lines().findFirst().orElseThrow());
    }

    @Test
    @DisplayName("MUST-honor semantics: float division, positive mod, rem")
    void semanticContract() {
        // divide IS a DOUBLE division (Pure divide(Number, Number): Float) — both
        // operands cast BEFORE it; the `1.0 *` promotion died 2026-09-16
        assertEquals("(CAST(t0.A AS DOUBLE) / CAST(t0.B AS DOUBLE))",
                renderExpr(SqlExpr.Call.of(SqlFn.DIVIDE, col("A"), col("B"))));
        assertEquals("MOD(MOD(t0.A, t0.B) + t0.B, t0.B)",
                renderExpr(SqlExpr.Call.of(SqlFn.MOD, col("A"), col("B"))));
        assertEquals("MOD(t0.A, t0.B)",
                renderExpr(SqlExpr.Call.of(SqlFn.REM, col("A"), col("B"))));
        assertEquals("t0.A IS NULL", renderExpr(SqlExpr.Call.of(SqlFn.IS_NULL, col("A"))));
    }

    // "Unknown semantic name throws" retired with honors: SqlExpr.Call now
    // takes the sealed SqlFn vocabulary, so an unknown function is a COMPILE
    // error and the dialect's switch is javac-exhaustive — the failure mode
    // this test guarded no longer exists.

    @Test
    @DisplayName("join tree renders FLAT: one SELECT, joins inlined")
    void flatJoinTree() {
        SqlSource joined = new SqlSource.Join(
                new SqlSource.Join(T_PERSON,
                        new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                        SqlSource.Join.Kind.LEFT,
                        SqlExpr.Call.of(SqlFn.EQUAL, col("FIRM_ID"), new SqlExpr.Column("t1", "ID"))),
                new SqlSource.Table("T_CITY", "t2", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                SqlSource.Join.Kind.LEFT,
                SqlExpr.Call.of(SqlFn.EQUAL, new SqlExpr.Column("t1", "CITY_ID"),
                        new SqlExpr.Column("t2", "ID")));
        String sql = duck.render(SqlSelect.starOf(joined));
        assertEquals("""
                SELECT *
                FROM T_PERSON AS t0
                LEFT OUTER JOIN T_FIRM AS t1 ON t0.FIRM_ID = t1.ID
                LEFT OUTER JOIN T_CITY AS t2 ON t1.CITY_ID = t2.ID""",
                sql);
        assertEquals(1, count(sql, "SELECT"), "flat: exactly 1 SELECT");
        assertEquals(2, count(sql, "LEFT OUTER JOIN"));
    }

    @Test
    @DisplayName("subselect: the ONLY nesting construct, indented")
    void subselectIndents() {
        SqlSelect inner = SqlSelect.starOf(T_PERSON)
                .withWhere(SqlExpr.Call.of(SqlFn.GREATER, col("AGE"), new SqlExpr.IntLit(30)));
        SqlSelect outer = SqlSelect.starOf(new SqlSource.Subselect(inner, "t1", null))
                .withLimit(5L);
        assertEquals("""
                SELECT *
                FROM (
                  SELECT *
                  FROM T_PERSON AS t0
                  WHERE t0.AGE > 30
                ) AS t1
                LIMIT 5""",
                duck.render(outer));
    }

    @Test
    @DisplayName("EXISTS renders inline — Boolean-composable")
    void existsInline() {
        SqlExpr exists = new SqlExpr.Exists(SqlSelect.starOf(
                new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE))
                .withWhere(SqlExpr.Call.of(SqlFn.EQUAL,
                        new SqlExpr.Column("t1", "ID"), col("FIRM_ID"))));
        SqlExpr pred = SqlExpr.Call.of(SqlFn.OR, exists,
                SqlExpr.Call.of(SqlFn.IS_NULL, col("FIRM_ID")));
        String where = duck.render(SqlSelect.starOf(T_PERSON).withWhere(pred)).lines()
                .filter(l -> l.startsWith("WHERE")).findFirst().orElseThrow();
        assertEquals("WHERE EXISTS (SELECT * FROM T_FIRM AS t1 WHERE t1.ID = t0.FIRM_ID)"
                + " OR t0.FIRM_ID IS NULL", where);
    }

    @Test
    @DisplayName("window: OVER with partition/order/frame; QUALIFY clause")
    void windowAndQualify() {
        SqlExpr.WindowCall rank = new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()),
                List.of(col("FIRM")),
                List.of(new SqlSelect.SortKey(col("AGE"), false,
                        SqlSelect.SortKey.NullOrder.NULLS_FIRST, null)),
                null);
        SqlExpr.WindowCall running = new SqlExpr.WindowCall(
                SqlAgg.Reducer.of(SqlAgg.Fn.SUM, col("AGE")),
                List.of(), List.of(SqlSelect.SortKey.asc(col("AGE"))),
                new SqlExpr.WindowCall.Frame(SqlExpr.WindowCall.Frame.Kind.ROWS,
                        new SqlExpr.WindowCall.Frame.Bound.UnboundedPreceding(),
                        new SqlExpr.WindowCall.Frame.Bound.CurrentRow()));
        SqlSelect s = SqlSelect.starOf(T_PERSON)
                .withProjections(List.of(
                        new SqlSelect.Projection(rank, "rn", null),
                        new SqlSelect.Projection(running, "running", null)))
                .withQualify(SqlExpr.Call.of(SqlFn.EQUAL, new SqlExpr.Column(null, "rn"),
                        new SqlExpr.IntLit(1)));
        assertEquals("""
                SELECT ROW_NUMBER() OVER (PARTITION BY t0.FIRM ORDER BY t0.AGE DESC NULLS FIRST) AS rn,\
                 SUM(t0.AGE) OVER (ORDER BY t0.AGE NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
                FROM T_PERSON AS t0
                QUALIFY rn = 1""",
                duck.render(s));
    }

    @Test
    @DisplayName("union: bare set operation, no wrapping SELECT *")
    void bareUnion() {
        SqlUnion u = new SqlUnion(List.of(
                SqlSelect.starOf(T_PERSON),
                SqlSelect.starOf(new SqlSource.Table("T_PERSON2", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE))),
                true, List.of());
        String sql = duck.render(u);
        assertEquals("""
                SELECT *
                FROM T_PERSON AS t0
                UNION ALL
                SELECT *
                FROM T_PERSON2 AS t1""",
                sql);
        assertEquals(2, count(sql, "SELECT"), "two branches, zero wrappers");
    }

    @Test
    @DisplayName("VALUES source with named columns")
    void valuesSource() {
        SqlSource.Values v = new SqlSource.Values(List.of(
                List.of(new SqlExpr.IntLit(1), new SqlExpr.StringLit("a")),
                List.of(new SqlExpr.IntLit(2), new SqlExpr.StringLit("b"))),
                List.of("ID", "NAME"), "tds", List.of());
        assertEquals("""
                SELECT *
                FROM (VALUES (1, 'a'), (2, 'b')) AS tds(ID, NAME)""",
                duck.render(SqlSelect.starOf(v)));
    }

    @Test
    @DisplayName("CASE WHEN and DISTINCT aggregate")
    void caseAndDistinctAgg() {
        SqlExpr c = new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.GREATER, col("AGE"), new SqlExpr.IntLit(18)),
                        new SqlExpr.StringLit("adult"))),
                new SqlExpr.StringLit("minor"), SqlExpr.Reason.USER);
        assertEquals("CASE WHEN t0.AGE > 18 THEN 'adult' ELSE 'minor' END", renderExpr(c));
        assertEquals("COUNT(DISTINCT t0.FIRM)",
                renderExpr(new SqlAgg.Reducer(SqlAgg.Fn.COUNT, List.of(col("FIRM")), true, java.util.List.of())));
    }

    @Test
    @DisplayName("all join kinds render their SQL spellings")
    void allJoinKinds() {
        for (var k : SqlSource.Join.Kind.values()) {
            SqlSource j = new SqlSource.Join(T_PERSON,
                    new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE), k,
                    k == SqlSource.Join.Kind.CROSS
                            || k == SqlSource.Join.Kind.CROSS_LATERAL ? null
                            : SqlExpr.Call.of(SqlFn.GREATER_EQUAL, col("ID"),
                                    new SqlExpr.Column("t1", "ID")));
            String sql = duck.render(SqlSelect.starOf(j));
            String keyword = switch (k) {
                case INNER -> "JOIN";
                case LEFT -> "LEFT OUTER JOIN";
                case RIGHT -> "RIGHT OUTER JOIN";
                case FULL -> "FULL OUTER JOIN";
                case CROSS -> "CROSS JOIN";
                case CROSS_LATERAL -> "CROSS JOIN LATERAL";
                case ASOF_LEFT -> "ASOF LEFT JOIN";
                case LEFT_LATERAL -> "LEFT JOIN LATERAL";
            };
            org.junit.jupiter.api.Assertions.assertTrue(sql.contains(keyword),
                    () -> k + " must render as its spelling; got: " + sql);
        }
    }

    @Test
    @DisplayName("scalar subquery, lambda, qualified star, numeric literals, negate, IN")
    void remainingExprVariants() {
        assertEquals("(SELECT * FROM T_FIRM AS t1)",
                renderExpr(new SqlExpr.ScalarSubquery(SqlSelect.starOf(
                        new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE)))));
        assertEquals("list_filter(t0.XS, x -> x > 1)",
                renderExpr(new SqlExpr.Call(SqlFn.LIST_FILTER, List.of(col("XS"),
                        new SqlExpr.Lambda(List.of("x"),
                                SqlExpr.Call.of(SqlFn.GREATER,
                                        new SqlExpr.Column(null, "x"),
                                        new SqlExpr.IntLit(1)))))));
        assertEquals("t0.*", renderExpr(new SqlExpr.Star("t0")));
        assertEquals("2.5", renderExpr(new SqlExpr.FloatLit(2.5)));   // numeric charter Rule 1: bare, the engine's literal processor
        assertEquals("1.50", renderExpr(new SqlExpr.DecimalLit(new java.math.BigDecimal("1.50"))));
        assertEquals("-t0.A", renderExpr(SqlExpr.Call.of(SqlFn.NEGATE, col("A"))));
        assertEquals("t0.A IN (1, 2)", renderExpr(SqlExpr.Call.of(SqlFn.IN,
                col("A"), new SqlExpr.IntLit(1), new SqlExpr.IntLit(2))));
        assertEquals("CASE WHEN t0.A = 1 THEN 'x' END",
                renderExpr(new SqlExpr.Case(List.of(new SqlExpr.Case.When(
                        SqlExpr.Call.of(SqlFn.EQUAL, col("A"), new SqlExpr.IntLit(1)),
                        new SqlExpr.StringLit("x"))), null, SqlExpr.Reason.USER)));
    }

    @Test
    @DisplayName("depth-2 subselect indentation stays consistent")
    void depthTwoIndent() {
        SqlSelect inner = SqlSelect.starOf(T_PERSON)
                .withWhere(SqlExpr.Call.of(SqlFn.GREATER, col("AGE"), new SqlExpr.IntLit(30)));
        SqlSelect mid = SqlSelect.starOf(new SqlSource.Subselect(inner, "t1", null)).withLimit(5L);
        SqlSelect outer = SqlSelect.starOf(new SqlSource.Subselect(mid, "t2", null)).withLimit(3L);
        assertEquals("""
                SELECT *
                FROM (
                  SELECT *
                  FROM (
                    SELECT *
                    FROM T_PERSON AS t0
                    WHERE t0.AGE > 30
                  ) AS t1
                  LIMIT 5
                ) AS t2
                LIMIT 3""",
                duck.render(outer));
    }

    @Test
    @DisplayName("union of three branches; fewer than two throws")
    void unionEdges() {
        SqlUnion u3 = new SqlUnion(List.of(SqlSelect.starOf(T_PERSON),
                SqlSelect.starOf(T_PERSON), SqlSelect.starOf(T_PERSON)), false, List.of());
        assertEquals(2, count(duck.render(u3), "\nUNION\n".replace("\n", "\n")),
                "two separators for three branches");
        assertThrows(IllegalArgumentException.class,
                () -> new SqlUnion(List.of(SqlSelect.starOf(T_PERSON)), true, List.of()));
    }

    @org.junit.jupiter.api.Test
    void compositeArmsParenthesize() {
        // remediation T1.6: composite string-built emissions must not
        // misbind under an enclosing operator
        SqlExpr xor = new SqlExpr.Call(com.legend.sql.SqlFn.XOR,
                List.of(col("B1"), col("B2")));
        String andXor = renderExpr(new SqlExpr.Call(com.legend.sql.SqlFn.AND,
                List.of(col("A"), xor)));
        org.junit.jupiter.api.Assertions.assertTrue(
                andXor.contains("AND (("),
                "xor under AND must parenthesize: " + andXor);
        // under an OPERATOR the || expansion must wrap (the T1.6 misbind)…
        String ucUnderPlus = renderExpr(new SqlExpr.Call(
                com.legend.sql.SqlFn.PLUS, List.of(col("S"),
                        new SqlExpr.Call(com.legend.sql.SqlFn.UC_FIRST,
                                List.of(col("T"))))));
        org.junit.jupiter.api.Assertions.assertTrue(
                ucUnderPlus.contains("+ (upper(")
                        && ucUnderPlus.contains(", 2))"),
                "ucFirst composite must parenthesize under +: " + ucUnderPlus);
        // …and in a FUNCTION-ARGUMENT context the walk adds NO redundant
        // parens (parens are the walk's decision, not the arm's habit)
        String ucInConcat = renderExpr(new SqlExpr.Call(
                com.legend.sql.SqlFn.CONCAT, List.of(col("S"),
                        new SqlExpr.Call(com.legend.sql.SqlFn.UC_FIRST,
                                List.of(col("T"))))));
        org.junit.jupiter.api.Assertions.assertTrue(
                ucInConcat.contains(", upper(")
                        && !ucInConcat.contains("(upper("),
                "ucFirst in a function argument needs no wrap: " + ucInConcat);
        String addI = renderExpr(new SqlExpr.Call(com.legend.sql.SqlFn.LESS,
                List.of(new SqlExpr.Call(com.legend.sql.SqlFn.ADD_INTERVAL,
                        List.of(new SqlExpr.DatePartLit(com.legend.sql.DatePart.DAY),
                                new SqlExpr.IntLit(3), col("D"))),
                        col("D2"))));
        org.junit.jupiter.api.Assertions.assertTrue(
                addI.contains("(t0.D + to_days(3))"),
                "addInterval under a comparison must parenthesize: " + addI);
    }

    @Test
    @DisplayName("a Float literal cast to DOUBLE is the double itself, in exponent form: DuckDB's DECIMAL-to-DOUBLE cast is"
            + " not correctly rounded (B3 step 1b, 2026-11-24)")
    void aFloatLiteralCastToDoubleIsTheDouble() {
        // the compatibility route wrote a Float literal as legend-engine does, a decimal, until 2026-11-25 (S20), and
        // a DECIMAL-kind literal can still reach this cast; cast to DOUBLE (an assert's
        // expected Float) DuckDB 1.5.6 read CAST(0.09531017980432493 AS DOUBLE) as 0.09531017980432492, one ULP below
        // the literal's double and DuckDB's own ln(1.1); 0.09531017980432493E0 (an exponent: a DOUBLE) it reads as that double exactly
        assertEquals("0.09531017980432493E0", renderExpr(new SqlExpr.Cast(
                SqlExpr.FloatLit.of(0.09531017980432493, SqlExpr.FloatLit.Kind.DECIMAL), SqlType.Scalar.DOUBLE,
                SqlExpr.Reason.USER)));
        assertEquals("1.5E0", renderExpr(new SqlExpr.Cast(SqlExpr.FloatLit.of(1.5, SqlExpr.FloatLit.Kind.DOUBLE),
                SqlType.Scalar.DOUBLE, SqlExpr.Reason.USER)));
        // a negative one bare, as every negative literal is written; a negation before it parenthesizes it, never
        // writing --, a comment (the review of step 1b), and so for a negative literal and a negation under a negation
        SqlExpr minusTwo = new SqlExpr.Cast(SqlExpr.FloatLit.of(-2.0, SqlExpr.FloatLit.Kind.DECIMAL),
                SqlType.Scalar.DOUBLE, SqlExpr.Reason.USER);
        assertEquals("-2.0E0", renderExpr(minusTwo));
        assertEquals("-(-2.0E0)", renderExpr(SqlExpr.Call.of(SqlFn.NEGATE, minusTwo)));
        assertEquals("-(-2)", renderExpr(SqlExpr.Call.of(SqlFn.NEGATE, new SqlExpr.IntLit(-2))));
        assertEquals("-(-t0.AGE)", renderExpr(SqlExpr.Call.of(SqlFn.NEGATE, SqlExpr.Call.of(SqlFn.NEGATE, col("AGE")))));
        assertEquals("-t0.AGE", renderExpr(SqlExpr.Call.of(SqlFn.NEGATE, col("AGE"))));
    }

    private String renderExpr(SqlExpr e) {
        return duck.render(SqlSelect.starOf(T_PERSON)
                        .withProjections(List.of(new SqlSelect.Projection(e, null, null))))
                .lines().findFirst().orElseThrow().substring("SELECT ".length());
    }
}
