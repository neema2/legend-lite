package com.legend.sql;

import com.legend.sql.dialect.DuckDb;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every SQL shape the renderer can produce must be VALID DuckDB — executed
 * against a real in-memory instance, not believed. Where the semantics
 * contract pins a behavior (positive mod, float division), the RESULT is
 * asserted too, so the golden strings in {@link DuckDbRenderTest} and real
 * DuckDB semantics can never drift apart silently.
 */
class DuckDbValidityTest {

    private static Connection conn;
    private static final DuckDb duck = new DuckDb();

    private static final SqlSource.Table T_PERSON =
            new SqlSource.Table("T_PERSON", "t0", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE);

    private static SqlExpr col(String name) {
        return new SqlExpr.Column("t0", name);
    }

    @BeforeAll
    static void setUp() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE T_PERSON (ID INTEGER, NAME VARCHAR, AGE INTEGER,"
                    + " FIRM_ID INTEGER, TS TIMESTAMP)");
            st.execute("CREATE TABLE T_FIRM (ID INTEGER, LEGAL_NAME VARCHAR, TS TIMESTAMP)");
            st.execute("INSERT INTO T_PERSON VALUES"
                    + " (1, 'Ann', 25, 10, TIMESTAMP '2024-01-01 10:00:00'),"
                    + " (2, 'Bob', 35, 10, TIMESTAMP '2024-01-02 10:00:00'),"
                    + " (3, 'Eve', 45, NULL, TIMESTAMP '2024-01-03 10:00:00')");
            st.execute("INSERT INTO T_FIRM VALUES"
                    + " (10, 'ACME', TIMESTAMP '2024-01-01 09:00:00')");
        }
    }

    @AfterAll
    static void tearDown() throws SQLException {
        conn.close();
    }

    /** Execute rendered SQL; return first column of first row (null if no rows). */
    private Object exec(SqlQuery q) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(duck.render(q))) {
            return rs.next() ? rs.getObject(1) : null;
        }
    }

    private Object execExpr(SqlExpr e) throws SQLException {
        return exec(SqlSelect.starOf(T_PERSON)
                .withProjections(List.of(new SqlSelect.Projection(e, "v", null)))
                .withLimit(1L));
    }

    @Test
    @DisplayName("full clause set is valid DuckDB")
    void fullClauseSet() throws SQLException {
        SqlSelect s = SqlSelect.starOf(T_PERSON)
                .withProjections(List.of(
                        new SqlSelect.Projection(col("FIRM_ID"), null, null),
                        new SqlSelect.Projection(SqlAgg.Reducer.of(SqlAgg.Fn.SUM, col("AGE")), "total", null)))
                .withWhere(SqlExpr.Call.of(SqlFn.GREATER, col("AGE"), new SqlExpr.IntLit(20)))
                .withGroupBy(List.of(col("FIRM_ID")))
                .withHaving(SqlExpr.Call.of(SqlFn.GREATER_EQUAL,
                        SqlAgg.Reducer.of(SqlAgg.Fn.COUNT), new SqlExpr.IntLit(1)))
                .withOrderBy(List.of(SqlSelect.SortKey.desc(col("FIRM_ID"))))
                .withLimit(10L).withOffset(0L);
        exec(s);
    }

    @Test
    @DisplayName("semantics: positive mod, float division, banker's-independent rem")
    void pinnedSemantics() throws SQLException {
        assertEquals(2L, ((Number) execExpr(SqlExpr.Call.of(SqlFn.MOD,
                new SqlExpr.IntLit(-7), new SqlExpr.IntLit(3)))).longValue(),
                "mod(-7,3) must be POSITIVE 2 (Pure semantics)");
        assertEquals(-1L, ((Number) execExpr(SqlExpr.Call.of(SqlFn.REM,
                new SqlExpr.IntLit(-7), new SqlExpr.IntLit(3)))).longValue(),
                "rem(-7,3) keeps sign: -1");
        assertEquals(3.5, ((Number) execExpr(SqlExpr.Call.of(SqlFn.DIVIDE,
                new SqlExpr.IntLit(7), new SqlExpr.IntLit(2)))).doubleValue(),
                "integer/integer must NOT truncate");
    }

    @Test
    @DisplayName("QUALIFY on a window alias is valid; window frames execute")
    void qualifyAndFrames() throws SQLException {
        SqlExpr.WindowCall rank = new SqlExpr.WindowCall(
                new SqlAgg.RankingFn(SqlAgg.Fn.ROW_NUMBER, List.of()),
                List.of(col("FIRM_ID")),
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
                        new SqlSelect.Projection(col("NAME"), null, null),
                        new SqlSelect.Projection(rank, "rn", null),
                        new SqlSelect.Projection(running, "running", null)))
                .withQualify(SqlExpr.Call.of(SqlFn.EQUAL,
                        new SqlExpr.Column(null, "rn"), new SqlExpr.IntLit(1)));
        exec(s);
    }

    @Test
    @DisplayName("ASOF LEFT JOIN spelling is valid DuckDB")
    void asofJoin() throws SQLException {
        SqlSource j = new SqlSource.Join(T_PERSON,
                new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                SqlSource.Join.Kind.ASOF_LEFT,
                SqlExpr.Call.of(SqlFn.GREATER_EQUAL, col("TS"), new SqlExpr.Column("t1", "TS")));
        exec(SqlSelect.starOf(j));
    }

    @Test
    @DisplayName("flat multi-join, EXISTS, IN, CASE, arrays, lambdas all execute")
    void remainingShapes() throws SQLException {
        SqlSource joined = new SqlSource.Join(T_PERSON,
                new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                SqlSource.Join.Kind.LEFT,
                SqlExpr.Call.of(SqlFn.EQUAL, col("FIRM_ID"), new SqlExpr.Column("t1", "ID")));
        exec(SqlSelect.starOf(joined));

        exec(SqlSelect.starOf(T_PERSON).withWhere(new SqlExpr.Exists(
                SqlSelect.starOf(new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE))
                        .withWhere(SqlExpr.Call.of(SqlFn.EQUAL,
                                new SqlExpr.Column("t1", "ID"), col("FIRM_ID"))))));

        assertEquals(true, execExpr(SqlExpr.Call.of(SqlFn.IN,
                new SqlExpr.IntLit(1), new SqlExpr.IntLit(1), new SqlExpr.IntLit(2))));

        assertEquals("adult", execExpr(new SqlExpr.Case(List.of(
                new SqlExpr.Case.When(SqlExpr.Call.of(SqlFn.GREATER,
                        new SqlExpr.IntLit(20), new SqlExpr.IntLit(18)),
                        new SqlExpr.StringLit("adult"))),
                new SqlExpr.StringLit("minor"), SqlExpr.Reason.USER)));

        // [1,2,3] filtered to elements > 1 → list of size 2
        Object filtered = execExpr(new SqlExpr.Call(SqlFn.LIST_FILTER, List.of(
                new SqlExpr.ArrayLit(List.of(new SqlExpr.IntLit(1),
                        new SqlExpr.IntLit(2), new SqlExpr.IntLit(3))),
                new SqlExpr.Lambda(List.of("x"),
                        SqlExpr.Call.of(SqlFn.GREATER, new SqlExpr.Column(null, "x"),
                                new SqlExpr.IntLit(1))))));
        assertEquals("[2, 3]", String.valueOf(filtered));
    }

    @Test
    @DisplayName("values, union, subselect, distinct, scalar subquery execute")
    void sourcesAndSetOps() throws SQLException {
        SqlSource.Values v = new SqlSource.Values(List.of(
                List.of(new SqlExpr.IntLit(1), new SqlExpr.StringLit("a")),
                List.of(new SqlExpr.IntLit(2), new SqlExpr.StringLit("b"))),
                List.of("ID", "NAME"), "tds", List.of());
        exec(SqlSelect.starOf(v));

        assertEquals(3L, ((Number) exec(new SqlSelect(
                List.of(new SqlSelect.Projection(SqlAgg.Reducer.of(SqlAgg.Fn.COUNT), null, null)),
                false,
                new SqlSource.Subselect(new SqlUnion(List.of(
                        SqlSelect.starOf(T_PERSON), SqlSelect.starOf(T_PERSON)), false, List.of()),
                        "u", null),
                null, List.of(), null, null, List.of(), null, null, List.of()))).longValue(),
                "UNION dedups 3 rows; UNION ALL would give 6");

        exec(SqlSelect.starOf(T_PERSON).withDistinct());

        assertEquals("ACME", execExpr(new SqlExpr.ScalarSubquery(
                new SqlSelect(List.of(new SqlSelect.Projection(
                        new SqlExpr.Column("t1", "LEGAL_NAME"), null, null)), false,
                        new SqlSource.Table("T_FIRM", "t1", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE),
                        null, List.of(), null, null, List.of(), null, null, List.of()))));
    }

    @Test
    @DisplayName("quoted identifiers round-trip: reserved word + spaces")
    void quotedIdentifiers() throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE \"my table\" (\"order\" INTEGER, \"first name\" VARCHAR)");
            st.execute("INSERT INTO \"my table\" VALUES (1, 'x')");
        }
        SqlSelect s = SqlSelect.starOf(new SqlSource.Table("my table", "t0", List.of(), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE))
                .withProjections(List.of(
                        new SqlSelect.Projection(new SqlExpr.Column("t0", "order"), null, null),
                        new SqlSelect.Projection(new SqlExpr.Column("t0", "first name"), null, null)));
        assertEquals(1, ((Number) exec(s)).intValue());
    }

    @Test
    @DisplayName("date/timestamp literals compare correctly")
    void dateLiterals() throws SQLException {
        assertEquals(true, execExpr(SqlExpr.Call.of(SqlFn.LESS,
                new SqlExpr.DateLit("2024-01-01"), new SqlExpr.DateLit("2024-06-01"))));
        assertTrue((Boolean) execExpr(SqlExpr.Call.of(SqlFn.EQUAL,
                new SqlExpr.TimestampLit("2024-01-01 10:00:00"),
                new SqlExpr.TimestampLit("2024-01-01 10:00:00"))));
    }

    // ---- lean SQL on DuckDB (2026-12-05): ORDER BY a projection by its name, and the variant check ----

    /** S(a, c, Name), rows written in the statement (no table: a fixture's writes are bounded,
     *  FixtureWriteCensusTest): {@code -a} and {@code c} order the rows two different ways, and so do
     *  {@code lower(Name)} and {@code Name} (DuckDB orders text by its bytes: B, C, a). Its columns declared, so a star
     *  over it is spelled. */
    private static final SqlSource.Values S = new SqlSource.Values(List.of(
            List.of(new SqlExpr.IntLit(1), new SqlExpr.IntLit(2), new SqlExpr.StringLit("B")),
            List.of(new SqlExpr.IntLit(2), new SqlExpr.IntLit(3), new SqlExpr.StringLit("a")),
            List.of(new SqlExpr.IntLit(3), new SqlExpr.IntLit(1), new SqlExpr.StringLit("C"))),
            List.of("a", "c", "Name"), "t", List.of(
                    new OutputCol("a", SqlType.Scalar.INTEGER, false, OutputCol.Origin.DERIVED),
                    new OutputCol("c", SqlType.Scalar.INTEGER, false, OutputCol.Origin.DERIVED),
                    new OutputCol("Name", SqlType.Scalar.VARCHAR, false, OutputCol.Origin.DERIVED)));

    private static SqlExpr s(String name) {
        return new SqlExpr.Column("t", name);
    }

    private static SqlExpr minusA() {
        return SqlExpr.Call.of(SqlFn.NEGATE, s("a"));
    }

    private static SqlSelect.Projection as(SqlExpr e, String alias) {
        return new SqlSelect.Projection(e, alias, null);
    }

    private static SqlSelect overS(List<SqlSelect.Projection> ps, SqlExpr key) {
        return SqlSelect.starOf(S).withProjections(ps).withOrderBy(List.of(SqlSelect.SortKey.asc(key)));
    }

    /** Every row of {@code sql}, its cells as DuckDB's JDBC reads them as text, joined by '|'. */
    private static List<String> rows(String sql) throws SQLException {
        List<String> out = new java.util.ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder b = new StringBuilder();
                for (int i = 1; i <= n; i++) {
                    b.append(i > 1 ? "|" : "").append(rs.getString(i));
                }
                out.add(b.toString());
            }
        }
        return out;
    }

    private static String orderByLine(String sql) {
        return sql.lines().filter(l -> l.startsWith("ORDER BY ")).findFirst().orElseThrow(() -> new AssertionError(sql));
    }

    @Test
    @DisplayName("ORDER BY a key that IS a projection: written by the projection's name, the rows in its order")
    void aKeyThatIsAProjectionIsOrderedByItsName() throws SQLException {
        String sql = duck.render(overS(List.of(as(minusA(), "neg"), as(s("c"), "c")), minusA()));
        assertTrue(orderByLine(sql).startsWith("ORDER BY neg"), sql);
        assertEquals(List.of("-3|1", "-2|3", "-1|2"), rows(sql), sql);
    }

    @Test
    @DisplayName("ORDER BY: two labels alike but for case keep the key's expression (DuckDB takes the last, silently)")
    void twoLabelsAlikeButForCaseKeepTheExpression() throws SQLException {
        // the audit's pair (M2, 2026-12-05): by the name "C", DuckDB ordered by c (-3, -1, -2)
        String sql = duck.render(overS(List.of(as(minusA(), "C"), as(s("c"), "c")), minusA()));
        assertTrue(orderByLine(sql).contains("t.a"), sql);
        assertEquals(List.of("-3|1", "-2|3", "-1|2"), rows(sql), sql);
        // and DISTINCT's the same
        String distinct = duck.render(overS(List.of(as(minusA(), "C"), as(s("c"), "c")), minusA()).withDistinct());
        assertTrue(orderByLine(distinct).contains("t.a"), distinct);
        assertEquals(List.of("-3|1", "-2|3", "-1|2"), rows(distinct), distinct);
        // the shape a query writes: project(~[name: x|$x.Name->toLower(), Name: x|$x.Name])->sort(~name); by the
        // name "name", DuckDB ordered by Name (B, C, a)
        SqlExpr lower = SqlExpr.Call.of(SqlFn.LOWER, s("Name"));
        String named = duck.render(overS(List.of(as(lower, "name"), as(s("Name"), "Name")), lower));
        assertTrue(orderByLine(named).contains("lower("), named);
        assertEquals(List.of("a|a", "b|B", "c|C"), rows(named), named);
    }

    @Test
    @DisplayName("ORDER BY: a star's columns are labels too; a key no projection is, or two share, keeps its expression")
    void aKeyKeepsItsExpressionWhereItsNameIsNotOne() throws SQLException {
        // the root's star is spelled as S's columns, a among them: "A" matches two labels
        String starred = duck.render(overS(List.of(new SqlSelect.Projection(new SqlExpr.Star(null), null, null),
                as(minusA(), "A")), minusA()));
        assertTrue(orderByLine(starred).contains("t.a"), starred);
        assertEquals(List.of("3|1|C|-3", "2|3|a|-2", "1|2|B|-1"), rows(starred), starred);
        // a star beside a name no column has: by that name
        String beside = duck.render(overS(List.of(new SqlSelect.Projection(new SqlExpr.Star(null), null, null),
                as(minusA(), "neg")), minusA()));
        assertTrue(orderByLine(beside).startsWith("ORDER BY neg"), beside);
        assertEquals(List.of("3|1|C|-3", "2|3|a|-2", "1|2|B|-1"), rows(beside), beside);
        // a key that is no projection
        SqlExpr minusC = SqlExpr.Call.of(SqlFn.NEGATE, s("c"));
        String other = duck.render(overS(List.of(as(minusA(), "neg"), as(s("c"), "c")), minusC));
        assertTrue(orderByLine(other).contains("t.c"), other);
        assertEquals(List.of("-2|3", "-1|2", "-3|1"), rows(other), other);
        // a key two projections share
        String shared = duck.render(overS(List.of(as(minusA(), "x"), as(minusA(), "y")), minusA()));
        assertTrue(orderByLine(shared).contains("t.a"), shared);
        assertEquals(List.of("-3|-3", "-2|-2", "-1|-1"), rows(shared), shared);
    }

    /** {@code st} as the runner writes it for ONE key (exec's PlanRunner.expand, for a statement with one per-key
     *  region): the region's text once, its counters the key's position 0, its key cells bound to {@code key}. */
    private static List<String> rowsForOneKey(com.legend.sql.dialect.RenderedStatement st, List<Object> key)
            throws SQLException {
        assertEquals(1, st.regions().size(), st.sql());
        com.legend.sql.dialect.RenderedStatement.Region r = st.regions().get(0);
        StringBuilder body = new StringBuilder(st.sql().substring(r.start(), r.end()));
        for (int i = r.counters().size() - 1; i >= 0; i--) {
            body.insert(r.counters().get(i) - r.start(), "0");
        }
        String sql = st.sql().substring(0, r.start()) + r.lead() + body + st.sql().substring(r.end());
        List<String> out = new java.util.ArrayList<>();
        try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < st.binds().size(); i++) {
                com.legend.sql.dialect.RenderedStatement.Binding b = st.binds().get(i).binding();
                ps.setObject(i + 1, key.get(((com.legend.sql.dialect.RenderedStatement.Binding.Key) b).cell()));
            }
            try (ResultSet rs = ps.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    StringBuilder b = new StringBuilder();
                    for (int i = 1; i <= n; i++) {
                        b.append(i > 1 ? "|" : "").append(rs.getString(i));
                    }
                    out.add(b.toString());
                }
            }
        }
        return out;
    }

    @Test
    @DisplayName("ORDER BY: a name a per-key column may take keeps the key's expression (the runner names those columns)")
    void aNameAPerKeyColumnMayTakeKeepsTheExpression() throws SQLException {
        // a dynamic pivot's per-key column: "_pk<position>__u0", t.c times the key's cell, one copy per key
        SqlExpr byKey = SqlExpr.Call.of(SqlFn.TIMES, s("c"),
                new SqlExpr.KeyCell(0, new TypeFact.Typed(SqlType.Scalar.INTEGER, false)));
        SqlSelect.Projection perKey = new SqlSelect.Projection(byKey, null,
                new OutputCol("_u0", SqlType.Scalar.INTEGER, true, OutputCol.Origin.PER_KEY));
        // -a labeled as the first key's column will be: by that name, DuckDB would take the per-key column (the last)
        com.legend.sql.dialect.RenderedStatement clash = duck.renderStatement(
                overS(List.of(as(minusA(), "_pk0__u0"), as(s("c"), "c"), perKey), minusA()));
        // the key -1: the per-key column is -c, which orders the rows another way (by name: -2|3|-3, -1|2|-2, -3|1|-1)
        assertEquals(List.of("-3|1|-1", "-2|3|-3", "-1|2|-2"), rowsForOneKey(clash, List.of(-1)), clash.sql());
        assertTrue(orderByLine(clash.sql()).contains("t.a"), clash.sql());
        assertTrue(clash.sql().contains("\"_pk"), clash.sql());
        // a name with no per-key prefix beside the same column: by that name
        com.legend.sql.dialect.RenderedStatement beside = duck.renderStatement(
                overS(List.of(as(minusA(), "neg"), as(s("c"), "c"), perKey), minusA()));
        assertTrue(orderByLine(beside.sql()).startsWith("ORDER BY neg"), beside.sql());
        assertEquals(List.of("-3|1|-1", "-2|3|-3", "-1|2|-2"), rowsForOneKey(beside, List.of(-1)), beside.sql());
    }

    @Test
    @DisplayName("ORDER BY: where a label is not known here, every key keeps its expression")
    void whereALabelIsNotKnownEveryKeyKeepsItsExpression() throws SQLException {
        // a star over a source that declares no columns: its names only the database knows
        SqlSource.Values undeclared = new SqlSource.Values(S.rows(), S.columns(), "t", List.of());
        String star = duck.render(SqlSelect.starOf(undeclared).withProjections(List.of(
                        new SqlSelect.Projection(new SqlExpr.Star(null), null, null), as(minusA(), "neg")))
                .withOrderBy(List.of(SqlSelect.SortKey.asc(minusA()))));
        assertTrue(orderByLine(star).contains("t.a"), star);
        assertEquals(List.of("3|1|C|-3", "2|3|a|-2", "1|2|B|-1"), rows(star), star);
        // a value with no label of lite's: the database labels it by its text
        String unlabeled = duck.render(overS(List.of(
                new SqlSelect.Projection(SqlExpr.Call.of(SqlFn.NEGATE, s("c")), null, null), as(minusA(), "neg")),
                minusA()));
        assertTrue(orderByLine(unlabeled).contains("t.a"), unlabeled);
        assertEquals(List.of("-1|-3", "-3|-2", "-2|-1"), rows(unlabeled), unlabeled);
    }

    /** JSON text cast to JSON, a cell of a JSON column; null for SQL's NULL. */
    private static SqlExpr json(@com.legend.base.Nullable String text) {
        return new SqlExpr.Cast(text == null ? new SqlExpr.NullLit() : new SqlExpr.StringLit(text), SqlType.Scalar.JSON,
                SqlExpr.Reason.DECLARED);
    }

    private static SqlExpr text(@com.legend.base.Nullable String text) {
        return text == null ? new SqlExpr.NullLit() : new SqlExpr.StringLit(text);
    }

    /** The JSON V's rows hold: arrays, an empty one, JSON's null, SQL's NULL, JSON's null as an element, nested. */
    private static final List<String> V_JSON = java.util.Arrays.asList("[1, 2]", "[]", "null", null, "[null, \"x\"]",
            "[[3], {\"k\":4}]");

    /** V(id, j JSON, s VARCHAR): j a JSON column, s the same JSON as text; K(id, j JSON): each V's j under k. Rows
     *  written in the statement, as S's. */
    private static final SqlSource.Values V = new SqlSource.Values(java.util.stream.IntStream.range(0, V_JSON.size())
            .mapToObj(i -> List.<SqlExpr>of(new SqlExpr.IntLit(i + 1), json(V_JSON.get(i)), text(V_JSON.get(i))))
            .toList(), List.of("id", "j", "s"), "t", List.of());
    private static final SqlSource.Values K = new SqlSource.Values(java.util.stream.IntStream.range(0, V_JSON.size())
            .mapToObj(i -> List.<SqlExpr>of(new SqlExpr.IntLit(i + 1),
                    json(V_JSON.get(i) == null ? "{}" : "{\"k\":" + V_JSON.get(i) + "}")))
            .toList(), List.of("id", "j"), "t", List.of());
    /** BAD(j JSON): one value that is no array, an object whose k is a number. */
    private static final SqlSource.Values BAD = new SqlSource.Values(List.of(List.of(json("{\"k\":1}"))),
            List.of("j"), "t", List.of());

    /** V's j as a stored Variant column is read (DuckDb.storedVariant: its own read, the cast to JSON the check's). */
    private static SqlExpr storedJ() {
        return new SqlExpr.Column("t", "j", new TypeFact.Typed(SqlType.Scalar.JSON, true), OutputCol.Origin.PHYSICAL);
    }

    private static SqlExpr elements(SqlExpr v) {
        return SqlExpr.Call.of(SqlFn.VARIANT_ELEMENTS, v);
    }

    private static SqlExpr inK() {
        return SqlExpr.Call.of(SqlFn.VARIANT_GET, storedJ(), new SqlExpr.StringLit("k"));
    }

    private static String over(SqlSource src, SqlExpr e) {
        return duck.render(SqlSelect.starOf(src).withProjections(List.of(as(e, "e")))
                .withOrderBy(List.of(SqlSelect.SortKey.asc(s("id")))));
    }

    private static int occurrences(String sql, String part) {
        int n = 0;
        for (int i = sql.indexOf(part); i >= 0; i = sql.indexOf(part, i + part.length())) {
            n++;
        }
        return n;
    }

    /** V's rows' elements, as each row's check answers them (JSON's null kept, SQL's NULL for null and none). */
    private static final List<String> V_ELEMENTS = List.of("[1, 2]", "[]", "null", "null", "[null, \"x\"]",
            "[[3], {\"k\":4}]");

    /** Main's check of a navigation, character for character (origin/main's DuckDb.variantElements; the re-audit of
     *  lean SQL on DuckDB, 2026-12-05, rendered it): the value in each of its five places. */
    private static final String MAIN_NAVIGATION = "(CASE WHEN json_type(CAST((t.j -> 'k') AS JSON)) = 'ARRAY' THEN"
            + " CAST(json_extract(CAST((t.j -> 'k') AS JSON), '$[*]') AS JSON[]) WHEN CAST((t.j -> 'k') AS JSON) IS NULL"
            + " OR json_type(CAST((t.j -> 'k') AS JSON)) = 'NULL' THEN NULL ELSE error('Expect variant that contains an"
            + " ''ARRAY'', but got ''' || json_type(CAST((t.j -> 'k') AS JSON)) || '''') END)";

    @Test
    @DisplayName("toMany(@Variant) writes its value in each place, as main does; a value holding a check of its own, once")
    void theVariantCheckWritesItsValueInEachPlaceAndANestedCheckOnce() throws SQLException {
        String column = over(V, elements(storedJ()));
        assertTrue(column.contains("(CASE WHEN json_type(CAST(t.j AS JSON)) = 'ARRAY'"), column);
        assertEquals(5, occurrences(column, "CAST(t.j AS JSON)"), column);
        assertFalse(column.contains("list_transform"), column);
        assertEquals(V_ELEMENTS, rows(column), column);

        // a navigation: main's text (DuckDB evaluates the repeated value once; the lambda cost each row about a third)
        String navigation = over(K, elements(inK()));
        assertTrue(navigation.contains("SELECT " + MAIN_NAVIGATION + " AS e"), navigation);
        assertFalse(navigation.contains("list_transform"), navigation);
        assertEquals(V_ELEMENTS, rows(navigation), navigation);

        // a value that holds a check: written once, by a lambda's name (in each place its text grew five-fold a level)
        String nested = over(V, elements(new SqlExpr.Cast(elements(storedJ()), SqlType.Scalar.JSON,
                SqlExpr.Reason.USER)));
        assertEquals(1, occurrences(nested, "list_extract(list_transform([CAST((CASE WHEN json_type("), nested);
        assertEquals(5, occurrences(nested, "CAST(t.j AS JSON)"), nested);
        assertEquals(V_ELEMENTS, rows(nested), nested);
        String nestedInK = over(K, elements(new SqlExpr.Cast(elements(inK()), SqlType.Scalar.JSON,
                SqlExpr.Reason.USER)));
        assertEquals(1, occurrences(nestedInK, MAIN_NAVIGATION), nestedInK);
        assertEquals(5, occurrences(nestedInK, "'k'"), nestedInK);
        assertEquals(V_ELEMENTS, rows(nestedInK), nestedInK);

        // the raised text is the same either way: Pure's toMany of a value that is no array
        SQLException byColumn = org.junit.jupiter.api.Assertions.assertThrows(SQLException.class,
                () -> rows(duck.render(SqlSelect.starOf(BAD).withProjections(List.of(as(elements(storedJ()), "e"))))));
        assertTrue(byColumn.getMessage().contains("Expect variant that contains an 'ARRAY', but got 'OBJECT'"),
                byColumn.getMessage());
        SQLException byNavigation = org.junit.jupiter.api.Assertions.assertThrows(SQLException.class,
                () -> rows(duck.render(SqlSelect.starOf(BAD).withProjections(List.of(as(elements(inK()), "e"))))));
        assertTrue(byNavigation.getMessage().contains("Expect variant that contains an 'ARRAY', but got 'UBIGINT'"),
                byNavigation.getMessage());
        SQLException byNested = org.junit.jupiter.api.Assertions.assertThrows(SQLException.class,
                () -> rows(duck.render(SqlSelect.starOf(BAD).withProjections(List.of(as(elements(new SqlExpr.Cast(
                        elements(storedJ()), SqlType.Scalar.JSON, SqlExpr.Reason.USER)), "e"))))));
        assertTrue(byNested.getMessage().contains("Expect variant that contains an 'ARRAY', but got 'OBJECT'"),
                byNested.getMessage());
    }

    @Test
    @DisplayName("the elements of a Variant's elements are its elements: the check written once, the same rows")
    void theElementsOfElementsAreTheElements() throws SQLException {
        String folded = over(V, elements(elements(storedJ())));
        assertEquals(over(V, elements(storedJ())), folded);
        // the database's own answer, the check run twice (the inner cast to JSON keeps the fold out of it)
        String twice = over(V, elements(new SqlExpr.Cast(elements(storedJ()), SqlType.Scalar.JSON, SqlExpr.Reason.USER)));
        assertTrue(twice.contains("list_extract(list_transform([CAST((CASE WHEN json_type("), twice);
        assertEquals(rows(twice), rows(folded), twice);
        assertEquals(V_ELEMENTS, rows(folded), folded);
        // over a computed value too
        String computed = over(K, elements(elements(inK())));
        assertEquals(over(K, elements(inK())), computed);
        assertEquals(V_ELEMENTS, rows(computed), computed);
    }

    @Test
    @DisplayName("a value cast to JSON already is not cast again")
    void aValueCastToJsonIsNotCastAgain() throws SQLException {
        String sql = over(V, elements(new SqlExpr.Cast(s("s"), SqlType.Scalar.JSON, SqlExpr.Reason.USER)));
        assertTrue(sql.contains("(CASE WHEN json_type(CAST(t.s AS JSON)) = 'ARRAY'"), sql);
        assertEquals(5, occurrences(sql, "CAST(t.s AS JSON)"), sql);
        assertFalse(sql.contains("CAST(CAST("), sql);
        assertFalse(sql.contains("list_transform"), sql);
        assertEquals(V_ELEMENTS, rows(sql), sql);
    }
}
