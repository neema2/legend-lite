package com.legend.warehouse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.warehouse.server.Statements;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Struct;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * THE DIFFERENTIAL: the same SQL through the warehouse's JDBC driver (over
 * HTTP, through the warehouse) and through DuckDB's own driver in-process,
 * compared value by value -- class, printed form, type name, JDBC type
 * code, nested elements. legend-lite's executor is written against DuckDB's
 * driver's objects, so this is what lets it run on the warehouse unchanged.
 *
 * <p>Two NAMED differences, where the class is DuckDB's own internals: a
 * BLOB is compared by its bytes, and a JSON value by its text (DuckDB hands
 * back its own {@code org.duckdb.JsonNode}; this driver, the text itself).
 */
class WarehouseJdbcTest {

    static TestServer server;
    static Connection remote;
    static Connection local;

    /** How this run's results travel: the driver's default (Arrow), or JSON in {@link WarehouseJdbcJsonTest}. */
    static String format = "arrow";

    @BeforeAll
    static void start(org.junit.jupiter.api.TestInfo info) throws Exception {
        format = info.getTestClass().orElseThrow() == WarehouseJdbcJsonTest.class ? "json" : "arrow";
        Path data = Files.createTempDirectory("warehouse-jdbc");
        server = TestServer.start(data, List.<String[]>of(new String[] {"alice", "alice-pw"}), new Statements.Limits(2, 50, 1_000_000, Duration.ofMinutes(5)));
        remote = connect();
        local = DriverManager.getConnection("jdbc:duckdb:");
        // DuckDB's own driver in the session every warehouse connection starts in (Database.SESSION_SETUP):
        // unset, it takes the machine's zone -- GMT on Linux and macOS, where the tests' TZ=GMT reaches
        // DuckDB, but on Windows, where DuckDB reads the system zone and not TZ, the desk's own (a nested
        // TIMESTAMPTZ printed at -05 against the warehouse's +00 on an Eastern-time machine, 2026-10-02)
        try (Statement s = local.createStatement()) {
            s.execute("SET SESSION TimeZone = 'UTC'");
        }
        for (Connection c : List.of(remote, local)) {
            try (Statement s = c.createStatement()) {
                s.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')");
            }
        }
    }

    @AfterAll
    static void stop() throws Exception {
        remote.close();
        local.close();
        server.close();
    }

    /** A value's comparable form: its class kind and printed form, all the way down. */
    static String shape(Object v, String typeName) throws SQLException {
        if (v == null) return "null";
        if (typeName.equals("JSON")) return "JSON:" + v;                          // named difference
        if (v instanceof Blob b) return "BLOB:" + HexFormat.of().formatHex(b.getBytes(1, (int) b.length()));
        if (v instanceof Array a) {
            List<String> items = new ArrayList<>();
            for (Object o : (Object[]) a.getArray()) items.add(shape(o, a.getBaseTypeName()));
            // a BLOB element's own toString is its driver's internals (DuckDB's prints its buffer's
            // position): blobs compare by their bytes, above, nested as at the top
            String printed = a.getBaseTypeName().contains("BLOB") ? "(by bytes)" : a.toString();
            return "Array<" + a.getBaseTypeName() + "," + a.getBaseType() + ">" + items + " printed " + printed;
        }
        if (v instanceof Struct s) {
            List<String> attrs = new ArrayList<>();
            for (Object o : s.getAttributes()) attrs.add(shape(o, ""));
            return "Struct<" + s.getSQLTypeName() + ">" + attrs + " printed " + s;
        }
        if (v instanceof Map<?, ?> m) {
            List<String> es = new ArrayList<>();
            for (Map.Entry<?, ?> e : m.entrySet()) es.add(shape(e.getKey(), "") + "=" + shape(e.getValue(), ""));
            return v.getClass().getName() + es;
        }
        return v.getClass().getName() + ":" + v;
    }

    static List<String> describe(Connection c, String sql) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    String type = md.getColumnTypeName(i);
                    String cell = md.getColumnLabel(i) + " " + type + " jdbc=" + md.getColumnType(i)
                            + " -> " + shape(rs.getObject(i), type);
                    if (type.startsWith("TIMESTAMP") && !type.contains("ZONE") && !type.endsWith("]")) {
                        cell += " asLocal=" + rs.getObject(i, LocalDateTime.class);
                    }
                    if (!type.equals("BLOB") && !type.equals("JSON")) {
                        cell += " string=" + rs.getString(i) + " null=" + rs.wasNull();
                    }
                    out.add(cell);
                }
            }
        }
        return out;
    }

    static void same(String sql) throws SQLException {
        List<String> want = describe(local, sql);
        List<String> got = describe(remote, sql);
        assertEquals(want.size(), got.size(), "row/column count differs for: " + sql);
        for (int i = 0; i < want.size(); i++) assertEquals(want.get(i), got.get(i), "cell " + i + " of: " + sql);
    }

    @Test
    void everyScalarTypeComesBackAsDuckDBsOwnDriverGivesIt() throws SQLException {
        same("""
                SELECT 1::TINYINT a, 2::SMALLINT b, 3::INTEGER c, 4::BIGINT d, 5::HUGEINT e, 6::UBIGINT f,
                       7::UTINYINT g, 8::USMALLINT h, 9::UINTEGER i, 10::UHUGEINT j,
                       1.5::FLOAT k, 2.5::DOUBLE l, 3.25::DECIMAL(10,2) m, 1.5::DECIMAL(38,10) n,
                       'x' o, DATE '2024-01-02' p, TIME '01:02:03' q, TIMESTAMP '2024-01-02 03:04:05' r,
                       TIMESTAMP_S '2024-01-02 03:04:05' s, TIMESTAMP_MS '2024-01-02 03:04:05.123' t,
                       TIMESTAMP_NS '2024-01-02 03:04:05.123456789' u, TIMESTAMPTZ '2024-01-02 03:04:05+00' v,
                       true w, '\\x41\\x00B'::BLOB x, '00000000-0000-0000-0000-000000000042'::UUID y,
                       INTERVAL 3 DAY z, 'ok'::mood aa, '{"a":[1,2]}'::JSON ab""");
    }

    @Test
    void edgeValuesSurviveTheTrip() throws SQLException {
        same("""
                SELECT -0.0::DOUBLE a, 'nan'::DOUBLE b, 'inf'::FLOAT c, '-inf'::DOUBLE d,
                       9223372036854775807::BIGINT e, -170141183460469231731687303715884105727::HUGEINT f,
                       123456789012345678901234567890.12345678::DECIMAL(38,8) g, '' h, 'quote " and \\ back' i,
                       DATE '1970-01-01' j, TIMESTAMP '2024-02-29 00:00:00' k, TIME '00:00:00' l,
                       0.1::FLOAT m""");
    }

    @Test
    void nullsOfEveryKind() throws SQLException {
        same("""
                SELECT NULL::INTEGER a, NULL::BIGINT b, NULL::VARCHAR c, NULL::DATE d, NULL::TIMESTAMP e,
                       NULL::DECIMAL(10,2) f, NULL::BLOB g, NULL::INTEGER[] h, NULL::STRUCT(x INTEGER) i,
                       NULL::BOOLEAN j, NULL::DOUBLE k""");
    }

    @Test
    void nestedTypesComeBackAsArraysStructsAndMaps() throws SQLException {
        same("""
                SELECT [1,2,3]::INTEGER[3] a, [{'x': 1, 'y': [1.5, NULL]}] b, {'a': [1,2], 'b': {'c': 'd'}} c,
                       MAP {1: [1,2]} d, [DATE '2024-01-01'] e, [TIMESTAMP '2024-01-01 00:00:00'] f,
                       ['a', NULL] g, [[1],[2,3]] h, []::INTEGER[] i, {'k': NULL}::STRUCT(k INTEGER) j""");
    }

    @Test
    void nestedValuesOfEveryKindAndTheirNames() throws SQLException {
        // the type names and the nested text are spelled by the server from DuckDB's C API: each
        // against DuckDB's own driver, including field names that need quotes
        same("""
                SELECT ['ok'::mood, NULL] a, ['00000000-0000-0000-0000-000000000042'::UUID] b, [1] c,
                       [2] d, [170141183460469231731687303715884105727::HUGEINT] e, ['\\x41\\x00'::BLOB] f,
                       [TIMESTAMPTZ '2024-01-02 03:04:05+00'] g, [-0.0::DOUBLE, 'nan'::DOUBLE] h,
                       {'firstName': 1, 'a b': 'x', 'select': [1.25::DECIMAL(5,2)]} i, MAP {'k': {'x': NULL}} j,
                       [[TIME '01:02:03', NULL]] k, {'e': 'ok'::mood, 'u': 18446744073709551615::UBIGINT} l,
                       [TIMESTAMP_NS '2024-01-02 03:04:05.123456789', NULL] m, [DATE '0044-03-15 (BC)'] n""");
    }

    @Test
    void aNestedIntervalReadsAsDuckDBCastsIt() throws SQLException {
        // DuckDB's own JDBC driver cannot render an INTERVAL[] as text (an INTERNAL error in its cast
        // path), so the reference is DuckDB's cast, asked for in SQL
        String value = "[INTERVAL 3 DAY, INTERVAL 1 MONTH, NULL, INTERVAL '1 year 2 hours 3.5 seconds']";
        String want;
        try (Statement s = local.createStatement(); ResultSet rs = s.executeQuery("SELECT CAST(" + value + " AS VARCHAR)")) {
            rs.next();
            want = rs.getString(1);
        }
        try (Statement s = remote.createStatement(); ResultSet rs = s.executeQuery("SELECT " + value)) {
            rs.next();
            assertEquals(want, rs.getString(1));
        }
    }

    @Test
    void jsonInsideANestedValueIsTheOneNamedTextDifference() throws SQLException {
        // OWED (docs/WAREHOUSE_W1_DESIGN_2026_09_26.md, W1d): the C API cannot build a JSON-typed value,
        // so DuckDB renders a JSON element of a list as quoted text; its own driver prints it raw. The
        // VALUE is identical; only getString of the enclosing nested cell differs.
        String sql = "SELECT ['{\"k\":[1]}'::JSON] v";
        try (Statement r = remote.createStatement(); ResultSet rr = r.executeQuery(sql);
             Statement l = local.createStatement(); ResultSet lr = l.executeQuery(sql)) {
            rr.next();
            lr.next();
            assertEquals(java.util.Arrays.toString((Object[]) lr.getArray(1).getArray()),
                    java.util.Arrays.toString((Object[]) rr.getArray(1).getArray()).replace("JSON:", ""));
            assertEquals("[{\"k\":[1]}]", lr.getString(1));
            assertEquals("['{\"k\":[1]}']", rr.getString(1));
        }
    }

    @Test
    void theDriverSaysHowItsResultsTravel() throws SQLException {
        assertEquals(format, remote.getClientInfo("resultFormat"), "Arrow by default; JSON when the URL asks");
    }

    @Test
    void intervalsSpellAsDuckDBCastsThem() throws SQLException {
        // the API's (and the driver's) interval text is Intervals.text: every combination here against
        // DuckDB's own cast to VARCHAR
        StringBuilder sql = new StringBuilder("SELECT v, CAST(v AS VARCHAR) FROM (VALUES ");
        int[] months = {0, 1, -1, 11, 12, 13, -13, 25, 1200};
        int[] days = {0, 1, -1, 2, 45, -300};
        long[] micros = {0, 1, -1, 500_000, 3_600_000_000L, -3_600_000_001L, 86_399_999_999L, 360_000_000_000_000L, 1_000_000};
        boolean first = true;
        for (int m : months) for (int d : days) for (long u : micros) {
            sql.append(first ? "" : ", ").append("(to_months(").append(m).append(") + to_days(").append(d)
                    .append(") + to_microseconds(").append(u).append("))");
            first = false;
        }
        sql.append(") t(v)");
        int checked = 0;
        try (Statement r = remote.createStatement(); ResultSet rr = r.executeQuery(sql.toString());
             Statement l = local.createStatement(); ResultSet lr = l.executeQuery(sql.toString())) {
            while (lr.next()) {
                rr.next();
                assertEquals(lr.getString(2), rr.getString(1), "the interval " + lr.getString(2));
                checked++;
            }
        }
        assertEquals(months.length * days.length * micros.length, checked);
    }

    @Test
    void manyRowsAcrossChunks() throws SQLException {
        same("SELECT i, i * 1.5 AS d, 'r' || i AS s FROM range(25000) t(i) ORDER BY i");
    }

    @Test
    void writesAndDdlReportUpdateCountsAsDuckDBDoes() throws SQLException {
        for (Connection c : List.of(remote, local)) {
            try (Statement s = c.createStatement()) {
                assertFalse(s.execute("CREATE OR REPLACE TABLE notes (id INTEGER, note VARCHAR)"));
                long ddl = s.getUpdateCount();
                assertFalse(s.execute("INSERT INTO notes VALUES (1, 'a'), (2, 'b'), (3, 'c')"));
                assertEquals(3, s.getUpdateCount(), "insert count on " + c);
                assertEquals(-1, ddl, "DDL update count on " + c);
            }
        }
        same("SELECT * FROM notes ORDER BY id");
    }

    @Test
    void errorsCarryDuckDBsMessage() {
        SQLException e = assertThrows(SQLException.class,
                () -> remote.createStatement().executeQuery("SELECT * FROM no_such_table"));
        assertTrue(e.getMessage().contains("no_such_table"), e.getMessage());
        assertEquals("SQL_BIND", e.getSQLState());
    }

    static String one(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            assertTrue(rs.next(), "no row: " + sql);
            return rs.getString(1);
        }
    }

    static Connection connect() throws SQLException {
        String url = "jdbc:warehouse:http://127.0.0.1:" + server.port() + "/main?user=alice&password=alice-pw"
                + (format.equals("json") ? "&resultFormat=json" : "");
        return DriverManager.getConnection(url);
    }

    @Test
    void aConnectionIsASessionWhatAStatementLeavesIsThereForTheNext() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("SET TimeZone = 'America/New_York'");
            assertEquals("America/New_York", one(c, "SELECT current_setting('TimeZone')"));
            // The corpus harness's workspace, exactly: attach, use, work.
            String home = one(c, "SELECT current_database()");
            s.execute("ATTACH ':memory:' AS ws_probe");
            s.execute("USE ws_probe");
            s.execute("CREATE TABLE fixture AS SELECT 42 AS answer");
            assertEquals("42", one(c, "SELECT answer FROM fixture"));
            s.execute("CREATE TEMP TABLE scratch AS SELECT 'mine' AS who");
            assertEquals("mine", one(c, "SELECT who FROM scratch"));
            s.execute("USE \"" + home + "\"");
            s.execute("DETACH ws_probe");
        }
    }

    @Test
    void twoConnectionsDoNotSeeEachOthersSessions() throws SQLException {
        try (Connection a = connect(); Connection b = connect()) {
            a.createStatement().execute("CREATE TEMP TABLE only_a AS SELECT 1 AS x");
            assertEquals("1", one(a, "SELECT x FROM only_a"));
            SQLException e = assertThrows(SQLException.class, () -> one(b, "SELECT x FROM only_a"));
            assertTrue(e.getMessage().contains("only_a"), e.getMessage());
        }
    }

    @Test
    void transactionsRollBackAndCommit() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("CREATE OR REPLACE TABLE ledger (id INTEGER)");
            c.setAutoCommit(false);
            s.execute("INSERT INTO ledger VALUES (1), (2)");
            c.rollback();
            assertEquals("0", one(c, "SELECT count(*) FROM ledger"));
            s.execute("INSERT INTO ledger VALUES (3)");
            c.commit();
            c.setAutoCommit(true);
        }
        try (Connection other = connect()) {
            assertEquals("1", one(other, "SELECT count(*) FROM ledger"), "the commit is visible elsewhere");
        }
    }

    @Test
    void aScriptRunsAndAnswersWithItsLastStatement() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            assertTrue(s.execute("CREATE OR REPLACE TABLE s1 (x INTEGER); INSERT INTO s1 VALUES (1), (2); "
                    + "SELECT sum(x) FROM s1"));
            ResultSet rs = s.getResultSet();
            assertTrue(rs.next());
            assertEquals(3, rs.getLong(1));
            SQLException e = assertThrows(SQLException.class, () -> s.execute("SELECT 1; SELECT * FROM nope_second"));
            assertTrue(e.getMessage().contains("nope_second"), "the real error, whichever statement: " + e.getMessage());
        }
    }

    @Test
    void anEmptyResultHasItsColumnsAndNoRows() throws SQLException {
        try (Statement s = remote.createStatement();
             ResultSet rs = s.executeQuery("SELECT 1 AS x WHERE false")) {
            assertEquals(1, rs.getMetaData().getColumnCount());
            assertEquals("INTEGER", rs.getMetaData().getColumnTypeName(1));
            assertFalse(rs.next());
        }
    }

    @Test
    void aPreparedStatementDescribesItsColumnsBeforeRunningAsDuckDBDoes() throws SQLException {
        String sql = """
                SELECT true a, 1::TINYINT b, 1::SMALLINT c, 1::INTEGER d, 1::BIGINT e, 1::HUGEINT f,
                       1::UTINYINT g, 1::USMALLINT h, 1::UINTEGER i, 1::UBIGINT j, 1::UHUGEINT k,
                       1::FLOAT l, NULL::DOUBLE m, 2.5::DECIMAL(9,2) n, 1.5::DECIMAL(38,10) o, 'x' p,
                       uuid() q, INTERVAL 1 DAY r, DATE '2020-01-01' s, TIME '01:02:03' t,
                       TIMESTAMP '2020-01-01' u, TIMESTAMP_S '2020-01-01' v, TIMESTAMP_MS '2020-01-01' w,
                       TIMESTAMP_NS '2020-01-01' x, TIMESTAMPTZ '2020-01-01' y, 'a'::BLOB z,
                       '{}'::JSON aa, [1, 2] ab, [1, 2]::INTEGER[2] ac, {'k': 1} ad, MAP {1: 2} ae,
                       'a'::ENUM('a', 'b') af""";
        try (var r = remote.prepareStatement(sql); var l = local.prepareStatement(sql)) {
            java.sql.ResultSetMetaData rm = r.getMetaData();
            java.sql.ResultSetMetaData lm = l.getMetaData();
            assertEquals(lm.getColumnCount(), rm.getColumnCount());
            for (int i = 1; i <= lm.getColumnCount(); i++) {
                assertEquals(lm.getColumnLabel(i), rm.getColumnLabel(i));
                assertEquals(lm.getColumnTypeName(i), rm.getColumnTypeName(i));
                assertEquals(lm.getColumnType(i), rm.getColumnType(i), lm.getColumnTypeName(i));
                assertEquals(lm.getPrecision(i), rm.getPrecision(i), lm.getColumnTypeName(i));
                assertEquals(lm.getScale(i), rm.getScale(i), lm.getColumnTypeName(i));
                assertEquals(lm.isNullable(i), rm.isNullable(i), lm.getColumnTypeName(i));
                assertEquals(lm.isSigned(i), rm.isSigned(i), lm.getColumnTypeName(i));
                // DuckDB names its own classes for its array, struct, blob and
                // JSON node; this driver names the JDBC interface (or String)
                String cls = lm.getColumnClassName(i);
                if (cls.startsWith("java.")) {
                    assertEquals(cls, rm.getColumnClassName(i), lm.getColumnTypeName(i));
                }
            }
        }
    }

    @Test
    void describingDoesNotRunTheStatement() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE described (x INTEGER)");
            try (var p = c.prepareStatement("INSERT INTO described VALUES (1) RETURNING x")) {
                assertEquals(1, p.getMetaData().getColumnCount());
            }
            try (ResultSet rs = s.executeQuery("SELECT count(*) FROM described")) {
                assertTrue(rs.next());
                assertEquals(0L, rs.getLong(1));
            }
        }
    }

    // -- a prepared statement's parameters (the heavy-failures program's A2, 2026-12-10: legend-lite's plans bind
    // values at ?, a data: payload's text, a CSV's path, a key, the run's stamp, which this driver refused) ----------

    @Test
    void eachSetterBindsItsValueThroughTheWarehouse() throws SQLException {
        String sql = "SELECT ? a, ? b, ? c, ? d, ? e, ? f, ? g, ? h, ? i, ? j, ? k, ? l, ? m, ? n";
        try (java.sql.PreparedStatement p = remote.prepareStatement(sql)) {
            p.setString(1, "it's");
            p.setLong(2, Long.MAX_VALUE);
            p.setInt(3, -7);
            p.setShort(4, (short) 3);
            p.setByte(5, (byte) 2);
            p.setDouble(6, 2.5);
            p.setFloat(7, 0.5f);
            p.setBoolean(8, true);
            p.setNull(9, java.sql.Types.VARCHAR);
            p.setObject(10, "x");
            p.setObject(11, 42L);
            p.setObject(12, 9);
            p.setObject(13, 1.25d);
            p.setObject(14, null);
            try (ResultSet rs = p.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("it's", rs.getString(1));
                assertEquals(Long.MAX_VALUE, rs.getLong(2));
                assertEquals(-7L, rs.getLong(3));
                assertEquals(3L, rs.getLong(4));
                assertEquals(2L, rs.getLong(5));
                assertEquals(2.5, rs.getDouble(6));
                assertEquals(0.5, rs.getDouble(7));
                assertTrue(rs.getBoolean(8));
                assertEquals(null, rs.getObject(9));
                assertEquals("x", rs.getString(10));
                assertEquals(42L, rs.getLong(11));
                assertEquals(9L, rs.getLong(12));
                assertEquals(1.25, rs.getDouble(13));
                assertEquals(null, rs.getObject(14));
                assertFalse(rs.next());
            }
        }
    }

    @Test
    void aWholeDoubleStaysADoubleWithItsSign() throws SQLException {
        // the A2 audit's 1: a double's token always has a . or an exponent, so 2.0 is never read back the whole number 2
        try (java.sql.PreparedStatement p = remote.prepareStatement("SELECT ? a, ? b, ? c, ? d, ? e, ? f, ? g")) {
            p.setDouble(1, 2.0);
            p.setDouble(2, -0.0);
            p.setDouble(3, 1e300);
            p.setObject(4, 3.0d);
            p.setObject(5, 0.5f);
            p.setObject(6, (short) 4);
            p.setObject(7, (byte) 5);
            try (ResultSet rs = p.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(Double.valueOf(2.0), rs.getObject(1));
                assertEquals(Double.valueOf(-0.0), rs.getObject(2));
                assertEquals(Double.valueOf(1e300), rs.getObject(3));
                assertEquals(Double.valueOf(3.0), rs.getObject(4));
                assertEquals(Double.valueOf(0.5), rs.getObject(5));
                assertEquals(Long.valueOf(4), rs.getObject(6));
                assertEquals(Long.valueOf(5), rs.getObject(7));
            }
        }
    }

    @Test
    void aPreparedStatementRunsOnlyItsOwnTextAndAHugeIndexStoresNothingMore() throws SQLException {
        try (java.sql.PreparedStatement p = remote.prepareStatement("SELECT ?")) {
            // JDBC: another text on a prepared statement is refused, set values or not
            assertThrows(SQLException.class, () -> p.executeQuery("SELECT 1"));
            p.setString(1, "x");
            assertThrows(SQLException.class, () -> p.executeQuery("SELECT 1"));
            assertThrows(SQLException.class, () -> p.execute("SELECT 1"));
            assertThrows(SQLException.class, () -> p.executeUpdate("SELECT 1"));
            // a huge index is one entry, refused at the first gap when run, never a list grown to it
            p.setString(Integer.MAX_VALUE, "far");
            p.setString(1, "x");
            SQLException gap = assertThrows(SQLException.class, p::executeQuery);
            assertTrue(gap.getMessage().contains("parameter 2"), gap.getMessage());
            p.close();
            assertThrows(SQLException.class, p::clearParameters);
        }
    }

    @Test
    void aBoundWriteIsCountedWithoutRunningThenChangesItsRowsAndRunsAgainRebound() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE bound (k VARCHAR, v BIGINT)");
            try (java.sql.PreparedStatement p = c.prepareStatement("INSERT INTO bound VALUES (?, ?)")) {
                // counting its parameters runs nothing (a describe of ONE statement: a script's leading statements run
                // as its describe prepares the last, as getMetaData's do and DuckDB's own driver's prepare did):
                // the table is still empty below
                assertEquals(2, p.getParameterMetaData().getParameterCount());
                try (ResultSet rs = s.executeQuery("SELECT count(*) FROM bound")) {
                    assertTrue(rs.next());
                    assertEquals(0L, rs.getLong(1));
                }
                p.setString(1, "a");
                p.setLong(2, 1);
                assertEquals(1, p.executeUpdate());
                p.clearParameters();
                p.setString(1, "b");
                p.setNull(2, java.sql.Types.BIGINT);
                assertEquals(1, p.executeUpdate());
            }
            try (ResultSet rs = s.executeQuery("SELECT k, v FROM bound ORDER BY k")) {
                assertTrue(rs.next());
                assertEquals("a", rs.getString(1));
                assertEquals(1L, rs.getLong(2));
                assertTrue(rs.next());
                assertEquals("b", rs.getString(1));
                assertEquals(null, rs.getObject(2));
                assertFalse(rs.next());
            }
        }
    }

    @Test
    void aValueTheWarehouseCannotCarryIsRefusedAtItsSetterByItsClass() throws SQLException {
        try (java.sql.PreparedStatement p = remote.prepareStatement("SELECT ?")) {
            SQLException decimal = assertThrows(SQLException.class, () -> p.setObject(1, new java.math.BigDecimal("1.5")));
            assertTrue(decimal.getMessage().contains("java.math.BigDecimal"), decimal.getMessage());
            SQLException uuid = assertThrows(SQLException.class, () -> p.setObject(1, java.util.UUID.randomUUID()));
            assertTrue(uuid.getMessage().contains("java.util.UUID"), uuid.getMessage());
            SQLException date = assertThrows(SQLException.class, () -> p.setObject(1, java.time.LocalDate.of(2020, 1, 1)));
            assertTrue(date.getMessage().contains("java.time.LocalDate"), date.getMessage());
            assertThrows(SQLException.class, () -> p.setDouble(1, Double.NaN));
            assertThrows(SQLException.class, () -> p.setObject(1, Double.POSITIVE_INFINITY));
            assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> p.setBigDecimal(1, java.math.BigDecimal.ONE));
            assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> p.setObject(1, "x", java.sql.Types.VARCHAR));
        }
    }

    @Test
    void aParameterLeftUnsetIsRefused() throws SQLException {
        // a gap below the highest set: refused by the driver, by its index
        try (java.sql.PreparedStatement p = remote.prepareStatement("SELECT ?, ?")) {
            p.setString(2, "b");
            SQLException e = assertThrows(SQLException.class, p::executeQuery);
            assertTrue(e.getMessage().contains("parameter 1"), e.getMessage());
        }
        // a trailing one: sent short, refused by DuckDB (the driver keeps no count of its own, A2 audit's 3)
        try (java.sql.PreparedStatement p = remote.prepareStatement("SELECT ?::VARCHAR, ?::VARCHAR")) {
            p.setString(1, "a");
            assertThrows(SQLException.class, p::executeQuery);
        }
    }

    @Test
    void theParameterCountIsDuckDBsAsItsOwnDriverGivesIt() throws SQLException {
        for (String sql : List.of("SELECT 1", "SELECT ?", "SELECT * FROM range(?)", "SELECT ?::VARCHAR AS t", "SELECT ?::BIGINT + ?::BIGINT AS s, ?::VARCHAR AS t",
                "SELECT '?' AS q, ?::INTEGER AS p -- ?",
                // legend-lite's CSV read, its file's path the one ? (DuckDb.csvStatements; the corpus's testLoadCsv)
                "SELECT * FROM read_csv(?, header = true, auto_detect = false, columns = {'c0': 'VARCHAR'})")) {
            try (var r = remote.prepareStatement(sql); var l = local.prepareStatement(sql)) {
                int want = l.getParameterMetaData().getParameterCount();
                int got;
                try {
                    got = r.getParameterMetaData().getParameterCount();
                } catch (SQLException e) {
                    throw new AssertionError(sql + ": " + e.getMessage(), e);
                }
                assertEquals(want, got, sql);
            }
        }
    }

    @Test
    void aGrantStatementCountsNoParameters() throws SQLException {
        try (var r = remote.prepareStatement("GRANT SELECT ON TABLE nothing TO nobody")) {
            assertEquals(0, r.getParameterMetaData().getParameterCount());
        }
    }

    @Test
    void aStatementWhoseColumnsAwaitItsParametersIsCountedButItsColumnsAreNotGuessed() throws SQLException {
        // DuckDB types such a result only once its ?s are bound (one column of the INVALID type until then): the
        // warehouse says so, the count still DuckDB's, and the columns are refused by name, never guessed
        for (String sql : List.of("SELECT ? AS x", "SELECT * FROM range(?)")) {
            try (var r = remote.prepareStatement(sql)) {
                assertEquals(1, r.getParameterMetaData().getParameterCount(), sql);
                SQLException e = assertThrows(SQLException.class, r::getMetaData);
                assertTrue(e.getMessage().contains("only once its parameters are bound"), e.getMessage());
            }
        }
    }

    @Test
    void theDatabaseIsTheEngineBehindTheSession() throws SQLException {
        assertEquals(local.getMetaData().getDatabaseProductName(), remote.getMetaData().getDatabaseProductName());
        assertEquals(local.getMetaData().getDatabaseProductVersion(), remote.getMetaData().getDatabaseProductVersion());
    }
}
