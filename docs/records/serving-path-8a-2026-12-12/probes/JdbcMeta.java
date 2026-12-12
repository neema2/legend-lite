// Step 8a's scratch probe: what DuckDB's JDBC driver reports for a result's columns (the type name, the JDBC type
// code, precision, scale, nullability) and the Java class of each getObject; and the trap, with two copies of the
// engine in one JVM. Not product code.
// java --enable-native-access=ALL-UNNAMED -cp duckdb_jdbc.jar JdbcMeta.java meta
// java --enable-native-access=ALL-UNNAMED -cp duckdb_jdbc.jar JdbcMeta.java twocopies <libduckdb> <file>
import static java.lang.foreign.ValueLayout.*;

import java.lang.foreign.*;
import java.lang.invoke.MethodHandle;
import java.nio.file.Path;
import java.sql.*;

public class JdbcMeta {
    static final String SQL = "SELECT TIMESTAMP '2024-01-01 00:00:00.123456' AS ts, TIMESTAMP_NS '2024-01-01 00:00:00.123456789' AS tns,"
            + " TIMESTAMPTZ '2024-01-01 00:00:00.123456+00' AS tstz, DATE '2024-01-01' AS d, TIME '12:34:56.123456' AS t,"
            + " 1::TINYINT AS i8, 1::SMALLINT AS i16, 1::INTEGER AS i32, 1::BIGINT AS i64, 1::HUGEINT AS i128, 1::UBIGINT AS u64,"
            + " 1.5::FLOAT AS f32, 1.5::DOUBLE AS f64, 1.25::DECIMAL(18,2) AS dec18, 1.25::DECIMAL(38,10) AS dec38,"
            + " 'x' AS s, true AS b, '{\"a\":1}'::JSON AS j, uuid() AS u, [1,2] AS l, {'a': 1} AS st, MAP {'k': 1} AS m,"
            + " 'ab'::BLOB AS bl, INTERVAL 1 DAY AS iv, [1,2]::INTEGER[2] AS arr, NULL AS nul, (SELECT 1 WHERE false) AS empty_int";

    public static void main(String[] a) throws Throwable {
        if (a[0].equals("meta")) meta();
        else twoCopies(Path.of(a[1]), a[2]);
    }

    static void meta() throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement s = c.createStatement();
                ResultSet r = s.executeQuery(SQL)) {
            ResultSetMetaData md = r.getMetaData();
            r.next();
            System.out.println("label | getColumnTypeName | getColumnType | precision | scale | isNullable | getObject class");
            for (int i = 1; i <= md.getColumnCount(); i++) {
                Object o = r.getObject(i);
                System.out.println(md.getColumnLabel(i) + " | " + md.getColumnTypeName(i) + " | " + md.getColumnType(i)
                        + " | " + md.getPrecision(i) + " | " + md.getScale(i) + " | " + md.isNullable(i) + " | "
                        + (o == null ? "null" : o.getClass().getName()));
            }
            System.out.println("product " + c.getMetaData().getDatabaseProductName() + " " + c.getMetaData().getDatabaseProductVersion()
                    + "; autocommit " + c.getAutoCommit() + "; isolation " + c.getTransactionIsolation());
            try {
                c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                System.out.println("setTransactionIsolation(REPEATABLE_READ) -> " + c.getTransactionIsolation());
            } catch (SQLException e) {
                System.out.println("setTransactionIsolation(REPEATABLE_READ) refused: " + e.getMessage());
            }
        }
    }

    /** The JDBC driver's copy and a copy loaded from {@code lib} by path, in one JVM, on one file. */
    static void twoCopies(Path lib, String file) throws Throwable {
        try (Connection j = DriverManager.getConnection("jdbc:duckdb:" + file); Statement s = j.createStatement()) {
            s.execute("CREATE OR REPLACE TABLE t AS SELECT 1 AS x");
            System.out.println("JDBC copy: opened " + file + " and wrote t");
            Linker L = Linker.nativeLinker();
            SymbolLookup sl = SymbolLookup.libraryLookup(lib, Arena.global());
            MethodHandle open = L.downcallHandle(sl.find("duckdb_open_ext").orElseThrow(),
                    FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS));
            MethodHandle version = L.downcallHandle(sl.find("duckdb_library_version").orElseThrow(), FunctionDescriptor.of(ADDRESS));
            System.out.println("C copy loaded: " + ((MemorySegment) version.invokeExact()).reinterpret(64).getString(0));
            try (Arena ar = Arena.ofConfined()) {
                MemorySegment out = ar.allocate(ADDRESS), err = ar.allocate(ADDRESS);
                MemorySegment path = ar.allocateFrom(file);
                int st = (int) open.invokeExact(path, out, MemorySegment.NULL, err);
                MemorySegment e = err.get(ADDRESS, 0);
                System.out.println("C copy: duckdb_open_ext on the same file while JDBC holds it -> state " + st
                        + (e.equals(MemorySegment.NULL) ? "" : " (" + e.reinterpret(400).getString(0).lines().findFirst().orElse("") + ")"));
            }
            s.execute("INSERT INTO t VALUES (2)");
            System.out.println("JDBC copy still writes after the C copy's open");
        }
    }
}
