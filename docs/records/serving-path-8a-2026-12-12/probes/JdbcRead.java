// Step 8a's scratch probe: the scorecard's relation read through DuckDB's JDBC driver, a getter per cell (the
// homework's MemProbe without /proc: run under /usr/bin/time -l for the peak). Not product code.
// java -Xmx256m --enable-native-access=ALL-UNNAMED -cp duckdb_jdbc.jar JdbcRead.java FILE default|stream
import java.sql.*;
import java.util.Properties;

public class JdbcRead {
    public static void main(String[] a) throws Exception {
        Properties p = new Properties();
        if (a[1].equals("stream")) p.setProperty("jdbc_stream_results", "true");
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:" + a[0], p);
                Statement s = c.createStatement()) {
            long t0 = System.nanoTime(), first = -1, n = 0;
            try (ResultSet r = s.executeQuery("SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH")) {
                while (r.next()) {
                    if (n == 0) first = (System.nanoTime() - t0) / 1_000_000;
                    r.getLong(1);
                    r.getString(2);
                    r.getBigDecimal(3);
                    r.getObject(4, java.time.LocalDateTime.class);
                    r.getInt(5);
                    n++;
                }
            }
            System.out.println("jdbc " + a[1] + ": rows " + n + ", first row " + first + " ms, all "
                    + (System.nanoTime() - t0) / 1_000_000 + " ms");
        }
    }
}
