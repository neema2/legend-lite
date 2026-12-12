// RECORD (2026-12-12): where a DuckDB answer lives while JDBC reads it (HOMEWORK.md, section 6). One JVM a mode, the
//   heap capped, so the process's resident memory beyond the heap is DuckDB's own. Scratch, not built by Bazel:
//   java -Xmx256m --enable-native-access=ALL-UNNAMED -cp <duckdb_jdbc + this> MemProbe FILE ROWS default|stream [ordered]
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

public class MemProbe {
    static long kb(String key) throws Exception {
        for (String l : Files.readAllLines(Path.of("/proc/self/status"))) {
            if (l.startsWith(key + ":")) {
                return Long.parseLong(l.replaceAll("[^0-9]", ""));
            }
        }
        return -1;
    }

    public static void main(String[] a) throws Exception {
        String file = a[0];
        long rows = Long.parseLong(a[1]);
        String mode = a[2];
        String order = a.length > 3 && a[3].equals("ordered") ? " ORDER BY ID" : "";
        Properties p = new Properties();
        if (mode.equals("stream")) {
            p.setProperty("jdbc_stream_results", "true");
        }
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:" + file, p)) {
            try (Statement s = c.createStatement()) {
                s.execute("CREATE TABLE IF NOT EXISTS BENCH AS SELECT CAST(i AS BIGINT) AS ID,"
                        + " 'name' || CAST(i AS VARCHAR) AS NAME,"
                        + " CAST(CAST(i AS DECIMAL(18,2)) / 7 AS DECIMAL(18,2)) AS AMOUNT,"
                        + " TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i % 86400) SECOND AS TS,"
                        + " CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS BUCKET"
                        + " FROM range(" + rows + ") t(i)");
            }
            long rss0 = kb("VmRSS");
            long t0 = System.nanoTime();
            try (Statement s = c.createStatement();
                    ResultSet r = s.executeQuery("SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH" + order)) {
                long tExec = System.nanoTime();
                long rssExec = kb("VmRSS");
                long n = 0;
                long tFirst = 0;
                long rssMid = 0;
                while (r.next()) {
                    if (n == 0) {
                        tFirst = System.nanoTime();
                    }
                    r.getLong(1);
                    r.getString(2);
                    r.getBigDecimal(3);
                    r.getObject(4, java.time.LocalDateTime.class);
                    r.getInt(5);
                    n++;
                    if (n == rows / 2) {
                        rssMid = kb("VmRSS");
                    }
                }
                long tEnd = System.nanoTime();
                System.out.printf("%s%s rows=%d  executeQuery returned %d ms  first row %d ms  last row %d ms"
                        + "  RSS before %d MB, after executeQuery %d MB, mid-read %d MB, peak %d MB%n",
                        mode, order.isEmpty() ? "" : " ordered", n, (tExec - t0) / 1_000_000, (tFirst - t0) / 1_000_000,
                        (tEnd - t0) / 1_000_000, rss0 / 1024, rssExec / 1024, rssMid / 1024, kb("VmHWM") / 1024);
            }
        }
    }
}
