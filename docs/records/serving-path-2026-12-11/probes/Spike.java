// RECORD (2026-12-11): the same DuckDB rows read by JDBC getters and by DuckDB's Arrow export through Arrow's Java
//   library (HOMEWORK.md, section 1). Scratch, not built by Bazel:
//   java --add-opens=java.base/java.nio=ALL-UNNAMED -cp <DuckDB's driver + Arrow's ten jars + this>
//        Spike FILE ROWS jdbc|arrow-read|arrow-ipc RUNS
import java.io.OutputStream;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDateTime;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.duckdb.DuckDBResultSet;

public class Spike {
    static final class Count extends OutputStream {
        long n;
        @Override public void write(int b) { n++; }
        @Override public void write(byte[] b, int o, int l) { n += l; }
    }

    static final String SELECT = "SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH";

    public static void main(String[] a) throws Exception {
        String file = a[0];
        long rows = Long.parseLong(a[1]);
        String mode = a[2];
        int reps = Integer.parseInt(a[3]);
        long batch = a.length > 4 ? Long.parseLong(a[4]) : 65536;
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:" + file)) {
            try (Statement s = c.createStatement()) {
                s.execute("CREATE TABLE IF NOT EXISTS BENCH AS SELECT CAST(i AS BIGINT) AS ID,"
                        + " 'name' || CAST(i AS VARCHAR) AS NAME,"
                        + " CAST(CAST(i AS DECIMAL(18,2)) / 7 AS DECIMAL(18,2)) AS AMOUNT,"
                        + " TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i % 86400) SECOND AS TS,"
                        + " CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS BUCKET"
                        + " FROM range(" + rows + ") t(i)");
            }
            for (int r = 0; r < reps; r++) {
                long t0 = System.nanoTime();
                long n = 0, bytes = 0, check = 0;
                try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(SELECT)) {
                    switch (mode) {
                        case "jdbc" -> {
                            while (rs.next()) {
                                long id = rs.getLong(1);
                                String name = rs.getString(2);
                                BigDecimal amount = rs.getBigDecimal(3);
                                LocalDateTime ts = rs.getObject(4, LocalDateTime.class);
                                Object bucket = rs.getObject(5);
                                check += id + name.length() + amount.scale() + ts.getSecond() + (bucket == null ? 0 : 1);
                                n++;
                            }
                        }
                        case "arrow-read", "arrow-ipc" -> {
                            try (BufferAllocator alloc = new RootAllocator();
                                    ArrowReader reader = (ArrowReader) rs.unwrap(DuckDBResultSet.class)
                                            .arrowExportStream(alloc, batch)) {
                                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                                if (mode.equals("arrow-ipc")) {
                                    Count out = new Count();
                                    try (ArrowStreamWriter w = new ArrowStreamWriter(root, null, out)) {
                                        w.start();
                                        while (reader.loadNextBatch()) {
                                            n += root.getRowCount();
                                            w.writeBatch();
                                        }
                                        w.end();
                                    }
                                    bytes = out.n;
                                } else {
                                    while (reader.loadNextBatch()) {
                                        n += root.getRowCount();
                                    }
                                }
                                if (r == 0) {
                                    System.out.println("  schema: " + root.getSchema().getFields());
                                }
                            }
                        }
                        default -> throw new IllegalArgumentException(mode);
                    }
                }
                long ms = (System.nanoTime() - t0) / 1_000_000;
                System.out.println("  " + mode + " run " + r + ": " + n + " rows in " + ms + " ms"
                        + (bytes > 0 ? ", " + bytes + " IPC bytes" : "") + (check != 0 ? " (check " + check + ")" : ""));
            }
        }
    }
}
