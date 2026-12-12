// RECORD (2026-12-12): THE ATTACH RACE (HOMEWORK.md, section 15, (c)). A DuckDB file opened and closed once a query,
//   as exec/Sessions.open does for a database a connection declares, by several threads at once, with no server and
//   none of lite's code: the JDBC driver alone. When the last connection to the file closes, DuckDB closes the
//   database; an open that arrives while it closes is refused ("Unique file handle conflict: Cannot attach ... is
//   already attached"). It prints the queries answered and refused at 1, 2, 4, 8 and 16 threads, 10 s a level, first
//   with every thread opening and closing, then with one connection held open beside them (the database then never
//   closes). Scratch, not built by Bazel: `java -cp duckdb_jdbc-1.5.6.0.jar AttachRace.java`.

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class AttachRace {

    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("attach");
        String url = "jdbc:duckdb:" + dir.resolve("bench.duckdb");
        try (Connection c = DriverManager.getConnection(url); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE BENCH (ID BIGINT PRIMARY KEY, NAME VARCHAR(64), AMOUNT DECIMAL(18,2), TS TIMESTAMP,"
                    + " BUCKET INTEGER)");
            s.execute("INSERT INTO BENCH SELECT i, 'name-' || i, (i % 100000) / 100.0,"
                    + " TIMESTAMP '2026-01-01 00:00:00' + to_seconds(i), i % 100 FROM range(10000000) t(i)");
        }
        System.out.println("ATTACH processors " + Runtime.getRuntime().availableProcessors());
        for (int threads : new int[] {1, 2, 4, 8, 16}) {
            level(url, threads, "opened and closed a query");
        }
        try (Connection held = DriverManager.getConnection(url)) {
            for (int threads : new int[] {4, 16}) {
                level(url, threads, "opened and closed a query, one connection held open beside them");
            }
        }
    }

    private static void level(String url, int threads, String how) throws Exception {
        AtomicLong answered = new AtomicLong();
        AtomicLong refused = new AtomicLong();
        AtomicReference<String> first = new AtomicReference<>();
        long end = System.nanoTime() + 10_000_000_000L;
        List<Thread> all = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            Thread t = new Thread(() -> {
                while (System.nanoTime() < end) {
                    try (Connection c = DriverManager.getConnection(url); Statement s = c.createStatement();
                            ResultSet r = s.executeQuery("SELECT BUCKET, count(ID), sum(AMOUNT) FROM BENCH GROUP BY BUCKET")) {
                        while (r.next()) {
                            r.getLong(2);
                        }
                        answered.incrementAndGet();
                    } catch (SQLException e) {
                        refused.incrementAndGet();
                        first.compareAndSet(null, e.getMessage());
                    }
                }
            });
            t.start();
            all.add(t);
        }
        for (Thread t : all) {
            t.join();
        }
        String said = first.get() == null ? "" : first.get().replaceAll("\"/[^\"]*\"", "\"<the file>\"");
        System.out.printf("ATTACH %2d threads, %s: answered %d, refused %d%s%n", threads, how, answered.get(),
                refused.get(), said.isEmpty() ? "" : " (the first: " + said.substring(0, Math.min(said.length(), 150)) + ")");
    }
}
