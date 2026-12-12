// RECORD (2026-12-12): THE SERVING PATH'S BASELINE (HOMEWORK.md, section 13). The user, 2026-12-12: "Should we
//   actually measure that as part of this work at understand the number and what we want it to be in our new
//   version?  Same with speed and the others too?  Before we start". Each of the scorecard's timed measures taken
//   beside its floor, the same rows read with no server in the same JVM, so that what a number is made of can be said:
//     A  one request, split: through the server over a socket, the route called in process, the raw JDBC read, and
//        the query's rows made inside DuckDB with none read out; the cores busy during each
//     B  1, 2, 4 and 8 at once on each of those paths; then 1 and 4 with DuckDB held to one thread
//     C  the first byte's share and the run-ahead, as the timing card measures them
//     D  the process's resident memory, and the part of it outside the heap, at its peak
//     F  /health while 16 data requests are in flight
//   It prints, and asserts nothing about a time, so it runs on any commit. Scratch, not built by Bazel: to run it,
//   copy it to core/src/test/java/com/legend/server/ and add to core/BUILD.bazel, uncommitted:
//     junit_test(name = "serving_baseline_probe_test", memory_mb = 2048, size = "large",
//         select = ["--select-class=com.legend.server.ServingBaselineProbeTest"], tags = ["manual", "exclusive"],
//         runtime_deps = [":core_tests_lib", ":drivers"])
//   then `bazel test //core:serving_baseline_probe_test --test_output=streamed --cache_test_results=no`.

package com.legend.server;

import static java.util.Locale.ROOT;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

final class ServingBaselineProbeTest {

    private static final String ROWS_SQL = "SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH ORDER BY ID";

    private static Path dir;
    private static Path database;
    private static String body;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("serving-baseline");
        database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ArrowScorecardTest.ROWS);
        body = ArrowScorecardTest.Bench.request(ArrowScorecardTest.Bench.model(database));
        server = new LegendHttpServer(0, InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, dir.toString());
        server.start();
    }

    @AfterAll
    static void tearDown() throws IOException {
        if (server != null) {
            server.stop();
        }
        if (dir != null) {
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    /** One piece of work, timed. */
    @FunctionalInterface
    private interface Work {
        void run() throws Exception;
    }

    /** The four paths the same rows take. */
    private static Work http() {
        return () -> {
            Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
            if (r.status() != 200 || !r.complete()) {
                throw new IllegalStateException("query/run over HTTP: " + r.status() + ", whole " + r.complete());
            }
        };
    }

    private static Work inProcess() {
        return () -> ArrowScorecardTest.Bench.inProcess(body, dir, new ArrowScorecardTest.Counting());
    }

    private static Work jdbcRead() {
        return () -> {
            long n = 0;
            try (Connection c = com.legend.testbackend.TestBackends.platformFile(database);
                    Statement s = c.createStatement();
                    ResultSet r = s.executeQuery(ROWS_SQL)) {
                while (r.next()) {
                    r.getLong(1);
                    r.getString(2);
                    r.getBigDecimal(3);
                    r.getObject(4, java.time.LocalDateTime.class);
                    r.getInt(5);
                    n++;
                }
            }
            if (n != ArrowScorecardTest.ROWS) {
                throw new IllegalStateException("the raw read drained " + n + " rows");
            }
        };
    }

    private static Work engineAlone() {
        return () -> {
            try (Connection c = com.legend.testbackend.TestBackends.platformFile(database);
                    Statement s = c.createStatement()) {
                s.execute("CREATE OR REPLACE TEMP TABLE made AS " + ROWS_SQL);
            }
        };
    }

    private static long cpuNanos() {
        return ((com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory
                .getOperatingSystemMXBean()).getProcessCpuTime();
    }

    /** {@code n} threads each doing {@code work} once, started together: {wall nanoseconds, the process's CPU
     *  nanoseconds}. */
    private static long[] together(int n, Work work) throws Exception {
        CountDownLatch ready = new CountDownLatch(n);
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failed = java.util.Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < n; i++) {
            threads.add(Thread.ofPlatform().start(() -> {
                ready.countDown();
                try {
                    go.await();
                    work.run();
                } catch (Throwable t) {
                    failed.add(t);
                }
            }));
        }
        ready.await();
        long cpu0 = cpuNanos();
        long t0 = System.nanoTime();
        go.countDown();
        for (Thread t : threads) {
            t.join();
        }
        long wall = System.nanoTime() - t0;
        long cpu = cpuNanos() - cpu0;
        if (!failed.isEmpty()) {
            throw new IllegalStateException(n + " at once: " + failed.get(0), failed.get(0));
        }
        return new long[] {wall, cpu};
    }

    /** The median of {@code runs} measurements of {@code n} at once, by wall time. */
    private static long[] median(int runs, int n, Work work) throws Exception {
        long[][] all = new long[runs][];
        for (int i = 0; i < runs; i++) {
            all[i] = together(n, work);
        }
        java.util.Arrays.sort(all, java.util.Comparator.comparingLong(a -> a[0]));
        return all[runs / 2];
    }

    private static String ms(long nanos) {
        return String.format(ROOT, "%,d ms", nanos / 1_000_000);
    }

    private static String cores(long[] wallAndCpu) {
        return String.format(ROOT, "%.1f", (double) wallAndCpu[1] / wallAndCpu[0]);
    }

    /** A field of /proc/self/status in kB ({@code VmRSS}, {@code VmHWM}); -1 where there is none (not Linux). */
    private static long statusKb(String field) {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith(field + ":")) {
                    return Long.parseLong(line.replaceAll("[^0-9]", ""));
                }
            }
        } catch (IOException | RuntimeException e) {
            // no /proc: reported as -1
        }
        return -1;
    }

    /** Samples the process's resident memory every 5 ms while {@code work} runs: {peak resident MB, peak resident
     *  outside the heap's committed memory MB}. */
    private static long[] memoryDuring(Work work) throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        AtomicLong peak = new AtomicLong();
        AtomicLong peakOutside = new AtomicLong();
        Thread sampler = Thread.ofPlatform().daemon(true).start(() -> {
            while (!done.get()) {
                long rss = statusKb("VmRSS") / 1024;
                long heap = Runtime.getRuntime().totalMemory() >> 20;
                peak.accumulateAndGet(rss, Math::max);
                peakOutside.accumulateAndGet(rss - heap, Math::max);
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        try {
            work.run();
        } finally {
            done.set(true);
            sampler.join();
        }
        return new long[] {peak.get(), peakOutside.get()};
    }

    private static long health() throws IOException {
        long t0 = System.nanoTime();
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.getPort())) {
            socket.setSoTimeout(120_000);
            OutputStream out = socket.getOutputStream();
            out.write("GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                    .getBytes(StandardCharsets.US_ASCII));
            out.flush();
            InputStream in = socket.getInputStream();
            String answer = new String(in.readAllBytes(), StandardCharsets.US_ASCII);
            if (!answer.startsWith("HTTP/1.1 200")) {
                throw new IOException("/health answered " + answer.lines().findFirst().orElse(""));
            }
        }
        return System.nanoTime() - t0;
    }

    @Test
    void baseline() throws Exception {
        int cpus = Runtime.getRuntime().availableProcessors();
        System.out.println("BASELINE " + ArrowScorecardTest.ROWS + " rows by 5 columns, " + cpus + " processors, "
                + System.getProperty("os.name") + " " + System.getProperty("os.arch") + ", Java "
                + Runtime.version().feature() + ", the server's pool " + Math.max(8, 2 * cpus) + " threads");

        // the warm-up, kept nowhere
        for (int i = 0; i < 5; i++) {
            inProcess().run();
        }
        for (int i = 0; i < 3; i++) {
            http().run();
            jdbcRead().run();
            engineAlone().run();
        }

        String[] names = {"over HTTP (the server, a socket)", "the route in process (no socket)",
                "the raw JDBC read (no server)", "the engine alone (rows made, none read)"};
        Work[] paths = {http(), inProcess(), jdbcRead(), engineAlone()};

        // A. one request, split
        System.out.println("A. ONE REQUEST (the median of 7): its time, and the cores busy while it ran");
        long[] single = new long[paths.length];
        for (int p = 0; p < paths.length; p++) {
            long[] m = median(7, 1, paths[p]);
            single[p] = m[0];
            System.out.printf(ROOT, "  %-42s %9s   %s cores%n", names[p], ms(m[0]), cores(m));
        }
        System.out.printf(ROOT, "  speed, as the card has it (HTTP over the raw JDBC read, times 100): %d%n",
                single[0] * 100 / single[2]);
        System.out.printf(ROOT, "  the server's own share (HTTP over the route in process, times 100): %d%n",
                single[0] * 100 / single[1]);

        // B. N at once
        System.out.println("B. N AT ONCE (the median of 5): the time for all N; that time over N singles, times 100"
                + " (100 is one at a time, 100/N is free); rows a second; the cores busy");
        for (int n : new int[] {1, 2, 4, 8}) {
            for (int p = 0; p < paths.length; p++) {
                long[] m = median(5, n, paths[p]);
                System.out.printf(ROOT, "  N=%d  %-42s %9s   x100 %4d   %,11d rows/s   %s cores%n", n, names[p],
                        ms(m[0]),
                        m[0] * 100 / (n * single[p]), (long) (n * (double) ArrowScorecardTest.ROWS * 1e9 / m[0]),
                        cores(m));
            }
        }

        // B2. the same with DuckDB held to one thread: a connection kept open holds the file's one instance
        try (Connection holder = com.legend.testbackend.TestBackends.platformFile(database);
                Statement s = holder.createStatement()) {
            s.execute("SET threads TO 1");
            String threads;
            try (Connection other = com.legend.testbackend.TestBackends.platformFile(database);
                    Statement o = other.createStatement();
                    ResultSet r = o.executeQuery("SELECT current_setting('threads')")) {
                r.next();
                threads = r.getString(1);
            }
            System.out.println("B2. DUCKDB HELD TO ONE THREAD (another connection reads threads = " + threads + ")");
            long[] one = new long[paths.length];
            for (int n : new int[] {1, 4}) {
                for (int p = 0; p < paths.length; p++) {
                    long[] m = median(5, n, paths[p]);
                    if (n == 1) {
                        one[p] = m[0];
                    }
                    System.out.printf(ROOT, "  N=%d  %-42s %9s   x100 %4d   %s cores%n", n, names[p], ms(m[0]),
                            m[0] * 100 / (n * one[p]), cores(m));
                }
            }
        } catch (Exception e) {
            System.out.println("B2. NOT RUN: " + e);
        }

        // C. the first byte's share and the run-ahead, as the timing card measures them
        long[] share = new long[5];
        long[] first = new long[5];
        for (int i = 0; i < share.length; i++) {
            Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
            share[i] = r.firstByteNanos() * 100 / r.lastByteNanos();
            first[i] = r.firstByteNanos();
        }
        long start = ArrowScorecardTest.Bench.allocatedByOthers();
        long[] ahead = {-1};
        Http.post(server.getPort(), "/api/lite/v1/query/run", body, read -> {
            if (ahead[0] < 0 && read >= 1 << 20) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ahead[0] = ArrowScorecardTest.Bench.allocatedByOthers() - start;
            }
        });
        long whole = ArrowScorecardTest.Bench.allocatedByOthers() - start;
        System.out.printf(ROOT, "C. THE FIRST BYTE at %s, %d%% of the request (the median of 5); THE RUN-AHEAD %d%% (a"
                + " client that read 1 MB and waited)%n", ms(ArrowScorecardTest.median(first)),
                ArrowScorecardTest.median(share), ahead[0] * 100 / whole);

        // D. the process's memory
        System.gc();
        long restRss = statusKb("VmRSS") / 1024;
        long restHeap = Runtime.getRuntime().totalMemory() >> 20;
        System.out.printf(ROOT, "D. MEMORY at rest: resident %,d MB, the heap's committed %,d MB (its limit %,d MB)%n",
                restRss, restHeap, Runtime.getRuntime().maxMemory() >> 20);
        for (int n : new int[] {1, 4, 8}) {
            long[] m = memoryDuring(() -> together(n, http()));
            System.out.printf(ROOT, "  N=%d over HTTP: resident at most %,d MB; outside the heap at most %,d MB (at"
                    + " rest %,d)%n", n, m[0], m[1], restRss - restHeap);
            long[] j = memoryDuring(() -> together(n, jdbcRead()));
            System.out.printf(ROOT, "  N=%d the raw JDBC read: resident at most %,d MB; outside the heap at most %,d"
                    + " MB%n", n, j[0], j[1]);
        }
        System.out.printf(ROOT, "  the process's high-water mark: %,d MB%n", statusKb("VmHWM") / 1024);

        // F. /health while 16 data requests are in flight
        long[] quiet = new long[20];
        for (int i = 0; i < quiet.length; i++) {
            quiet[i] = health();
        }
        List<Long> busy = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean done = new AtomicBoolean();
        Thread prober = Thread.ofPlatform().start(() -> {
            while (!done.get()) {
                try {
                    busy.add(health());
                    Thread.sleep(20);
                } catch (Exception e) {
                    busy.add(-1L);
                    return;
                }
            }
        });
        long[] load = together(16, http());
        done.set(true);
        prober.join();
        long worst = busy.stream().mapToLong(Long::longValue).max().orElse(-1);
        long[] sorted = busy.stream().mapToLong(Long::longValue).sorted().toArray();
        System.out.printf(ROOT, "F. /health alone: %s at the median, %s at worst (20 calls). With 16 data requests in"
                + " flight (all 16 whole in %s): %d calls, %s at the median, %s at worst%n",
                ms(ArrowScorecardTest.median(quiet)), ms(java.util.Arrays.stream(quiet).max().getAsLong()),
                ms(load[0]), sorted.length, sorted.length == 0 ? "none" : ms(sorted[sorted.length / 2]), ms(worst));
    }
}
