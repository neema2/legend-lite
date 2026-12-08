// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE ARROW SCORECARD (docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 3; the contributor's request, 2026-12-06: "as
 * part of the plan we should include a mechanism to stress test and measuring the design, so that on each CI, we can
 * undertand if we diverging from the outcomes we setting here"): each outcome of the Arrow data path as a number a CI
 * runner can reproduce, measured on lite's own {@code query/run} in Arrow over a generated DuckDB relation, printed as
 * a card, and held to its pin ({@link #PINS}) on every run of the {@code perf} lane ({@code //gates:perf}).
 *
 * <p>Wall-clock time on a shared runner moves by tens of percent from run to run, so a gated number is an exact
 * count, a ratio of two numbers taken in the same request, or a ratio against a reference measured in the same job.
 * The rows:
 * <ul>
 *   <li>{@code arrow.alloc_bytes_per_row}: heap bytes the answer allocates per row, the route called on the test's
 *       own thread (the whole run is on one thread: PLAN_AND_RESULT Q4), so nothing else's allocation is counted.</li>
 *   <li>{@code arrow.alloc_x100_per_answer_byte}: the same bytes per byte of the answer, times 100 (the copies).</li>
 *   <li>{@code arrow.first_byte_x100}: in one large request over HTTP, the time to the answer's first byte as a share
 *       of the time to its last, times 100 (about 100 while the answer is held whole; small once it streams).</li>
 *   <li>{@code arrow.run_ahead_x100}: back pressure. A client reads 1 MB of the answer and waits; the share of the
 *       request's whole allocation the server has made by then, times 100 (about 100 while the answer is made whole
 *       before its first byte; small once the server waits on the client). Counted, not read off the heap: the JDK
 *       copies a held answer into a direct buffer before it writes it, and whether the heap copy is still live then
 *       depends on the JIT (measured 2026-12-07: a heap reading of the held answer was 52 MB in four runs of eight, 0
 *       in the other four).</li>
 *   <li>{@code arrow.speed_x100}: one HTTP request's time over the raw JDBC read of the same rows in the same job,
 *       times 100. Timed: gated on Linux x86_64 alone, the CI runner the pins are taken on.</li>
 *   <li>{@code arrow.concurrent_x100}: four requests at once, their time over four single requests', times 100 (100
 *       while the server answers one request at a time). Timed: gated as speed is.</li>
 *   <li>{@code arrow.same_answer}: the answer over HTTP is byte for byte the answer of the same run in process.</li>
 * </ul>
 * The capped heap's row is {@link ArrowScorecardHeapTest}'s, a target of its own with a 256 MB heap.
 *
 * <p>A row worse than its pin by more than its tolerance fails the card and names the outcome. A row better than its
 * pin by more than 15% prints the pin to move; it moves in a commit with a dated line, as every pin of the guard files
 * (tools/guards/shrink_only.py watches {@link #PINS}). The card is printed before it is held to its pins, so a failing
 * run's numbers are in its log.
 */
@Tag("perf")
final class ArrowScorecardTest {

    /**
     * THE PINS (each lower is better; a ratio in hundredths). A row absent here is reported, not gated. The timed rows'
     * pins are the CI runner's own numbers (Linux x86_64), gated there alone.
     * Each pin moves with a dated line: down when the card says a row has improved, up only on the user's word.
     */
    static final Map<String, Integer> PINS = Map.of(
            // the baseline, measured 2026-12-07 on main's e515db55f5 (the JDK server holding each answer whole), at
            // 1,000,000 rows on macOS arm64: 1564, 2877, 98 and 100 (allocation counts and the in-request ratios hold
            // across machines; the timed rows wait for the CI runner's).
            // Moved 2026-12-07 by P0's streamed answer (the server's Streamed response: query/run and legend-engine's
            // execute in Arrow written as the run makes them), five runs each: 1398, 2572-2573, 2 and 4. The two
            // ratios pinned at the plan's targets, 10 and 25, not at what macOS measured (2026-12-07, the P0 audit's
            // SHOULD-FIX 2): how far the server writes ahead and when its first byte lands depend on the platform's
            // socket buffers (Linux's loopback autotunes to 4 MB of send buffer) -- PLATFORM_BOUND.
            "arrow.alloc_bytes_per_row", 1398,
            "arrow.alloc_x100_per_answer_byte", 2573,
            "arrow.first_byte_x100", 10,
            "arrow.run_ahead_x100", 25,
            // The timed rows, pinned 2026-12-07 at the worst of four Linux x86_64 runs ("Worst of four", proposed by
            // the contributor; the timed rows were unpinned, so nothing loosens; the owner may tighten them). Four runs
            // of the perf lane on the fork's CI (runs 47917731930, 47937202072, 47937206364, 47937212028): speed 191,
            // 169, 189, 172; concurrent 48, 50, 44, 50. Gated on Linux x86_64 alone (TIMED).
            "arrow.speed_x100", 191,
            "arrow.concurrent_x100", 50);

    /** The plan's targets, printed beside each row (not gated: a target becomes the pin once a phase meets it). */
    static final Map<String, String> TARGETS = Map.of(
            "arrow.alloc_bytes_per_row", "P2: near 0 (no Java object per cell)",
            "arrow.alloc_x100_per_answer_byte", "P0: 100 or less (one copy); P6: near 0",
            "arrow.first_byte_x100", "P0: 10 or less (the answer streams)",
            "arrow.run_ahead_x100", "P0: 25 or less (the server waits on its client)",
            "arrow.speed_x100", "P2: lite's ADBC pull as the reference, 130 or less",
            "arrow.concurrent_x100", "P0: 60 or less (requests overlap)",
            "arrow.same_answer", "always yes");

    /** How much worse than its pin a row may be: 10% for an allocation count, 15% for a timed ratio; and never less
     *  than {@link #SLACK} (a small ratio's 15% is no room at all). */
    private static final Map<String, Integer> TOLERANCE_PERCENT = Map.of(
            "arrow.alloc_bytes_per_row", 10,
            "arrow.alloc_x100_per_answer_byte", 10,
            "arrow.first_byte_x100", 15,
            "arrow.run_ahead_x100", 10,
            "arrow.speed_x100", 15,
            "arrow.concurrent_x100", 15);

    private static final int SLACK = 2;

    /** The rows pinned at the plan's target rather than at a measurement (their measure depends on the platform's
     *  socket buffers): held to the target, never told to move toward a better measurement. */
    private static final List<String> PLATFORM_BOUND = List.of("arrow.first_byte_x100", "arrow.run_ahead_x100");

    /** The rows a shared runner's clock decides: gated only where the pins were taken, Linux on x86_64. */
    private static final List<String> TIMED = List.of("arrow.speed_x100", "arrow.concurrent_x100");

    /** The relation's rows. A constant, not a switch: a harness property is a switch by another road (the one-edition
     *  finish line's L1, SystemOneEditionFinishLineTest); a measurement at another size edits this line. */
    static final int ROWS = 1_000_000;

    private static Path dir;
    private static Path database;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("arrow-scorecard");
        database = dir.resolve("bench.duckdb");
        generate(database, ROWS);
        model = Bench.model(database);
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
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

    @Test
    void scorecard() throws Exception {
        Map<String, Long> card = new LinkedHashMap<>();
        String body = Bench.request(model);

        long[] allocation = allocation(body, Counting::new);
        card.put("arrow.alloc_bytes_per_row", allocation[0] / ROWS);
        card.put("arrow.alloc_x100_per_answer_byte", allocation[0] * 100 / allocation[1]);

        // the same answer: over HTTP, byte for byte the answer of the same run in process
        Counting inProcess = new Counting();
        Bench.inProcess(body, dir, inProcess);
        Http.Response one = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
        assertEquals(200, one.status(), one.status() + ": " + one.text());
        card.put("arrow.same_answer", one.complete() && one.length() == inProcess.count
                && one.crc() == inProcess.crc.getValue() ? 1L : 0L);

        // the first byte's share of one request's time (the median of five)
        long[] share = new long[5];
        long[] http = new long[5];
        for (int i = 0; i < share.length; i++) {
            Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
            share[i] = r.firstByteNanos() * 100 / r.lastByteNanos();
            http[i] = r.lastByteNanos();
        }
        card.put("arrow.first_byte_x100", median(share));

        // the reference: the raw JDBC read of the same rows, a getter per cell (the median of five)
        long[] raw = new long[5];
        for (int i = 0; i < raw.length; i++) {
            raw[i] = rawRead(database);
        }
        card.put("arrow.speed_x100", median(http) * 100 / median(raw));

        // four requests at once, against four single requests
        long single = median(http);
        long t0 = System.nanoTime();
        List<Thread> clients = new ArrayList<>();
        long[] statuses = new long[4];
        for (int i = 0; i < 4; i++) {
            int k = i;
            clients.add(Thread.ofPlatform().start(() -> {
                try {
                    statuses[k] = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null).status();
                } catch (IOException e) {
                    statuses[k] = -1;
                }
            }));
        }
        for (Thread t : clients) {
            t.join();
        }
        long together = System.nanoTime() - t0;
        for (long s : statuses) {
            assertEquals(200, s, "a concurrent request's status");
        }
        card.put("arrow.concurrent_x100", together * 100 / (4 * single));

        // a slow reader: how much of the request's work the server has done while a client that read 1 MB waits
        long start = Bench.allocatedByOthers();
        long[] ahead = {-1};
        Http.post(server.getPort(), "/api/lite/v1/query/run", body, read -> {
            if (ahead[0] < 0 && read >= 1 << 20) {
                // the server writes until the socket's buffers are full, then waits on the client: let it get there
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ahead[0] = Bench.allocatedByOthers() - start;
            }
        });
        long whole = Bench.allocatedByOthers() - start;
        card.put("arrow.run_ahead_x100", ahead[0] * 100 / whole);

        report(card);
    }

    /**
     * THE CARD BITES: an answer copied eight more times on its way out (a sink that copies each write eight times,
     * where the JIT cannot drop the copies) moves the allocation row past its pin's limit. Not one copy: today one copy
     * is about 100 of the row's 2,573 per answer byte, inside its 10% tolerance (the per-cell work dominates the row);
     * once that work goes (P2) one copy is the row's whole size, and this plant drops to one. Eight, not five: five
     * cleared the limit by 9.5% (the P0 audit's SHOULD-FIX 2, 2026-12-07), eight by about 19%.
     */
    @Test
    void theCardBitesAPlantedCopy() throws Exception {
        String row = "arrow.alloc_x100_per_answer_byte";
        Integer pin = PINS.get(row);
        long[] planted = allocation(Bench.request(model), () -> new Copying(8));
        long measured = planted[0] * 100 / planted[1];
        long limit = limit(row, pin);
        System.out.println("[scorecard] planted: eight more copies of the answer -> " + row + " = " + measured
                + " (pin " + pin + ", limit " + limit + ")");
        assertTrue(measured > limit, "a planted eight copies of the answer stay inside the card's limit (" + measured
                + " <= " + limit + "): the allocation row does not see copies");
    }

    /** The most a row may measure before it fails: its pin, and its tolerance or {@link #SLACK}, the larger. */
    private static long limit(String row, int pin) {
        return pin + Math.max((long) pin * TOLERANCE_PERCENT.get(row) / 100, SLACK);
    }

    /** The heap the route allocates on this thread for one answer, the median of three after two warm-up calls, and
     *  the answer's length: {@code [allocated, answer bytes]}. */
    private static long[] allocation(String body, java.util.function.Supplier<Counting> sinks) throws IOException {
        // warm the route, so the counts are the steady state's, not the first call's class loading
        for (int i = 0; i < 2; i++) {
            Bench.inProcess(body, dir, sinks.get());
        }
        long[] allocated = new long[3];
        long answerBytes = 0;
        for (int i = 0; i < allocated.length; i++) {
            Counting sink = sinks.get();
            long before = Bench.allocatedHere();
            Bench.inProcess(body, dir, sink);
            allocated[i] = Bench.allocatedHere() - before;
            answerBytes = sink.count;
        }
        return new long[] {median(allocated), answerBytes};
    }

    /** A counting sink that copies each write {@code copies} times, each copy kept where the JIT cannot drop it. */
    private static final class Copying extends Counting {
        private final int copies;
        private volatile byte[] last = new byte[0];

        Copying(int copies) {
            this.copies = copies;
        }

        @Override
        public void write(byte[] b, int off, int len) {
            for (int i = 0; i < copies; i++) {
                last = java.util.Arrays.copyOfRange(b, off, off + len);
            }
            super.write(b, off, len);
        }
    }

    /** The card printed, written as the test's output, and held to its pins. */
    private static void report(Map<String, Long> card) throws IOException {
        boolean timedGated = "Linux".equals(System.getProperty("os.name"))
                && "amd64".equals(System.getProperty("os.arch"));
        StringBuilder table = new StringBuilder("| Row | Measured | Pin | Gate | Target |\n|---|---|---|---|---|\n");
        List<String> failures = new ArrayList<>();
        List<String> moves = new ArrayList<>();
        for (Map.Entry<String, Long> e : card.entrySet()) {
            String row = e.getKey();
            long measured = e.getValue();
            Integer pin = PINS.get(row);
            String gate;
            if (row.equals("arrow.same_answer")) {
                gate = "must be 1";
                if (measured != 1) {
                    failures.add(row + ": the answer over HTTP is not the in-process run's, byte for byte");
                }
            } else if (pin == null) {
                gate = "reported";
            } else if (TIMED.contains(row) && !timedGated) {
                gate = "reported (timed: gated on Linux x86_64)";
            } else {
                long limit = limit(row, pin);
                gate = "<= " + limit;
                if (measured > limit) {
                    failures.add(row + ": " + measured + " is worse than its pin " + pin + " (limit " + limit
                            + "): the build diverges from the outcome '" + TARGETS.get(row) + "'");
                } else if (measured * 100 < pin * 85L && !PLATFORM_BOUND.contains(row)) {
                    moves.add(row + ": " + measured + " is more than 15% better than its pin " + pin
                            + ": move the pin, with a dated line");
                }
            }
            table.append("| ").append(row).append(" | ").append(measured).append(" | ")
                    .append(pin == null ? "-" : pin.toString()).append(" | ").append(gate).append(" | ")
                    .append(TARGETS.getOrDefault(row, "")).append(" |\n");
        }
        System.out.println("[scorecard] rows=" + ROWS + " os=" + System.getProperty("os.name") + "/"
                + System.getProperty("os.arch") + "\n" + table);
        moves.forEach(m -> System.out.println("[scorecard] " + m));
        String out = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (out != null) {
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("rows", ROWS);
            json.put("card", card);
            json.put("pins", PINS);
            Files.writeString(Path.of(out, "arrow-scorecard.json"), Json.toCompact(json));
            Files.writeString(Path.of(out, "arrow-scorecard.md"), table.toString());
        }
        assertTrue(failures.isEmpty(), "the Arrow scorecard diverges from its pins:\n" + String.join("\n", failures)
                + "\n" + table);
    }

    /** The bench relation of {@code rows} rows, in a DuckDB file (the seam benchmark's shape, GATES 2026-11-01). */
    static void generate(Path database, long rows) throws Exception {
        try (Connection c = com.legend.testbackend.TestBackends.platformFile(database);
                Statement s = c.createStatement()) {
            s.execute("CREATE TABLE BENCH AS SELECT CAST(i AS BIGINT) AS ID, 'name' || CAST(i AS VARCHAR) AS NAME,"
                    + " CAST(CAST(i AS DECIMAL(18,2)) / 7 AS DECIMAL(18,2)) AS AMOUNT,"
                    + " TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i % 86400) SECOND AS TS,"
                    + " CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS BUCKET"
                    + " FROM range(" + rows + ") t(i)");
        }
    }

    /** The raw JDBC read of the bench rows in the query's order, a getter per cell: its time in nanoseconds. */
    private static long rawRead(Path database) throws Exception {
        long t0 = System.nanoTime();
        long n = 0;
        try (Connection c = com.legend.testbackend.TestBackends.platformFile(database);
                Statement s = c.createStatement();
                ResultSet r = s.executeQuery("SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH ORDER BY ID")) {
            while (r.next()) {
                r.getLong(1);
                r.getString(2);
                r.getBigDecimal(3);
                r.getObject(4, java.time.LocalDateTime.class);
                r.getInt(5);
                n++;
            }
        }
        if (n != ROWS) {
            throw new IllegalStateException("the raw read drained " + n + " rows of " + ROWS);
        }
        return System.nanoTime() - t0;
    }

    private static long median(long[] values) {
        long[] sorted = values.clone();
        java.util.Arrays.sort(sorted);
        return sorted[sorted.length / 2];
    }

    /** A sink that counts and checksums what is written to it, and keeps nothing. */
    static class Counting extends OutputStream {
        long count;
        final java.util.zip.CRC32 crc = new java.util.zip.CRC32();

        @Override
        public void write(int b) {
            count++;
            crc.update(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            count += len;
            crc.update(b, off, len);
        }
    }

    /** The card's model, request and in-process call, shared with {@link ArrowScorecardHeapTest}. */
    static final class Bench {

        private Bench() {
        }

        /** The bench relation's model, its DuckDB file at {@code database}. */
        static String model(Path database) {
            return """
                    Class bench::Row { id: Integer[1]; name: String[1]; amount: Decimal[1]; ts: DateTime[1]; bucket: Integer[0..1]; }
                    ###Relational
                    Database bench::DB ( Table BENCH (ID BIGINT PRIMARY KEY, NAME VARCHAR(64), AMOUNT DECIMAL(18,2), TS TIMESTAMP, BUCKET INTEGER) )
                    ###Mapping
                    Mapping bench::M
                    (
                      *bench::Row: Relational
                      {
                        ~primaryKey ([bench::DB] BENCH.ID)
                        ~mainTable [bench::DB] BENCH
                        id: [bench::DB] BENCH.ID,
                        name: [bench::DB] BENCH.NAME,
                        amount: [bench::DB] BENCH.AMOUNT,
                        ts: [bench::DB] BENCH.TS,
                        bucket: [bench::DB] BENCH.BUCKET
                      }
                    )
                    ###Connection
                    RelationalDatabaseConnection bench::Conn { store: bench::DB; type: DuckDB; specification: DuckDB { path: '%s'; }; auth: Test; }
                    ###Runtime
                    Runtime bench::RT { mappings: [ bench::M ]; connections: [ bench::DB: [ db: bench::Conn ] ]; }
                    """.formatted(database.toString().replace("\\", "/"));
        }

        /** {@code query/run}'s request for every bench row in Arrow, in id order. */
        static String request(String model) {
            Map<String, Object> request = new LinkedHashMap<>();
            request.put("model", model);
            request.put("query", Json.parse(com.legend.door.Parse.lambdaJson("|bench::Row.all()->project(~[id: r|$r.id,"
                    + " name: r|$r.name, amount: r|$r.amount, ts: r|$r.ts, bucket: r|$r.bucket])->sort(~id->ascending())"
                    + "->from(bench::M, bench::RT)", false)));
            request.put("runtime", "bench::RT");
            request.put("format", "arrow");
            return Json.toCompact(request);
        }

        /** The route the server runs, called on this thread, its streamed answer written to {@code sink} as the run
         *  makes it (the server's own response holds the first 64 KiB, then passes each write on). */
        static void inProcess(String body, Path sources, OutputStream sink) throws IOException {
            LiteV1Api.Response response = new LiteV1Api.Response() {
                @Override
                public OutputStream open(String contentType, Map<String, String> headers) {
                    return sink;
                }
            };
            LiteV1Api.Answer a = LiteV1Api.route(LiteV1Planning.API + "query/run", body,
                    ConnectionResolver.liteRunner(sources.toString()), LiteV1Api.Models.COMPILED, response);
            if (a.status() != 200) {
                throw new IllegalStateException("query/run answered " + a.status() + ": " + a.json());
            }
        }

        /** The heap this thread has allocated so far, in bytes. */
        static long allocatedHere() {
            return ((com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean())
                    .getCurrentThreadAllocatedBytes();
        }

        /** The heap every thread but this one has allocated so far, in bytes (the server's, while this thread is its
         *  only client). */
        static long allocatedByOthers() {
            com.sun.management.ThreadMXBean threads =
                    (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
            return threads.getTotalThreadAllocatedBytes() - threads.getCurrentThreadAllocatedBytes();
        }
    }
}
