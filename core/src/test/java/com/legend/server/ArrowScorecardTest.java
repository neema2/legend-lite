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
 * a card, and held to its pin ({@link #PINS}).
 *
 * <p>TWO CARDS, BY HOW THEY REPEAT (the owner's ruling, 2026-12-09, on the pull request of P0: "Gate PRs on the
 * measures that repeat; move the timing measures to the nightly", because "first byte measured up to 11% against its
 * 12% gate on Linux, so as a PR gate it would turn unrelated PRs red"). This class is the PR's card
 * ({@code //core:arrow_scorecard_test} in the {@code perf} lane, {@code //gates:perf}): the two allocation rows (and
 * their JSON twins since #171's step 1, 2026-12-11), the same answer, and the planted copies that show the card bites
 * (Arrow's, and JSON's since the serving path's step 5, 2026-12-12);
 * with {@link ArrowScorecardHeapTest}'s capped heap, every PR gates on them. The four timing rows ({@link #TIMED}) are {@link ArrowScorecardTimingTest}'s
 * ({@code //core:arrow_scorecard_timing_test}), which the nightly runs on Linux x86_64 and no per-push PR shard does
 * (a PR labelled {@code run-heavy} runs the nightly's extra lanes, that card among them). Both cards are held to the
 * one {@link #PINS} here; a row with no pin is reported, not gated (speed, since 2026-12-12).
 *
 * <p>Wall-clock time on a shared runner moves by tens of percent from run to run, so a gated number is an exact
 * count, a ratio of two numbers taken in the same request, or a ratio against a reference measured in the same job.
 * The rows:
 * <ul>
 *   <li>{@code arrow.alloc_bytes_per_row}: heap bytes the answer allocates per row, the route called on the test's
 *       own thread (the whole run is on one thread: PLAN_AND_RESULT Q4), so nothing else's allocation is counted.</li>
 *   <li>{@code arrow.alloc_x100_per_answer_byte}: the same bytes per byte of the answer, times 100 (the copies).</li>
 *   <li>{@code arrow.first_byte_x100} (timing): in one large request over HTTP, the time to the answer's first byte
 *       as a share of the time to its last, times 100 (about 100 while the answer is held whole; small once it
 *       streams).</li>
 *   <li>{@code arrow.run_ahead_x100} (timing): back pressure. A client reads 1 MB of the answer and waits; the share of
 *       the request's whole allocation the server has made by then, times 100 (about 100 while the answer is made whole
 *       before its first byte; small once the server waits on the client). Counted, not read off the heap: the JDK
 *       copies a held answer into a direct buffer before it writes it, and whether the heap copy is still live then
 *       depends on the JIT (measured 2026-12-07: a heap reading of the held answer was 52 MB in four runs of eight, 0
 *       in the other four).</li>
 *   <li>{@code arrow.speed_x100} (timing): one HTTP request's time over the raw JDBC read of the same rows in the same
 *       job, times 100. Reported, not gated, since 2026-12-12 ({@link #PINS}).</li>
 *   <li>{@code arrow.concurrent_x100} (timing): four requests at once, their time over four single requests', times 100
 *       (100 while the server answers one request at a time).</li>
 *   <li>{@code arrow.same_answer}: the answer over HTTP is byte for byte the answer of the same run in process.</li>
 *   <li>{@code json.alloc_bytes_per_row} and {@code json.alloc_x100_per_answer_byte}: the two allocation rows for the
 *       same query's answer in JSON, lite's typed rows (#171's step 1, 2026-12-11, the owner's ruling of 2026-12-09 on
 *       #165: one streaming mode for every answer, JSON's written as the run makes it as Arrow's is). legend-engine's
 *       {@code execute} in JSON has no row of its own here.</li>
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
     * THE PINS (each lower is better; a ratio in hundredths), both cards'. A row absent here is reported, not gated.
     * The pinned timing rows ({@link #TIMED}) are gated on Linux x86_64 alone, by the nightly ({@link
     * ArrowScorecardTimingTest}).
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
            // the contributor; merged as built, the owner on P0's pull request, 2026-12-11: "The four proposals and
            // the `run-heavy` behaviour merge as built"). Four runs of the perf lane on the fork's CI (runs
            // 47917731930, 47937202072, 47937206364, 47937212028): speed 191, 169, 189, 172; concurrent 48, 50, 44, 50.
            // Gated on Linux x86_64 alone, by the nightly (TIMED; ArrowScorecardTimingTest).
            // SPEED UNPINNED 2026-12-12 (pinned 191, gated at 219, until then): arrow.speed_x100 is reported, not
            // gated, until the nightly has about two weeks of its own runs to pin it from. The audit of P0's pull
            // request (#165, must-fix 1, 2026-12-11) ran the timing card 32 times on Linux x86_64, 4 cores: 190 to
            // 221 in four runs beside other work (one over 219), 160 to 230 in eight with no other job running (two
            // over, 225 and 230), 172 to 207 in twenty that evening (none over, fourteen above 191). Those were a
            // 4-core container's runs; on GitHub's runner, which judges, speed read 165 to 193 in eight runs (the
            // fork's four and this repository's first four), never over. A wall-clock ratio whose limit a quiet
            // machine crosses twice in eight can turn the nightly, or a run-heavy PR, red for no change (CI retries
            // a failed test once, so one crossing reads as flaky and two as red).
            // The owner's word, in that audit's record on #165 (2026-12-11): "report `arrow.speed_x100` without
            // gating until the nightly has about two weeks of history, then pin it from that history". The other
            // three timing rows held in all 32 runs and stay gated; on GitHub's runner concurrency read 50 to 56
            // against its limit of 57 (the runs: docs/gates/log/,
            // 2026-12-12-the-arrow-scorecard-s-speed-row-reported-not-gated.md).
            "arrow.concurrent_x100", 50,
            // + 2026-12-12 (#171's step 1 as the serving path's step 5, docs/designs/2026-12-11-serving-path.md:
            // query/run's JSON answer streamed, result.TypedRowsWriter): the JSON answer's two allocation rows, pinned
            // at the value that repeats, as the Arrow rows are: 1525 and 2179 in three runs of this card on macOS arm64
            // at the offer's commit, the same in two of three on #259 (whose first run read 1573 and 2248, the worst,
            // and pinned there until the owner's-eye review of 2026-12-12). The answer built whole before the change
            // measured about 21% more a byte (the spike's R3, docs/records/json-stream-spike-2026-12-11/README.md); a
            // planted eight copies reads 2981 (theJsonRowBitesAPlantedCopy). PROPOSED, awaiting the owner's word
            "json.alloc_bytes_per_row", 1525,
            "json.alloc_x100_per_answer_byte", 2179);

    /** The plan's targets, printed beside each row (not gated: a target becomes the pin once a phase meets it). */
    static final Map<String, String> TARGETS = Map.of(
            "arrow.alloc_bytes_per_row", "P2: near 0 (no Java object per cell)",
            "arrow.alloc_x100_per_answer_byte", "P0: 100 or less (one copy); P6: near 0",
            "arrow.first_byte_x100", "P0: 10 or less (the answer streams)",
            "arrow.run_ahead_x100", "P0: 25 or less (the server waits on its client)",
            "arrow.speed_x100", "P2: lite's ADBC pull as the reference, 130 or less",
            "arrow.concurrent_x100", "P0: 60 or less (requests overlap)",
            "arrow.same_answer", "always yes",
            "json.alloc_bytes_per_row", "#171 step 1: no tree of the answer (streamed: the batch is the unit)",
            "json.alloc_x100_per_answer_byte", "#171 step 1: no copy of the whole answer");

    /** How much worse than its pin a row may be: 10% for an allocation count, 15% for a timed ratio; and never less
     *  than {@link #SLACK} (a small ratio's 15% is no room at all). A pinned row's alone: speed's went with its pin
     *  (2026-12-12, {@link #PINS}) and returns with it: a pin restored without its entry here fails in {@code limit}
     *  only where the card gates (the nightly's timing card on Linux x86_64), on no PR's own lanes. */
    private static final Map<String, Integer> TOLERANCE_PERCENT = Map.of(
            "arrow.alloc_bytes_per_row", 10,
            "arrow.alloc_x100_per_answer_byte", 10,
            "arrow.first_byte_x100", 15,
            "arrow.run_ahead_x100", 10,
            "arrow.concurrent_x100", 15,
            // + 2026-12-11 (#171's step 1): the JSON answer's allocation rows, an allocation count's 10% as Arrow's
            "json.alloc_bytes_per_row", 10,
            "json.alloc_x100_per_answer_byte", 10);

    private static final int SLACK = 2;

    /** The rows pinned at the plan's target rather than at a measurement (their measure depends on the platform's
     *  socket buffers): held to the target, never told to move toward a better measurement. */
    private static final List<String> PLATFORM_BOUND = List.of("arrow.first_byte_x100", "arrow.run_ahead_x100");

    /** THE TIMING ROWS: {@link ArrowScorecardTimingTest}'s card, which the nightly runs, gated on Linux x86_64
     *  alone. A row added here leaves every PR's card. */
    static final List<String> TIMED = List.of(
            // moved here 2026-12-10 from every PR's card, where they were gated on every platform, by the owner's
            // ruling of 2026-12-09 on P0's pull request (its item 2: "First byte, run-ahead, speed and concurrency move
            // to a target of their own that the nightly runs, gated on Linux x86_64, and that PR shards don't"; first
            // byte measured 9-11 on Linux x86_64 against its gate of 12); their pins unchanged
            "arrow.first_byte_x100",
            "arrow.run_ahead_x100",
            // gated on Linux x86_64 alone since 2026-12-07 (a shared runner's clock decides them), by the nightly since
            // the same ruling of 2026-12-09 (speed is measured and reported there, with no pin to gate it: PINS)
            "arrow.speed_x100",
            "arrow.concurrent_x100");

    /** The relation's rows. A constant, not a switch: a harness property is a switch by another road (the one-edition
     *  finish line's L1, SystemOneEditionFinishLineTest); a measurement at another size edits this line. */
    static final int ROWS = 1_000_000;

    private static Path dir;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("arrow-scorecard");
        Path database = dir.resolve("bench.duckdb");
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
        // the same query's answer in JSON (#171's step 1), measured the same way
        long[] json = allocation(Bench.request(model, "json"), Counting::new);
        card.put("json.alloc_bytes_per_row", json[0] / ROWS);
        card.put("json.alloc_x100_per_answer_byte", json[0] * 100 / json[1]);

        // the same answer: over HTTP, byte for byte the answer of the same run in process
        Counting inProcess = new Counting();
        Bench.inProcess(body, dir, inProcess);
        Http.Response one = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
        assertEquals(200, one.status(), one.status() + ": " + one.text());
        card.put("arrow.same_answer", one.complete() && one.length() == inProcess.count
                && one.crc() == inProcess.crc.getValue() ? 1L : 0L);

        assertEquals(new java.util.TreeSet<>(rowsOfThisCard()), new java.util.TreeSet<>(card.keySet()),
                "the PR's card measures every pinned row but the timing rows, and the same answer");
        report("arrow-scorecard", card);
    }

    /** The PR card's rows: every pinned row but {@link #TIMED}, and the same answer. */
    private static List<String> rowsOfThisCard() {
        List<String> rows = new ArrayList<>(PINS.keySet());
        rows.removeAll(TIMED);
        rows.add("arrow.same_answer");
        return rows;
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

    /**
     * THE JSON ROW BITES TOO (the serving path's step 5, 2026-12-12; the owner's-eye review of #259 found no planted copy
     * for JSON): the same query's JSON answer copied eight more times on its way out, as the Arrow row's plant, moves
     * the JSON allocation row past its pin's limit.
     */
    @Test
    void theJsonRowBitesAPlantedCopy() throws Exception {
        String row = "json.alloc_x100_per_answer_byte";
        Integer pin = PINS.get(row);
        long[] planted = allocation(Bench.request(model, "json"), () -> new Copying(8));
        long measured = planted[0] * 100 / planted[1];
        long limit = limit(row, pin);
        System.out.println("[scorecard] planted: eight more copies of the JSON answer -> " + row + " = " + measured
                + " (pin " + pin + ", limit " + limit + ")");
        assertTrue(measured > limit, "a planted eight copies of the JSON answer stay inside the card's limit ("
                + measured + " <= " + limit + "): the JSON allocation row does not see copies");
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
    static final class Copying extends Counting {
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

    /** The card printed, written as the test's output ({@code name}.json and .md), and held to its pins: a timing row
     *  ({@link #TIMED}) on Linux x86_64 alone. */
    static void report(String name, Map<String, Long> card) throws IOException {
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
                gate = "reported (a timing row: gated on Linux x86_64, by the nightly)";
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
            Files.writeString(Path.of(out, name + ".json"), Json.toCompact(json));
            Files.writeString(Path.of(out, name + ".md"), table.toString());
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

    static long median(long[] values) {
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

    /** The card's model, request and in-process call, shared with {@link ArrowScorecardTimingTest} and
     *  {@link ArrowScorecardHeapTest}. */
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
            return request(model, "arrow");
        }

        /** {@code query/run}'s request for every bench row in {@code format} ({@code arrow} or {@code json}), in id
         *  order. */
        static String request(String model, String format) {
            Map<String, Object> request = new LinkedHashMap<>();
            request.put("model", model);
            request.put("query", Json.parse(com.legend.door.Parse.lambdaJson("|bench::Row.all()->project(~[id: r|$r.id,"
                    + " name: r|$r.name, amount: r|$r.amount, ts: r|$r.ts, bucket: r|$r.bucket])->sort(~id->ascending())"
                    + "->from(bench::M, bench::RT)", false)));
            request.put("runtime", "bench::RT");
            request.put("format", format);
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
