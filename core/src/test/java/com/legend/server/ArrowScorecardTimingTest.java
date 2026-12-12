// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE ARROW SCORECARD'S TIMING ROWS ({@link ArrowScorecardTest#TIMED}: first byte, run-ahead, speed and concurrency),
 * a card of their own that the nightly runs on Linux x86_64 ({@code //core:arrow_scorecard_timing_test}, in
 * {@code //gates:nightly_reports}) and no per-push PR shard does; a PR labelled {@code run-heavy} runs the nightly's
 * extra lanes, and this card with them (the owner's ruling, 2026-12-09, on P0's pull request: "Gate PRs on the
 * measures that repeat; move the timing measures to the nightly", because "first byte measured up to 11% against its
 * 12% gate on Linux, so as a PR gate it would turn unrelated PRs red"). The rows, their pins, tolerances and slack are
 * {@link ArrowScorecardTest}'s; each pinned row is gated on Linux x86_64 alone, and printed, not gated, anywhere
 * else. Speed has no pin since 2026-12-12 ({@link ArrowScorecardTest#PINS}): it is measured and printed here, and
 * gated nowhere, until the nightly's own runs pin it. Nor has concurrency, since the same day: the ratio reads the
 * machine's cores (the serving path's baseline), so it is measured and printed, and that requests overlap at all is
 * asked without a clock on every PR ({@code ServerOverlapTest}). Measured alone ({@code exclusive}): a shard runs more
 * than one test at once.
 *
 * <p>Measured as the one card measured them, after the same warm-up. Until the split, JUnit's default order (by the
 * methods' names' hashes) ran the planted copies first, then the allocation rows and the same answer, all in the same
 * JVM: five in-process runs with a sink that copies each write eight times, six with a counting sink, and one request
 * over HTTP. The timing rows' pins were taken after them, so this card runs those first and keeps nothing of them.
 */
@Tag("perf")
final class ArrowScorecardTimingTest {

    private static Path dir;
    private static Path database;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("arrow-scorecard-timing");
        database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ArrowScorecardTest.ROWS);
        model = ArrowScorecardTest.Bench.model(database);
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
        String body = ArrowScorecardTest.Bench.request(model);

        // the warm-up: what ran before the timing rows while the card was one, its numbers kept nowhere -- the planted
        // copies' two warm-up runs and three measured ones; the allocation rows' two and three; the same answer's
        // in-process run and its request over HTTP
        for (int i = 0; i < 5; i++) {
            ArrowScorecardTest.Bench.inProcess(body, dir, new ArrowScorecardTest.Copying(8));
        }
        for (int i = 0; i < 6; i++) {
            ArrowScorecardTest.Bench.inProcess(body, dir, new ArrowScorecardTest.Counting());
        }
        Http.Response warm = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
        assertEquals(200, warm.status(), warm.status() + ": " + warm.text());

        // the first byte's share of one request's time (the median of five)
        long[] share = new long[5];
        long[] http = new long[5];
        for (int i = 0; i < share.length; i++) {
            Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null);
            share[i] = r.firstByteNanos() * 100 / r.lastByteNanos();
            http[i] = r.lastByteNanos();
        }
        card.put("arrow.first_byte_x100", ArrowScorecardTest.median(share));

        // the reference: the raw JDBC read of the same rows, a getter per cell (the median of five)
        long[] raw = new long[5];
        for (int i = 0; i < raw.length; i++) {
            raw[i] = rawRead(database);
        }
        card.put("arrow.speed_x100", ArrowScorecardTest.median(http) * 100 / ArrowScorecardTest.median(raw));

        // four requests at once, against four single requests
        long single = ArrowScorecardTest.median(http);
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
        long start = ArrowScorecardTest.Bench.allocatedByOthers();
        long[] ahead = {-1};
        Http.post(server.getPort(), "/api/lite/v1/query/run", body, read -> {
            if (ahead[0] < 0 && read >= 1 << 20) {
                // the server writes until the socket's buffers are full, then waits on the client: let it get there
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ahead[0] = ArrowScorecardTest.Bench.allocatedByOthers() - start;
            }
        });
        long whole = ArrowScorecardTest.Bench.allocatedByOthers() - start;
        card.put("arrow.run_ahead_x100", ahead[0] * 100 / whole);

        assertEquals(new TreeSet<>(ArrowScorecardTest.TIMED), new TreeSet<>(card.keySet()),
                "the timing card measures every timing row and no other");
        ArrowScorecardTest.report("arrow-scorecard-timing", card);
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
        if (n != ArrowScorecardTest.ROWS) {
            throw new IllegalStateException("the raw read drained " + n + " rows of " + ArrowScorecardTest.ROWS);
        }
        return System.nanoTime() - t0;
    }
}
