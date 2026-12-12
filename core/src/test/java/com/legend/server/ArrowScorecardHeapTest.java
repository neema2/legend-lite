// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE ARROW SCORECARD'S CAPPED HEAP (docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 3, the row "memory bounded by a
 * batch", which this test proves for the Java heap alone; the serving path's plan, section 7, row 6: the native memory a
 * driver holds is step 4's): {@code query/run}'s Arrow answer of {@link #ROWS} rows (10,000,000: about 552 MB of answer, twice the heap)
 * asked of the server over a socket, in a JVM whose heap is 256 MB ({@code //core:arrow_scorecard_heap_test}), the
 * client keeping nothing. While the server holds an answer whole it runs out of memory; once the answer streams, the
 * server holds about a batch and passes. Through the server, not the route alone: a hold in the server's response
 * would be invisible to the route (the P0 audit's SHOULD-FIX 4d, 2026-12-07; until then 4,000,000 rows through the
 * route in process).
 *
 * <p>{@link #PASSES} is the row's pin: what the card expects today. The test fails when the outcome differs from it,
 * either way -- a row that starts passing is a pin to move (with a dated line), a row that stops is a regression.
 *
 * <p>THE JSON ANSWER'S TWIN ({@link #theJsonAnswerFitsTheCappedHeap}; #171's step 1, 2026-12-11, the owner's ruling of
 * 2026-12-09 on #165: one streaming mode for every answer): the same query's answer in JSON, lite's typed rows, in the
 * same heap. It passed from its first run (the spike's R4, docs/records/json-stream-spike-2026-12-11/README.md: before
 * the change the JSON answer, built whole, ran out of memory in this heap), so it is gated as it stands, with no pin of
 * its own (PROPOSED, awaiting the owner's word: the task asked for the allocation rows, not this one).
 *
 * <p>legend-engine's JSON answer in the same heap is the edge's test beside this one, in the same target
 * ({@code EngineJsonHeapTest}, the edge's tests library; the serving path's step 5).
 */
@Tag("perf")
final class ArrowScorecardHeapTest {

    /** Whether the capped heap holds the answer. False while the server held each answer whole (main's e515db55f5,
     *  2026-12-07: out of memory before the answer's first byte, 4,000,000 rows through the route); true since P0's
     *  streamed answer (2026-12-07). */
    static final boolean PASSES = true;

    /** The answer's rows: a constant, not a switch (as {@link ArrowScorecardTest#ROWS}). */
    private static final int ROWS = 10_000_000;

    private static Path dir;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("arrow-scorecard-heap");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        model = ArrowScorecardTest.Bench.model(database);
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, dir.toString());
        server.start();
    }

    @AfterAll
    static void tearDown() throws java.io.IOException {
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
    void theAnswerFitsTheCappedHeap() {
        String why = asked(ArrowScorecardTest.Bench.request(model));
        boolean passed = why.startsWith("whole");
        System.out.println("[scorecard] arrow.capped_heap_passes=" + passed + " (pin " + PASSES + "): " + ROWS
                + " rows, " + why);
        assertEquals(PASSES, passed, passed
                ? "the capped heap holds the answer now: move the pin PASSES to true, with a dated line (" + why + ")"
                : "the capped heap no longer holds the answer: " + why);
    }

    @Test
    void theJsonAnswerFitsTheCappedHeap() {
        String why = asked(ArrowScorecardTest.Bench.request(model, "json"));
        boolean passed = why.startsWith("whole");
        System.out.println("[scorecard] json.capped_heap_passes=" + passed + ": " + ROWS + " rows, " + why);
        assertTrue(passed, "the capped heap no longer holds the JSON answer: " + why);
    }

    /** {@code body} asked of lite's {@code query/run}: {@link #asked(int, String, String)}. */
    private static String asked(String body) {
        return asked(server.getPort(), "/api/lite/v1/query/run", body);
    }

    /** {@code body} asked of the server on {@code port} at {@code path} over a socket, the client keeping nothing: what
     *  came back, "whole" first where the answer was. */
    static String asked(int port, String path, String body) {
        try {
            // a server that runs out of memory may leave the socket open with nothing more to send: the read waits two
            // minutes at most
            Http.Response r = Http.post(port, path, body, null, "HTTP/1.1", 120_000);
            return (r.status() == 200 && r.complete() ? "whole" : "not whole") + ": status " + r.status() + ", "
                    + r.length() + " bytes, " + (r.complete() ? "complete" : "cut short") + ", in a "
                    + (Runtime.getRuntime().maxMemory() >> 20) + " MB heap";
        } catch (java.io.IOException e) {
            return "no whole answer: " + e;
        }
    }
}
