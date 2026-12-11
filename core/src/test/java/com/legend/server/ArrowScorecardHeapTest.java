// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE ARROW SCORECARD'S CAPPED HEAP (docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 3, the row "memory bounded by a
 * batch"): {@code query/run}'s Arrow answer of {@link #ROWS} rows (10,000,000: about 552 MB of answer, twice the heap)
 * asked of the server over a socket, in a JVM whose heap is 256 MB ({@code //core:arrow_scorecard_heap_test}), the
 * client keeping nothing. While the server holds an answer whole it runs out of memory; once the answer streams, the
 * server holds about a batch and passes. Through the server, not the route alone: a hold in the server's response
 * would be invisible to the route (the P0 audit's SHOULD-FIX 4d, 2026-12-07; until then 4,000,000 rows through the
 * route in process).
 *
 * <p>{@link #PASSES} is the row's pin: what the card expects today. The test fails when the outcome differs from it,
 * either way -- a row that starts passing is a pin to move (with a dated line), a row that stops is a regression.
 */
@Tag("perf")
final class ArrowScorecardHeapTest {

    /** Whether the capped heap holds the answer. False while the server held each answer whole (main's e515db55f5,
     *  2026-12-07: out of memory before the answer's first byte, 4,000,000 rows through the route); true since P0's
     *  streamed answer (2026-12-07). */
    static final boolean PASSES = true;

    /** The answer's rows: a constant, not a switch (as {@link ArrowScorecardTest#ROWS}). */
    private static final int ROWS = 10_000_000;

    @Test
    void theAnswerFitsTheCappedHeap() throws Exception {
        Path dir = Files.createTempDirectory("arrow-scorecard-heap");
        LegendHttpServer server = null;
        try {
            Path database = dir.resolve("bench.duckdb");
            ArrowScorecardTest.generate(database, ROWS);
            String body = ArrowScorecardTest.Bench.request(ArrowScorecardTest.Bench.model(database));
            server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(),
                    LegendHttpServer.Origins.LOOPBACK, null, dir.toString());
            server.start();
            boolean passed;
            String why;
            try {
                // a server that runs out of memory may leave the socket open with nothing more to send: the read waits
                // two minutes at most
                Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null, "HTTP/1.1", 120_000);
                passed = r.status() == 200 && r.complete();
                why = "status " + r.status() + ", " + r.length() + " bytes, " + (r.complete() ? "whole" : "cut short")
                        + ", in a " + (Runtime.getRuntime().maxMemory() >> 20) + " MB heap";
            } catch (java.io.IOException e) {
                passed = false;
                why = "no whole answer: " + e;
            }
            System.out.println("[scorecard] arrow.capped_heap_passes=" + passed + " (pin " + PASSES + "): " + ROWS
                    + " rows, " + why);
            assertEquals(PASSES, passed, passed
                    ? "the capped heap holds the answer now: move the pin PASSES to true, with a dated line (" + why + ")"
                    : "the capped heap no longer holds the answer: " + why);
        } finally {
            if (server != null) {
                server.stop();
            }
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }
}
