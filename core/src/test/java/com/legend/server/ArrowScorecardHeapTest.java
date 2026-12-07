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
 * batch"): {@code query/run}'s Arrow answer of {@link #ROWS} rows (4,000,000: about 221 MB of answer)
 * written through the route the server runs, on this thread, in a JVM whose heap is 256 MB ({@code
 * //core:arrow_scorecard_heap_test}). While the route holds the answer whole it runs out of memory; once the answer
 * streams it is bounded by a batch and passes.
 *
 * <p>{@link #PASSES} is the row's pin: what the card expects today. The test fails when the outcome differs from it,
 * either way -- a row that starts passing is a pin to move (with a dated line), a row that stops is a regression.
 */
@Tag("perf")
final class ArrowScorecardHeapTest {

    /** Whether the capped heap holds the answer. False while the server held each answer whole (main's e515db55f5,
     *  2026-12-07: out of memory before the answer's first byte); true since P0's streamed answer (2026-12-07: the
     *  answer of 4,000,000 rows, 220,796,888 bytes, written in a 256 MB heap). */
    static final boolean PASSES = true;

    /** The answer's rows: a constant, not a switch (as {@link ArrowScorecardTest#ROWS}). */
    private static final int ROWS = 4_000_000;

    @Test
    void theAnswerFitsTheCappedHeap() throws Exception {
        Path dir = Files.createTempDirectory("arrow-scorecard-heap");
        try {
            Path database = dir.resolve("bench.duckdb");
            ArrowScorecardTest.generate(database, ROWS);
            String body = ArrowScorecardTest.Bench.request(ArrowScorecardTest.Bench.model(database));
            ArrowScorecardTest.Counting sink = new ArrowScorecardTest.Counting();
            boolean passed;
            String why;
            try {
                ArrowScorecardTest.Bench.inProcess(body, dir, sink);
                passed = true;
                why = "the answer of " + ROWS + " rows (" + sink.count + " bytes) was written in a "
                        + (Runtime.getRuntime().maxMemory() >> 20) + " MB heap";
            } catch (OutOfMemoryError e) {
                passed = false;
                why = "out of memory after " + sink.count + " bytes of the answer of " + ROWS + " rows, in a "
                        + (Runtime.getRuntime().maxMemory() >> 20) + " MB heap";
            }
            System.out.println("[scorecard] arrow.capped_heap_passes=" + passed + " (pin " + PASSES + "): " + why);
            assertEquals(PASSES, passed, passed
                    ? "the capped heap holds the answer now: move the pin PASSES to true, with a dated line (" + why + ")"
                    : "the capped heap no longer holds the answer: " + why);
        } finally {
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }
}
