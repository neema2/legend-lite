// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LEGEND-ENGINE'S JSON ANSWER IN THE CAPPED HEAP (the serving path's step 5, docs/designs/2026-12-11-serving-path.md:
 * "the capped-heap test passes for JSON", each door; PROPOSED by the contributor as an offer): {@code execute} in JSON
 * over the bench relation's 10,000,000 rows (about 870 MB of answer), asked of the server over a socket in the 256 MB
 * Java heap of {@code //core:arrow_scorecard_heap_test}, the client keeping nothing, as {@link ArrowScorecardHeapTest}
 * asks lite's answers. Added after the owner's-eye review of #259 (2026-12-12) found this door unguarded: nothing failed
 * if {@code execute} went back to building its answer whole. With it planted back to building it whole, the server ran
 * out of heap and this test failed (2026-12-12). Gated as it stands, with no pin of its own (PROPOSED, awaiting the
 * owner's word, as lite's JSON twin). The edge's test, as it mounts the edge's module; the heap is the Java heap alone.
 */
@Tag("perf")
final class EngineJsonHeapTest {

    /** The answer's rows: {@link ArrowScorecardHeapTest}'s. */
    private static final int ROWS = 10_000_000;

    private static final String QUERY = "|bench::Row.all()->project(~[id: r|$r.id, name: r|$r.name, amount: r|$r.amount,"
            + " ts: r|$r.ts, bucket: r|$r.bucket])->sort(~id->ascending())->from(bench::M, bench::RT)";

    private static Path dir;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("engine-json-heap");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        model = ArrowScorecardTest.Bench.model(database);
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, dir.toString(), com.legend.edge.EdgeServer.UPSTREAM);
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
    void legendEnginesJsonAnswerFitsTheCappedHeap() {
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("_type", "text");
        text.put("code", model);
        String body = "{\"clientVersion\":\"vX_X_X\",\"function\":"
                + com.legend.edge.PureV1Routes.grammarToJsonLambda(QUERY, false).json() + ",\"model\":"
                + Json.toCompact(text) + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        String why = ArrowScorecardHeapTest.asked(server.getPort(), "/api/pure/v1/execution/execute", body);
        boolean passed = why.startsWith("whole");
        System.out.println("[scorecard] json.engine_capped_heap_passes=" + passed + ": " + ROWS + " rows, " + why);
        assertTrue(passed, "the capped heap no longer holds legend-engine's JSON answer: " + why);
    }
}
