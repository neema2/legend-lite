// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * BOTH DOORS' JSON ANSWERS, STREAMED OVER HTTP (#171's step 1, 2026-12-11, the owner's ruling of 2026-12-09 on #165:
 * one streaming mode for every answer): lite's {@code query/run} and legend-engine's {@code execute}, each in JSON over
 * a generated DuckDB relation larger than the server holds, asked of the shipped server over a socket. Over HTTP/1.1
 * each goes chunked as the run makes it, whole; over HTTP/1.0 each is held whole with its length. Either way the body
 * is the one the same route answers in process, held whole ({@link LiteV1Api.Buffered}): byte for byte for lite's,
 * and for legend-engine's byte for byte with each run's id masked (the id is each run's own, in the answer's activity;
 * the whole body read and compared since the owner's-eye review of #259, 2026-12-12: until then its length and head). The spike that measured the change first: docs/records/json-stream-spike-2026-12-11/README.md.
 */
final class StreamedJsonTest {

    /** The relation's rows: enough that each door's answer is past the server's held bytes. */
    private static final int ROWS = 3_000;

    private static final String QUERY = "|bench::Row.all()->project(~[id: r|$r.id, name: r|$r.name, amount: r|$r.amount,"
            + " ts: r|$r.ts, bucket: r|$r.bucket])->sort(~id->ascending())->from(bench::M, bench::RT)";

    private static Path dir;
    private static String model;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("streamed-json");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        model = ArrowScorecardTest.Bench.model(database);
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, dir.toString(), com.legend.edge.EdgeServer.UPSTREAM);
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
    @DisplayName("lite's query/run in JSON: chunked over HTTP/1.1, held whole over HTTP/1.0, byte for byte the route's"
            + " answer in process, its run's id in its header")
    void litesJsonAnswer() throws IOException {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("model", model);
        request.put("query", Json.parse(com.legend.door.Parse.lambdaJson(QUERY, false)));
        request.put("runtime", "bench::RT");
        request.put("format", "json");
        String body = Json.toCompact(request);
        LiteV1Api.Buffered held = new LiteV1Api.Buffered();
        LiteV1Api.Answer whole = held.answer(LiteV1Api.route(LiteV1Planning.API + "query/run", body,
                ConnectionResolver.liteRunner(dir.toString()), LiteV1Api.Models.COMPILED, held));
        assertEquals(200, whole.status(), whole.json());
        assertNull(whole.bytes(), "a JSON answer held whole is its text");
        assertTrue(whole.json().startsWith("{\"shape\":\"RELATION\",\"columns\":[{\"name\":\"id\""), whole.json());
        byte[] expected = whole.body();
        assertTrue(expected.length > 2 * LegendHttpServer.Streamed.HELD, "past the held bytes: " + expected.length);
        for (String version : List.of("HTTP/1.1", "HTTP/1.0")) {
            Http.Response r = Http.post(server.getPort(), "/api/lite/v1/query/run", body, null, version, 60_000);
            assertEquals(200, r.status(), version + ": " + r.text());
            assertFraming(version, expected.length, r);
            java.util.UUID.fromString(r.headers().get(LiteV1Planning.EXECUTION_HEADER.toLowerCase(Locale.ROOT)));
            assertEquals(expected.length, r.length(), version);
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            crc.update(expected);
            assertEquals(crc.getValue(), r.crc(), version + ": the body is the route's answer in process");
        }
    }

    @Test
    @DisplayName("legend-engine's execute in JSON: chunked over HTTP/1.1, held whole over HTTP/1.0, the route's answer"
            + " in process but for the run's id")
    void legendEnginesJsonAnswer() throws IOException {
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("_type", "text");
        text.put("code", model);
        String body = "{\"clientVersion\":\"vX_X_X\",\"function\":"
                + com.legend.edge.PureV1Routes.grammarToJsonLambda(QUERY, false).json() + ",\"model\":"
                + Json.toCompact(text) + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer whole = com.legend.edge.PureV1Routes.execute(body,
                com.legend.edge.EdgeServer.runner(dir.toString()), LiteV1Api.Models.COMPILED);
        assertEquals(200, whole.status(), whole.json());
        assertNull(whole.bytes(), "a JSON answer held whole is its text");
        byte[] expected = whole.body();
        assertTrue(expected.length > 2 * LegendHttpServer.Streamed.HELD, "past the held bytes: " + expected.length);
        String masked = ids(new String(expected, StandardCharsets.UTF_8));
        for (String version : List.of("HTTP/1.1", "HTTP/1.0")) {
            Http.Response r = Http.post(server.getPort(), "/api/pure/v1/execution/execute", body, null, version,
                    60_000);
            assertEquals(200, r.status(), version + ": " + r.text());
            assertFraming(version, expected.length, r);
            assertEquals(expected.length, r.length(), version);
            assertTrue(r.text().contains("executionTraceID"), r.text());
            // the whole body, read again whole, compared with the run's id masked
            ServerRoutesTest.Raw raw = ServerRoutesTest.Raw.send(server.getPort(), new ServerRoutesTest.Request("POST",
                    "/api/pure/v1/execution/execute", null, body, version));
            assertTrue(raw.complete(), version);
            assertEquals(masked, ids(new String(raw.body(), StandardCharsets.UTF_8)),
                    version + ": the body is the route's answer in process, the run's id masked");
        }
    }

    /** Chunked over HTTP/1.1, whole and complete; held whole with its length over HTTP/1.0; JSON either way. */
    private static void assertFraming(String version, long length, Http.Response r) {
        assertEquals("application/json", r.headers().get("content-type"), version);
        assertTrue(r.complete(), version + ": whole");
        if (version.equals("HTTP/1.1")) {
            assertEquals("chunked", r.headers().get("transfer-encoding"), version);
        } else {
            assertEquals(String.valueOf(length), r.headers().get("content-length"), version);
            assertNull(r.headers().get("transfer-encoding"), version);
        }
    }

    /** {@code text} with every UUID masked. */
    private static String ids(String text) {
        return text.replaceAll("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<id>");
    }
}
