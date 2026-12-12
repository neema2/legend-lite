// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE SERVER'S ROUTES WITH NO SOCKET (the serving path's step 0, docs/designs/2026-12-11-serving-path.md; PROPOSED by
 * the contributor as an offer). The routes speak core's contract ({@link Exchange}), so a route is called with a
 * request record and answers into memory ({@link MemoryExchange}). The step's proof is here too: each route answers the
 * same status, headers and body bytes with no socket as the started server sends over one, and frames it the same way
 * (no body; a whole body, its length stated; a body streamed, chunked).
 */
final class ServerRoutesTest {

    /** The bench relation's rows: enough that lite's JSON and Arrow answers are past the server's held bytes. */
    private static final int ROWS = 3_000;
    private static final String LOOPBACK_ORIGIN = "http://localhost:3000";
    /** A run's id and the like, each run's own: masked where an answer carries one. */
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    private static Path dir;
    private static String model;
    private static LegendHttpServer.Router router;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("server-routes");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        model = ArrowScorecardTest.Bench.model(database);
        Path store = Files.createDirectories(dir.resolve("store"));
        router = router(store, LegendHttpServer.LITE);
        server = new LegendHttpServer(0, InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK, store,
                dir.toString(), LegendHttpServer.LITE);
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
    @DisplayName("a route answers with no socket: its status, headers and body, and how it was framed")
    void aRouteAnswersWithNoSocket() throws IOException {
        MemoryExchange.Response health = MemoryExchange.call(router, "GET", "/health", Map.of(), "");
        assertEquals(200, health.status());
        assertEquals("{\"status\":\"ok\"}", health.text());
        assertEquals("application/json", health.header("content-type"), "a header's name read in any case");
        assertEquals(MemoryExchange.Framing.WHOLE, health.framing());
        assertTrue(health.ended());
        assertNull(health.header("Access-Control-Allow-Origin"), "no Origin sent, no CORS answer");

        MemoryExchange.Response preflight = MemoryExchange.call(router, "OPTIONS", "/api/lite/v1/query/run",
                Map.of("origin", LOOPBACK_ORIGIN), "");
        assertEquals(204, preflight.status());
        assertEquals(MemoryExchange.Framing.EMPTY, preflight.framing());
        assertEquals(LOOPBACK_ORIGIN, preflight.header("Access-Control-Allow-Origin"),
                "the Origin header read in any case");

        MemoryExchange.Response refused = MemoryExchange.call(router, "GET", "/health",
                Map.of("Origin", "https://elsewhere.example"), "");
        assertEquals(403, refused.status(), "a refused origin never reaches a route");
        assertTrue(refused.text().contains("origin not allowed"), refused.text());

        assertEquals(404, MemoryExchange.call(router, "GET", "/nothing", Map.of(), "").status());
        assertEquals(405, MemoryExchange.call(router, "GET", "/lsp", Map.of(), "").status());
        assertEquals(200, MemoryExchange.call(router, "GET", "/healthz", Map.of(), "").status(),
                "a route answers every path it is a plain prefix of, as the JDK server's contexts did");
        assertEquals(400, MemoryExchange.call(router, "GET", "/api%2Flite/v1/user", Map.of(), "").status(),
                "routes are matched by the decoded path, as the JDK server's contexts were");
    }

    @Test
    @DisplayName("lite's run answers into memory as over the socket: Arrow and JSON past the held bytes streamed (JSON"
            + " since the serving path's step 5), an HTTP/1.0 client's answer held whole")
    void litesRunWithNoSocket() throws IOException {
        MemoryExchange.Response json = MemoryExchange.call(router, "POST", "/api/lite/v1/query/run", Map.of(),
                run("json"));
        assertEquals(200, json.status(), json.text());
        assertEquals(MemoryExchange.Framing.STREAMED, json.framing(), "lite's JSON written as the run makes it");
        assertTrue(json.ended());
        assertTrue(json.body().length > LegendHttpServer.Streamed.HELD, "past the held bytes: " + json.body().length);
        MemoryExchange.Response jsonWhole = MemoryExchange.call(router, "POST", "/api/lite/v1/query/run", Map.of(),
                run("json"), "HTTP/1.0");
        assertEquals(MemoryExchange.Framing.WHOLE, jsonWhole.framing(), "HTTP/1.0 has no chunked body");
        assertArrayEquals(json.body(), jsonWhole.body(), "the same answer, framed otherwise");

        MemoryExchange.Response arrow = MemoryExchange.call(router, "POST", "/api/lite/v1/query/run", Map.of(),
                run("arrow"));
        assertEquals(200, arrow.status(), arrow.text());
        assertEquals(MemoryExchange.Framing.STREAMED, arrow.framing());
        assertTrue(arrow.ended(), "a streamed answer the run finished is ended");
        assertTrue(arrow.body().length > LegendHttpServer.Streamed.HELD, "past the held bytes: " + arrow.body().length);

        MemoryExchange.Response whole = MemoryExchange.call(router, "POST", "/api/lite/v1/query/run", Map.of(),
                run("arrow"), "HTTP/1.0");
        assertEquals(MemoryExchange.Framing.WHOLE, whole.framing(), "HTTP/1.0 has no chunked body");
        assertArrayEquals(arrow.body(), whole.body(), "the same answer, framed otherwise");
    }

    @Test
    @DisplayName("each route answers the same status, headers and bytes with no socket as the server sends, framed the"
            + " same way")
    void eachRouteAnswersTheSameWithAndWithoutASocket() throws IOException {
        int compared = 0;
        for (Request r : List.of(
                Request.get("/health", null),
                Request.get("/health", LOOPBACK_ORIGIN),
                Request.get("/health", "https://elsewhere.example"),
                Request.get("/healthz", null),
                Request.get("/nothing", null),
                Request.get("/lsp", null),
                Request.get("/api/lite/v1/user", null),
                Request.get("/api/lite/v1/queries/nope", null),
                Request.get("/api/lite/v1/queries/a%2F..%2Fb", null),
                Request.get("/api/lite/v1/query/run", null),
                new Request("OPTIONS", "/api/lite/v1/query/run", LOOPBACK_ORIGIN, "", "HTTP/1.1"),
                new Request("OPTIONS", "/x", LOOPBACK_ORIGIN, "", "HTTP/1.1"),
                Request.post("/lsp", "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}"),
                Request.post("/lsp", "{\"jsonrpc\":\"2.0\",\"method\":\"initialized\",\"params\":{}}"),
                Request.post("/engine/diagram", "{\"code\":\"Class a::B { x: Integer[1]; }\"}"),
                Request.post("/engine/diagram", "{}"),
                Request.post("/api/lite/v1/user", ""),
                Request.post("/api/lite/v1/query/run", run("json")),
                Request.post("/api/lite/v1/query/run", run("arrow")),
                new Request("POST", "/api/lite/v1/query/run", null, run("arrow"), "HTTP/1.0"),
                Request.post("/api/lite/v1/query/run", run("json").replace("r|$r.bucket", "r|$r.nope")))) {
            assertAlike(r, router, server.getPort());
            compared++;
        }
        assertEquals(21, compared);
    }

    @Test
    @DisplayName("a route added twice refuses the server's start, as the JDK server refused a context added twice")
    void aRouteIsAddedOnce() {
        LegendHttpServer.Mount twice = context -> List.of(new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return "/health";
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) {
                throw new AssertionError("never called");
            }
        });
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> router(null, twice));
        assertTrue(e.getMessage().contains("/health"), e.getMessage());
    }

    /** The routes of a server of these settings, made as the server makes them, with no socket. */
    static LegendHttpServer.Router router(@com.legend.base.Nullable Path store, LegendHttpServer.Mount mount) {
        return new LegendHttpServer.Router(LegendHttpServer.Origins.LOOPBACK, store, dir.toString(), mount,
                ConnectionResolver.liteRunner(dir.toString()), new WriteStall(WriteStall.DEFAULT));
    }

    /** {@code query/run}'s request for every bench row in {@code format}, in id order. */
    private static String run(String format) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("model", model);
        request.put("query", Json.parse(com.legend.door.Parse.lambdaJson("|bench::Row.all()->project(~[id: r|$r.id,"
                + " name: r|$r.name, amount: r|$r.amount, ts: r|$r.ts, bucket: r|$r.bucket])->sort(~id->ascending())"
                + "->from(bench::M, bench::RT)", false)));
        request.put("runtime", "bench::RT");
        request.put("format", format);
        return Json.toCompact(request);
    }

    /** One request, as both sides send it. {@code origin}: the Origin header, or null for none. */
    record Request(String method, String target, @com.legend.base.Nullable String origin, String body, String version) {
        static Request get(String target, @com.legend.base.Nullable String origin) {
            return new Request("GET", target, origin, "", "HTTP/1.1");
        }

        static Request post(String target, String body) {
            return new Request("POST", target, null, body, "HTTP/1.1");
        }
    }

    /**
     * {@code r} answered by {@code route} with no socket and by the server on {@code port} over one: the same status,
     * the same headers (but the transport's own: Date, and the framing's), the same body bytes, each run's id masked,
     * and the same framing -- no body; a whole body, its length stated; a streamed body, chunked. A whole body of no
     * bytes the JDK server sends as an empty chunked body ({@code LegendHttpServer.JdkTransport}), and a 204's body it
     * never sends.
     */
    static void assertAlike(Request r, Exchange.Route route, int port) throws IOException {
        Map<String, String> headers = new LinkedHashMap<>();
        if (r.origin() != null) {
            headers.put("Origin", r.origin());
        }
        MemoryExchange.Response memory = MemoryExchange.call(route, r.method(), r.target(), headers, r.body(),
                r.version());
        Raw socket = Raw.send(port, r);
        String what = r.method() + " " + r.target() + " " + r.version();
        assertEquals(memory.status(), socket.status(), what);
        assertEquals(masked(memory.body()), masked(socket.body()), what + ": the same body");
        Map<String, String> expected = new java.util.TreeMap<>();
        memory.headers().forEach((k, v) -> expected.put(k.toLowerCase(Locale.ROOT), String.join(",", v)));
        Map<String, String> sent = new java.util.TreeMap<>(socket.headers());
        sent.remove("date");
        String length = sent.remove("content-length");
        String encoding = sent.remove("transfer-encoding");
        expected.replaceAll((k, v) -> UUID.matcher(v).replaceAll("<id>"));
        sent.replaceAll((k, v) -> UUID.matcher(v).replaceAll("<id>"));
        assertEquals(expected, sent, what + ": the same headers");
        switch (memory.framing()) {
            case EMPTY -> {
                // the JDK states a length of 0 for no body, but for a 204, whose length is never sent
                assertEquals(memory.status() == 204 ? null : "0", length, what);
                assertNull(encoding, what);
                assertEquals(0, socket.body().length, what);
            }
            case WHOLE -> {
                if (memory.body().length == 0) {
                    // the JDK's quirk: no body (a 204) or an empty chunked one, never a length of 0
                    assertTrue(memory.status() == 204 ? encoding == null : "chunked".equals(encoding), what);
                } else {
                    assertEquals(String.valueOf(memory.body().length), length, what + ": its length stated");
                    assertNull(encoding, what);
                }
            }
            case STREAMED -> {
                assertEquals("chunked", encoding, what + ": streamed");
                assertNull(length, what);
            }
        }
        assertTrue(memory.ended(), what + ": ended");
        assertTrue(socket.complete(), what + ": whole");
        assertFalse(socket.body().length == 0 && memory.body().length != 0, what);
    }

    private static String masked(byte[] body) {
        return UUID.matcher(new String(body, StandardCharsets.ISO_8859_1)).replaceAll("<id>");
    }

    /** One answer read whole from a socket: its status, headers (names in lower case), body and whether it ended. */
    record Raw(int status, Map<String, String> headers, byte[] body, boolean complete) {

        static Raw send(int port, Request r) throws IOException {
            byte[] payload = r.body().getBytes(StandardCharsets.UTF_8);
            try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
                socket.setSoTimeout(60_000);
                OutputStream out = socket.getOutputStream();
                out.write((r.method() + " " + r.target() + " " + r.version() + "\r\nHost: 127.0.0.1\r\n"
                        + (r.origin() == null ? "" : "Origin: " + r.origin() + "\r\n")
                        + (r.method().equals("POST") ? "Content-Type: application/json\r\nContent-Length: "
                                + payload.length + "\r\n" : "")
                        + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                out.write(payload);
                out.flush();
                InputStream in = new BufferedInputStream(socket.getInputStream());
                int status = Integer.parseInt(line(in).split(" ")[1]);
                Map<String, String> headers = new LinkedHashMap<>();
                for (String h = line(in); !h.isEmpty(); h = line(in)) {
                    int colon = h.indexOf(':');
                    headers.merge(h.substring(0, colon).trim().toLowerCase(Locale.ROOT), h.substring(colon + 1).trim(),
                            (a, b) -> a + "," + b);
                }
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                boolean complete;
                if ("chunked".equalsIgnoreCase(headers.get("transfer-encoding"))) {
                    complete = false;
                    for (int size = chunk(in); ; size = chunk(in)) {
                        if (size == 0) {
                            line(in);
                            complete = true;
                            break;
                        }
                        body.write(in.readNBytes(size));
                        line(in);
                    }
                } else if (headers.containsKey("content-length")) {
                    int length = Integer.parseInt(headers.get("content-length"));
                    body.write(in.readNBytes(length));
                    complete = body.size() == length;
                } else {
                    body.write(in.readAllBytes());
                    complete = true;
                }
                return new Raw(status, headers, body.toByteArray(), complete);
            }
        }

        /** A chunk's size, its line read. */
        private static int chunk(InputStream in) throws IOException {
            return Integer.parseInt(line(in).trim(), 16);
        }

        private static String line(InputStream in) throws IOException {
            StringBuilder b = new StringBuilder();
            for (int c = in.read(); c != '\n'; c = in.read()) {
                if (c < 0) {
                    throw new IOException("the answer ended inside a line: " + b);
                }
                if (c != '\r') {
                    b.append((char) c);
                }
            }
            return b.toString();
        }
    }
}
