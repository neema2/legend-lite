// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE SERVER'S STREAMED RESPONSE ({@code LegendHttpServer.Streamed}; the Arrow data path's P0,
 * docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 4, 2026-12-07), over a real socket: a module mounted on the server
 * writes a body of a size it is asked, and fails where it is asked. A body that ends within the bytes the server holds
 * goes with its length; a longer one goes chunked as it is written; a failure while the body is held is answered as the
 * route's refusal; a failure after the body has started to go cuts it short, with no terminal chunk (the plan's
 * decision 4, accepted by the owner 2026-12-09; legend-engine's door keeps the cut, to match its format; an explicit
 * end-of-answer status on lite's own API comes later, #171). An HTTP/1.0 client's answer is held
 * whole (no chunked body there to cut). And the server answers requests at once, on its pool: two requests meet inside
 * a route.
 *
 * <p>LITE'S JSON ANSWER the same way (#171's step 1, 2026-12-11, the owner's ruling of 2026-12-09 on #165: one
 * streaming mode for every answer): {@code query/run}'s own function, its run scripted to tell rows and fail where it
 * is asked, answered over the socket byte for byte as the same route answers in process, its run's id in its header.
 */
final class StreamedResponseTest {

    private static LegendHttpServer server;

    /** {@code /test/stream?size=N[&fail]}: N bytes of a pattern, written in 1 KiB writes, then a refusal if asked. */
    private static final LegendHttpServer.Routes STREAM = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/stream";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) throws IOException {
            int size = Integer.parseInt(rawQuery.split("&")[0].substring("size=".length()));
            OutputStream out = response.open("application/octet-stream", Map.of("X-Test", "streamed"));
            byte[] chunk = new byte[1024];
            for (int at = 0; at < size; at += chunk.length) {
                for (int i = 0; i < chunk.length; i++) {
                    chunk[i] = (byte) (at + i);
                }
                out.write(chunk, 0, Math.min(chunk.length, size - at));
            }
            return rawQuery.endsWith("&fail")
                    ? LiteV1Api.refuse(LiteV1Api.Kind.DATA, "the run failed after " + size + " bytes")
                    : LiteV1Api.Answer.written();
        }
    };

    /** {@code /test/rows?rows=N[&fail]}: lite's {@code query/run} in JSON ({@link LiteV1Planning#queryRun}, the function
     *  the server's own route calls), its run scripted ({@link #scripted}). */
    private static final LegendHttpServer.Routes ROWS = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/rows";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            return LiteV1Planning.queryRun(RUN, scripted(rawQuery), LiteV1Api.Models.COMPILED, response);
        }
    };

    /** {@code query/run}'s request in JSON; the scripted run never reads its query. */
    private static final String RUN = "{\"model\":\"\",\"query\":" + com.legend.door.Parse.lambdaJson("|1", false)
            + ",\"runtime\":\"a::RT\",\"format\":\"json\"}";

    /** A run told by {@code rows=N[&fail|&unended]}: N rows of an Integer and a String, told to the route's receiver
     *  in batches of 256 as a run tells them, then a failure if asked, or a return with no end told
     *  ({@code &unended}: no run of the product's does that, {@code PlanRunner} ends its receiver). */
    private static LiteV1Planning.Runner scripted(String rawQuery) {
        int rows = Integer.parseInt(rawQuery.split("&")[0].substring("rows=".length()));
        boolean fail = rawQuery.endsWith("&fail");
        boolean unended = rawQuery.endsWith("&unended");
        return (query, runtime, values, output) -> {
            com.legend.executionplan.ExecutionPlan.Multiplicity one =
                    new com.legend.executionplan.ExecutionPlan.Multiplicity(1, 1);
            List<com.legend.executionplan.ExecutionPlan.Column> columns = List.of(
                    new com.legend.executionplan.ExecutionPlan.Column("id", "Integer", one, "BIGINT", null, null),
                    new com.legend.executionplan.ExecutionPlan.Column("name", "String", one, "VARCHAR", null, null));
            com.legend.result.Batcher b = new com.legend.result.Batcher(columns, output.writerFor(
                    com.legend.executionplan.ExecutionPlan.TdsResult.Shape.RELATION, java.util.UUID.randomUUID()), 256);
            b.start();
            for (long i = 0; i < rows; i++) {
                b.row(List.of(i, "name " + i));
            }
            if (fail) {
                throw new com.legend.error.NotImplementedException("the run failed after " + rows + " rows");
            }
            if (!unended) {
                b.end();
            }
        };
    }

    /** The JSON answer of {@code rows} rows as the route answers in process, held whole. */
    private static byte[] inProcess(int rows) {
        LiteV1Api.Buffered whole = new LiteV1Api.Buffered();
        LiteV1Api.Answer a = whole.answer(LiteV1Planning.queryRun(RUN, scripted("rows=" + rows),
                LiteV1Api.Models.COMPILED, whole));
        assertEquals(200, a.status(), a.json());
        assertNull(a.bytes(), "a JSON answer held whole is its text");
        return a.body();
    }

    private static Http.Response rows(int rows, boolean fail, String version) throws IOException {
        return rows(rows, fail ? "&fail" : "", version);
    }

    /** {@code /test/rows?rows=N} with {@code how} ({@code &fail}, {@code &unended} or nothing) as {@code version}. */
    private static Http.Response rows(int rows, String how, String version) throws IOException {
        return Http.post(server.getPort(), "/test/rows?rows=" + rows + how, "", null, version, 60_000);
    }

    /** {@code /test/text?size=N}: N characters written to the text body {@link LiteV1Api.Response#openText} hands out,
     *  never flushed by the route: the server's response flushes it before the body ends. */
    private static final LegendHttpServer.Routes TEXT = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/text";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) throws IOException {
            int size = Integer.parseInt(rawQuery.substring("size=".length()));
            java.io.Writer out = response.openText("text/plain", Map.of());
            for (int at = 0; at < size; at++) {
                out.write('a' + at % 26);
            }
            return LiteV1Api.Answer.written();
        }
    };

    /** The body's checksum. */
    private static long crc(byte[] body) {
        java.util.zip.CRC32 c = new java.util.zip.CRC32();
        c.update(body);
        return c.getValue();
    }

    /** Requests that meet: each waits, at most ten seconds, for the other to arrive. */
    private static final java.util.concurrent.CountDownLatch MEET = new java.util.concurrent.CountDownLatch(2);

    /** {@code /test/meet}: "met" when another request reached the route while this one waited, else "alone". */
    private static final LegendHttpServer.Routes MEETING = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/meet";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            MEET.countDown();
            try {
                return new LiteV1Api.Answer(200, MEET.await(10, java.util.concurrent.TimeUnit.SECONDS) ? "met" : "alone");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new LiteV1Api.Answer(500, "interrupted");
            }
        }
    };

    @BeforeAll
    static void start() throws IOException {
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, LegendHttpServer.NO_SOURCES, context -> List.of(STREAM, MEETING, ROWS, TEXT));
        server.start();
    }

    @AfterAll
    static void stop() {
        server.stop();
    }

    private static Http.Response get(int size, boolean fail) throws IOException {
        return Http.post(server.getPort(), "/test/stream?size=" + size + (fail ? "&fail" : ""), "", null);
    }

    /** The pattern's checksum over {@code size} bytes. */
    private static long crc(int size) {
        java.util.zip.CRC32 c = new java.util.zip.CRC32();
        for (int at = 0; at < size; at++) {
            c.update((byte) at);
        }
        return c.getValue();
    }

    @Test
    @DisplayName("a body that ends within the held bytes goes whole, its length stated, its headers with it")
    void aSmallBodyGoesWithItsLength() throws IOException {
        Http.Response r = get(10_000, false);
        assertEquals(200, r.status());
        assertEquals("10000", r.headers().get("content-length"));
        assertNull(r.headers().get("transfer-encoding"));
        assertEquals("streamed", r.headers().get("x-test"));
        assertEquals("application/octet-stream", r.headers().get("content-type"));
        assertTrue(r.complete());
        assertEquals(10_000, r.length());
        assertEquals(crc(10_000), r.crc());
    }

    @Test
    @DisplayName("a body past the held bytes goes chunked as it is written, whole, its terminal chunk sent")
    void aLargeBodyGoesChunked() throws IOException {
        int size = 5 * LegendHttpServer.Streamed.HELD + 123;
        Http.Response r = get(size, false);
        assertEquals(200, r.status());
        assertEquals("chunked", r.headers().get("transfer-encoding"));
        assertEquals("streamed", r.headers().get("x-test"));
        assertTrue(r.complete(), "the terminal chunk");
        assertEquals(size, r.length());
        assertEquals(crc(size), r.crc());
    }

    @Test
    @DisplayName("a failure while the body is held is answered as the route's refusal, none of the body sent")
    void aFailureWhileHeldIsTheRefusal() throws IOException {
        Http.Response r = get(10_000, true);
        assertEquals(422, r.status(), r.text());
        assertTrue(r.text().contains("the run failed after 10000 bytes"), r.text());
        assertNull(r.headers().get("x-test"), "the streamed body's headers never went");
    }

    @Test
    @DisplayName("a failure after the body has started to go cuts the answer short: no terminal chunk")
    void aFailureAfterTheBodyWentCutsItShort() throws IOException {
        int size = 3 * LegendHttpServer.Streamed.HELD;
        Http.Response r = get(size, true);
        assertEquals(200, r.status(), "the status went with the body's first bytes");
        assertEquals("chunked", r.headers().get("transfer-encoding"));
        assertFalse(r.complete(), "a cut answer has no terminal chunk");
        // and the server goes on serving
        assertTrue(get(100, false).complete());
    }

    @Test
    @DisplayName("an HTTP/1.0 client's answer is held whole: its length stated, and a failure past the held bytes still"
            + " the route's refusal (HTTP/1.0 has no chunked body, so a cut answer would read as whole)")
    void anHttp10AnswerIsHeldWhole() throws IOException {
        int size = 5 * LegendHttpServer.Streamed.HELD + 123;
        Http.Response whole = Http.post(server.getPort(), "/test/stream?size=" + size, "", null, "HTTP/1.0", 60_000);
        assertEquals(200, whole.status());
        assertEquals(String.valueOf(size), whole.headers().get("content-length"));
        assertNull(whole.headers().get("transfer-encoding"));
        assertEquals("streamed", whole.headers().get("x-test"));
        assertEquals(crc(size), whole.crc());
        Http.Response failed = Http.post(server.getPort(), "/test/stream?size=" + size + "&fail", "", null, "HTTP/1.0",
                60_000);
        assertEquals(422, failed.status(), failed.text());
        assertTrue(failed.text().contains("the run failed after " + size + " bytes"), failed.text());
    }

    @Test
    @DisplayName("the server answers two requests at once: each meets the other inside the route (on the one dispatcher"
            + " thread the second could not arrive while the first waited)")
    void twoRequestsMeet() throws Exception {
        String[] said = new String[2];
        Thread other = Thread.ofPlatform().start(() -> {
            try {
                said[1] = Http.post(server.getPort(), "/test/meet", "", null).text();
            } catch (IOException e) {
                said[1] = e.toString();
            }
        });
        said[0] = Http.post(server.getPort(), "/test/meet", "", null).text();
        other.join();
        assertEquals("met", said[0]);
        assertEquals("met", said[1]);
    }

    @Test
    @DisplayName("lite's JSON answer that ends within the held bytes goes whole, its length stated, its run's id in its"
            + " header, byte for byte the route's answer in process")
    void aSmallJsonAnswerGoesWithItsLength() throws IOException {
        byte[] expected = inProcess(10);
        Http.Response r = rows(10, false, "HTTP/1.1");
        assertEquals(200, r.status(), r.text());
        assertEquals(String.valueOf(expected.length), r.headers().get("content-length"));
        assertNull(r.headers().get("transfer-encoding"));
        assertEquals("application/json", r.headers().get("content-type"));
        java.util.UUID.fromString(r.headers().get(LiteV1Planning.EXECUTION_HEADER.toLowerCase(java.util.Locale.ROOT)));
        assertEquals(new String(expected, java.nio.charset.StandardCharsets.UTF_8), r.text());
    }

    @Test
    @DisplayName("lite's JSON answer past the held bytes goes chunked as the run makes it, whole, byte for byte the"
            + " route's answer in process")
    void aLargeJsonAnswerGoesChunked() throws IOException {
        byte[] expected = inProcess(20_000);
        assertTrue(expected.length > 3 * LegendHttpServer.Streamed.HELD, "past the held bytes: " + expected.length);
        Http.Response r = rows(20_000, false, "HTTP/1.1");
        assertEquals(200, r.status(), r.text());
        assertEquals("chunked", r.headers().get("transfer-encoding"));
        assertEquals("application/json", r.headers().get("content-type"));
        java.util.UUID.fromString(r.headers().get(LiteV1Planning.EXECUTION_HEADER.toLowerCase(java.util.Locale.ROOT)));
        assertTrue(r.complete(), "the terminal chunk");
        assertEquals(expected.length, r.length());
        assertEquals(crc(expected), r.crc());
    }

    @Test
    @DisplayName("lite's JSON run that fails while its answer is held is answered as its refusal, none of the rows sent;"
            + " one that fails after its first bytes went is cut short")
    void aFailedJsonRunIsItsRefusalWhileHeldAndCutAfter() throws IOException {
        Http.Response held = rows(10, true, "HTTP/1.1");
        assertEquals(400, held.status(), held.text());
        assertTrue(held.text().contains("the run failed after 10 rows"), held.text());
        assertNull(held.headers().get(LiteV1Planning.EXECUTION_HEADER.toLowerCase(java.util.Locale.ROOT)),
                "the streamed answer's headers never went");
        Http.Response cut = rows(20_000, true, "HTTP/1.1");
        assertEquals(200, cut.status(), "the status went with the answer's first bytes");
        assertEquals("chunked", cut.headers().get("transfer-encoding"));
        assertFalse(cut.complete(), "a cut answer has no terminal chunk");
        assertTrue(rows(10, false, "HTTP/1.1").complete(), "the server goes on serving");
    }

    @Test
    @DisplayName("an HTTP/1.0 client's JSON answer is held whole, byte for byte the route's in process, and a run that"
            + " fails past the held bytes is still its refusal")
    void anHttp10JsonAnswerIsHeldWhole() throws IOException {
        byte[] expected = inProcess(20_000);
        Http.Response whole = rows(20_000, false, "HTTP/1.0");
        assertEquals(200, whole.status(), whole.text());
        assertEquals(String.valueOf(expected.length), whole.headers().get("content-length"));
        assertNull(whole.headers().get("transfer-encoding"));
        assertEquals("application/json", whole.headers().get("content-type"));
        java.util.UUID.fromString(whole.headers().get(LiteV1Planning.EXECUTION_HEADER.toLowerCase(java.util.Locale.ROOT)));
        assertEquals(crc(expected), whole.crc());
        Http.Response failed = rows(20_000, true, "HTTP/1.0");
        assertEquals(400, failed.status(), failed.text());
        assertTrue(failed.text().contains("the run failed after 20000 rows"), failed.text());
    }

    @Test
    @DisplayName("a text body the route never flushed is flushed by the server before it ends: whole, its length stated"
            + " while held, chunked past the held bytes")
    void aTextBodyIsFlushedBeforeItEnds() throws IOException {
        for (int size : List.of(10, 3 * LegendHttpServer.Streamed.HELD + 7)) {
            Http.Response r = Http.post(server.getPort(), "/test/text?size=" + size, "", null);
            assertEquals(200, r.status());
            assertTrue(r.complete(), size + ": whole");
            assertEquals(size, r.length(), size + ": every character written");
            java.util.zip.CRC32 c = new java.util.zip.CRC32();
            for (int at = 0; at < size; at++) {
                c.update('a' + at % 26);
            }
            assertEquals(c.getValue(), r.crc(), String.valueOf(size));
            assertEquals(size < LegendHttpServer.Streamed.HELD ? String.valueOf(size) : null,
                    r.headers().get("content-length"), String.valueOf(size));
        }
    }

    @Test
    @DisplayName("lite's JSON run that returns without telling its answer's end is refused by name, in process, over"
            + " HTTP/1.0 and while held over HTTP/1.1, and cut short once its first bytes went, never a whole answer")
    void aJsonRunThatNeverEndsIsRefused() throws IOException {
        LiteV1Api.Buffered whole = new LiteV1Api.Buffered();
        LiteV1Api.Answer a = whole.answer(LiteV1Planning.queryRun(RUN, scripted("rows=10&unended"),
                LiteV1Api.Models.COMPILED, whole));
        assertEquals(500, a.status(), a.json());
        assertTrue(a.json().contains("the run ended without telling its answer's rows"), a.json());
        for (String version : List.of("HTTP/1.1", "HTTP/1.0")) {
            Http.Response held = rows(10, "&unended", version);
            assertEquals(500, held.status(), version + ": " + held.text());
            assertTrue(held.text().contains("the run ended without telling its answer's rows"), held.text());
        }
        Http.Response cut = rows(20_000, "&unended", "HTTP/1.1");
        assertEquals(200, cut.status(), "the status went with the answer's first bytes");
        assertFalse(cut.complete(), "a cut answer has no terminal chunk");
        Http.Response held = rows(20_000, "&unended", "HTTP/1.0");
        assertEquals(500, held.status(), "HTTP/1.0, past the held bytes: still its refusal: " + held.text());
    }
}
