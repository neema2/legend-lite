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
        server = Served.on(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, LegendHttpServer.NO_SOURCES,
                context -> new LegendHttpServer.Mounted(List.of(STREAM, MEETING), List.of()));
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
}
