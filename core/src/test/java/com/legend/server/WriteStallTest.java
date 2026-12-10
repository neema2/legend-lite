// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A STREAMED ANSWER WHOSE CLIENT STOPS READING IS CUT ({@link WriteStall}; decision 10 of
 * docs/ARROW_DATA_PATH_PLAN_2026_12_06.md, accepted by the owner 2026-12-09; the
 * owner's review of the pull request, 2026-12-07: "a client that stops reading holds that project's database
 * indefinitely"), over a real socket, the limit a second here. A module mounted on the server stands for a run on
 * a kept database: it holds a lock while it writes its answer, as a run holds its kept database ({@code exec.Sessions}),
 * and lets it go when its write fails, as a run does. A client that stops reading is cut, the lock let go and taken by
 * the next request, the cut answer ending with no terminal chunk (decision 4); a client that reads slowly, but reads,
 * is not cut. That a run on a kept database lets it go when its answer's write fails is
 * {@code LiteV1PlanningTest.aFailedStreamLetsItsKeptDatabaseGo}'s (the session and the catalog's turn are the run's
 * try-with-resources, {@code exec.ProductRun}); a kept database's answer large enough to fill a socket's buffers
 * (Linux's loopback autotunes to 4 MB) is not built here.
 */
final class WriteStallTest {

    private static final Duration LIMIT = Duration.ofSeconds(1);

    /** The database a run holds while its answer is written. */
    private static final ReentrantLock DATABASE = new ReentrantLock();

    /** How the endless answer's write ended. */
    private static final CompletableFuture<String> ENDED = new CompletableFuture<>();

    private static LegendHttpServer server;

    /** {@code /test/endless}: the database held, and written until a write fails. */
    private static final LegendHttpServer.Routes ENDLESS = route("/test/endless", Long.MAX_VALUE);

    /** {@code /test/sized}: the database held, and 8 MB written. */
    private static final LegendHttpServer.Routes SIZED = route("/test/sized", 8L << 20);

    private static LegendHttpServer.Routes route(String prefix, long size) {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return prefix;
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                    LiteV1Api.Response response) throws IOException {
                try {
                    if (!DATABASE.tryLock(5, TimeUnit.SECONDS)) {
                        return new LiteV1Api.Answer(503, "the database is busy");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new LiteV1Api.Answer(500, "interrupted");
                }
                try {
                    OutputStream out = response.open("application/octet-stream", Map.of());
                    byte[] piece = new byte[16 * 1024];
                    for (long sent = 0; sent < size; sent += piece.length) {
                        out.write(piece, 0, (int) Math.min(piece.length, size - sent));
                    }
                    return LiteV1Api.Answer.written();
                } catch (IOException e) {
                    if (size == Long.MAX_VALUE) {
                        ENDED.complete(e.getMessage() + "; interrupted after: " + Thread.currentThread().isInterrupted());
                    }
                    throw e;
                } finally {
                    DATABASE.unlock();
                }
            }
        };
    }

    @BeforeAll
    static void start() throws IOException {
        server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                null, LegendHttpServer.NO_SOURCES, context -> List.of(ENDLESS, SIZED), LIMIT);
        server.start();
    }

    @AfterAll
    static void stop() {
        server.stop();
    }

    /** A client whose socket holds little, so a server writing to one that does not read blocks soon. */
    private static Socket client(String path) throws IOException {
        Socket s = new Socket();
        s.setReceiveBufferSize(4096);
        s.connect(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), server.getPort()));
        s.getOutputStream().write(("POST " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n"
                + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        return s;
    }

    /** Whether {@code bytes} end with a chunked body's terminal chunk. */
    private static boolean terminated(byte[] bytes) {
        String tail = new String(bytes, Math.max(0, bytes.length - 5), Math.min(5, bytes.length),
                StandardCharsets.ISO_8859_1);
        return tail.equals("0\r\n\r\n");
    }

    @Test
    @DisplayName("a client that stops reading is cut: its database let go and taken by the next request, no terminal chunk")
    void aClientThatStopsReadingIsCut() throws Exception {
        try (Socket stalled = client("/test/endless")) {
            InputStream in = stalled.getInputStream();
            byte[] some = new byte[256 * 1024];
            int read = 0;
            while (read < some.length) {
                int n = in.read(some, read, some.length - read);
                assertTrue(n > 0, "the answer started");
                read += n;
            }
            // the client reads no more: the server's write blocks, and is cut after the limit
            String ended = ENDED.get(15, TimeUnit.SECONDS);
            assertTrue(ended.contains("the client accepted no bytes for 1000 ms"), ended);
            assertTrue(ended.endsWith("interrupted after: false"), "the interrupt is the write's alone: " + ended);

            // the database is the next request's
            Http.Response next = Http.post(server.getPort(), "/test/sized", "", null);
            assertEquals(200, next.status(), next.text());
            assertTrue(next.complete());
            assertEquals(8L << 20, next.length());

            // the cut answer: the connection closed, with no terminal chunk
            stalled.setSoTimeout(10_000);
            ByteArrayOutputStream rest = new ByteArrayOutputStream();
            byte[] buf = new byte[64 * 1024];
            try {
                for (int n; (n = in.read(buf)) >= 0; ) {
                    rest.write(buf, 0, n);
                }
            } catch (SocketTimeoutException e) {
                throw new AssertionError("the cut answer's connection was left open", e);
            } catch (IOException reset) {
                // a reset is a close too
            }
            assertFalse(terminated(rest.toByteArray()), "a cut answer never reads as whole");
        }
    }

    @Test
    @DisplayName("--write-stall: 20 s unless named; a value that is no whole number of seconds from 1 to 29"
            + " refused by name")
    void theLimitIsASetting() {
        assertEquals(Duration.ofSeconds(20), WriteStall.of(null));
        assertEquals(Duration.ofSeconds(7), WriteStall.of("7"));
        assertEquals(Duration.ofSeconds(29), WriteStall.of(" 29 "));
        assertEquals(Duration.ofSeconds(5), WriteStall.of("+5"));
        new WriteStall(WriteStall.of("29")).stop();
        var notANumber = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> WriteStall.of("soon"));
        assertTrue(notANumber.getMessage().contains("--write-stall takes a whole number of seconds, not soon"),
                notANumber.getMessage());
        // the owner's review of P0's pull request, 2026-12-09, item 3: "refuse values of 30 s or more", and a huge
        // value by name, which overflowed Duration.toNanos() with an ArithmeticException until then
        for (String refused : List.of("0", "-5", "30", "+30", "31", "86400", String.valueOf(Long.MAX_VALUE),
                "99999999999999999999", "-99999999999999999999")) {
            var e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new WriteStall(WriteStall.of(refused)), refused);
            assertTrue(e.getMessage().startsWith("--write-stall must be more than 0 and less than 30 seconds"),
                    e.getMessage());
            assertTrue(e.getMessage().endsWith("not " + refused), e.getMessage());
        }
        // and a limit given as a duration (the server's constructor), however large
        for (Duration refused : List.of(Duration.ZERO, Duration.ofSeconds(30), Duration.ofSeconds(Long.MAX_VALUE),
                Duration.ofSeconds(-1))) {
            var e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new WriteStall(refused), refused.toString());
            assertTrue(e.getMessage().startsWith("--write-stall must be more than 0 and less than 30 seconds"),
                    e.getMessage());
        }
        assertTrue(LegendHttpServer.USAGE.contains("--write-stall SECONDS"), LegendHttpServer.USAGE);
        assertTrue(LegendHttpServer.USAGE.contains("less than " + WriteStall.CEILING.getSeconds()),
                "the usage names the ceiling: " + LegendHttpServer.USAGE);
    }

    @Test
    @DisplayName("--write-stall's ceiling is the time a request waits for a kept database")
    void theCeilingIsTheKeptDatabasesWait() {
        // the server reaches no runtime library (tools/deps/core-layers.txt), so WriteStall writes the number again:
        // this holds the two equal, so a change to the wait moves the ceiling's test, never past it unseen
        assertEquals(Duration.ofSeconds(com.legend.exec.Sessions.LOCK_WAIT_SECONDS), WriteStall.CEILING,
                "WriteStall.CEILING is exec.Sessions.LOCK_WAIT_SECONDS");
        assertTrue(WriteStall.DEFAULT.compareTo(WriteStall.CEILING) < 0, "the default limit is under the ceiling");
    }

    @Test
    @DisplayName("a client that reads slowly, but reads, is never cut")
    void aClientThatReadsSlowlyIsNotCut() throws Exception {
        try (Socket slow = client("/test/sized")) {
            InputStream in = slow.getInputStream();
            slow.setSoTimeout(30_000);
            ByteArrayOutputStream all = new ByteArrayOutputStream();
            byte[] buf = new byte[64 * 1024];
            long pauses = 0;
            for (int n; (n = in.read(buf)) >= 0; ) {
                all.write(buf, 0, n);
                // about 64 KiB every 20 ms: the 8 MB take about 2.6 s, past the limit, each write progressing
                if (all.size() / (64 * 1024) > pauses) {
                    pauses++;
                    Thread.sleep(20);
                }
            }
            byte[] bytes = all.toByteArray();
            String head = new String(bytes, 0, Math.min(bytes.length, 200), StandardCharsets.ISO_8859_1);
            assertTrue(head.startsWith("HTTP/1.1 200"), head);
            assertTrue(terminated(bytes), "the whole answer, its terminal chunk sent");
            assertTrue(bytes.length > 8L << 20, "every byte: " + bytes.length);
        }
    }
}
