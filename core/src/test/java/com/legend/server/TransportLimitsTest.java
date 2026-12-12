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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE TRANSPORT'S LIMITS, EACH A SETTING WITH A TEST (the serving path's step 2, 2026-12-12; the plan's table of
 * limits), over a real socket on the product's own transport, Jetty's ({@code com.legend.server.jetty}).
 *
 * <p>A STREAMED ANSWER WHOSE CLIENT STOPS READING IS CUT (decision 10 of docs/ARROW_DATA_PATH_PLAN_2026_12_06.md,
 * accepted by the owner 2026-12-09; the owner's review of the pull request, 2026-12-07: "a client that stops reading
 * holds that project's database indefinitely"), the limit a second here: until step 2 by a clock of the core's own
 * ({@code WriteStall}, deleted with the JDK's server; this file was its test), since by the transport's idle timeout.
 * A module mounted on the server stands for a run on a kept database: it holds a lock while it writes its answer, as a
 * run holds its kept database ({@code exec.Sessions}), and lets it go when its write fails, as a run does. A client
 * that stops reading is cut, the lock let go and taken by the next request, the cut answer ending with no terminal
 * chunk (decision 4); a client that reads slowly, but reads, is not cut; and a route that only computes, before its
 * first byte or between two writes, for longer than the limit, is not taken for a client gone. That a run on a kept
 * database lets it go when its answer's write fails is {@code LiteV1PlanningTest.aFailedStreamLetsItsKeptDatabaseGo}'s.
 *
 * <p>THE REST (the plan's D4: each limit a flag of the server's, each default read from the machine): the routes that
 * run a query are admitted a few at once, the others waiting with no thread; every other route but health is admitted
 * a few at once under a limit of its own, outside the first; health answers with both limits full; a body over the
 * limit is refused, a 413 that names the limit; a stop waits for the request inside.
 */
final class TransportLimitsTest {

    private static final Duration LIMIT = Duration.ofSeconds(1);

    /** The database a run holds while its answer is written. */
    private static final ReentrantLock DATABASE = new ReentrantLock();

    /** How the endless answer's write ended. */
    private static final CompletableFuture<String> ENDED = new CompletableFuture<>();

    private static LegendHttpServer server;
    private static com.legend.server.jetty.JettyTransport transport;

    /** The limits here: two of the routes that run a query inside at once, two of every other route, a body of 1 KiB
     *  at most, a stop that waits five seconds. */
    private static final Transport.Limits LIMITS = new Transport.Limits(2, 2, 1024, Duration.ofSeconds(5));

    /** {@code /test/data}: the route that stands for one running a query (the mount names it so: its {@code runs}).
     *  It waits until it is let go. */
    private static final CountDownLatch LET_GO = new CountDownLatch(1);
    private static final AtomicInteger INSIDE = new AtomicInteger();
    private static final AtomicInteger MOST_INSIDE = new AtomicInteger();
    private static final LegendHttpServer.Routes DATA = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/data";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            int now = INSIDE.incrementAndGet();
            MOST_INSIDE.accumulateAndGet(now, Math::max);
            try {
                return LET_GO.await(30, TimeUnit.SECONDS) ? new LiteV1Api.Answer(200, "ran")
                        : new LiteV1Api.Answer(500, "never let go");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new LiteV1Api.Answer(500, "interrupted");
            } finally {
                INSIDE.decrementAndGet();
            }
        }
    };

    /** {@code /test/held}: a route that runs no query (the mount names it in no list). It waits until it is let
     *  go. */
    private static final CountDownLatch HELD_GO = new CountDownLatch(1);
    private static final AtomicInteger HELD = new AtomicInteger();
    private static final AtomicInteger MOST_HELD = new AtomicInteger();
    private static final LegendHttpServer.Routes HOLDS = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/held";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            int now = HELD.incrementAndGet();
            MOST_HELD.accumulateAndGet(now, Math::max);
            try {
                return HELD_GO.await(30, TimeUnit.SECONDS) ? new LiteV1Api.Answer(200, "held")
                        : new LiteV1Api.Answer(500, "never let go");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new LiteV1Api.Answer(500, "interrupted");
            } finally {
                HELD.decrementAndGet();
            }
        }
    };

    /** {@code /test/echo}: its request's body back. */
    private static final LegendHttpServer.Routes ECHO = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/echo";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            return new LiteV1Api.Answer(200, body);
        }
    };

    /** {@code /test/thinks/first} computes for longer than the limit and then writes; {@code /test/thinks/between}
     *  writes 100 KiB (past what the server holds back, so it is sent), computes as long, and writes as much again. */
    private static final LegendHttpServer.Routes THINKS = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/thinks";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) throws IOException {
            byte[] piece = new byte[100 * 1024];
            try {
                if (path.endsWith("/first")) {
                    Thread.sleep(LIMIT.toMillis() * 5 / 2);
                    return new LiteV1Api.Answer(200, "thought first");
                }
                OutputStream out = response.open("application/octet-stream", Map.of());
                out.write(piece);
                out.flush();
                Thread.sleep(LIMIT.toMillis() * 5 / 2);
                out.write(piece);
                return LiteV1Api.Answer.written();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new LiteV1Api.Answer(500, "interrupted");
            }
        }
    };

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
        Served.Carried carried = Served.on(context -> new LegendHttpServer.Mounted(
                List.of(ENDLESS, SIZED, DATA, HOLDS, ECHO, THINKS), List.of("/test/data")), LIMIT, LIMITS);
        server = carried.server();
        transport = carried.transport();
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
            assertTrue(ended.contains("Idle timeout expired"), "cut by the transport's idle timeout: " + ended);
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
        java.net.InetAddress here = java.net.InetAddress.getLoopbackAddress();
        assertEquals(Duration.ofSeconds(20), Transport.Listen.stall(null));
        assertEquals(Duration.ofSeconds(7), Transport.Listen.stall("7"));
        assertEquals(Duration.ofSeconds(29), Transport.Listen.stall(" 29 "));
        assertEquals(Duration.ofSeconds(5), Transport.Listen.stall("+5"));
        assertEquals(Duration.ofSeconds(29),
                new Transport.Listen(here, 0, Transport.Listen.stall("29"), LIMITS).stall());
        var notANumber = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> Transport.Listen.stall("soon"));
        assertTrue(notANumber.getMessage().contains("--write-stall takes a whole number of seconds, not soon"),
                notANumber.getMessage());
        // the owner's review of P0's pull request, 2026-12-09, item 3: "refuse values of 30 s or more", and a huge
        // value by name, which overflowed Duration.toNanos() with an ArithmeticException until then
        for (String refused : List.of("0", "-5", "30", "+30", "31", "86400", String.valueOf(Long.MAX_VALUE),
                "99999999999999999999", "-99999999999999999999")) {
            var e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new Transport.Listen(here, 0, Transport.Listen.stall(refused), LIMITS), refused);
            assertTrue(e.getMessage().startsWith("--write-stall must be more than 0 and less than 30 seconds"),
                    e.getMessage());
            assertTrue(e.getMessage().endsWith("not " + refused), e.getMessage());
        }
        // and a limit given as a duration (the listen settings' own check), however large
        for (Duration refused : List.of(Duration.ZERO, Duration.ofSeconds(30), Duration.ofSeconds(Long.MAX_VALUE),
                Duration.ofSeconds(-1))) {
            var e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new Transport.Listen(here, 0, refused, LIMITS), refused.toString());
            assertTrue(e.getMessage().startsWith("--write-stall must be more than 0 and less than 30 seconds"),
                    e.getMessage());
        }
        assertTrue(LegendHttpServer.USAGE.contains("--write-stall SECONDS"), LegendHttpServer.USAGE);
        assertTrue(LegendHttpServer.USAGE.contains("less than " + Transport.Listen.STALL_CEILING.getSeconds()),
                "the usage names the ceiling: " + LegendHttpServer.USAGE);
        assertTrue(Transport.Listen.DEFAULT_STALL.compareTo(Transport.Listen.STALL_CEILING) < 0,
                "the default limit is under the ceiling");
    }

    @Test
    @DisplayName("--max-queries, --max-control, --max-body, --stop-wait: each read from the machine or stated once"
            + " unless named; a value that is no whole number in its range refused by name")
    void theOtherLimitsAreSettings() {
        // unless named: the machine's processors for the queries (HOMEWORK.md 15: more finish no sooner), the same
        // and four at least for every other route, 64 MiB, ten seconds
        int processors = Runtime.getRuntime().availableProcessors();
        Transport.Limits standing = Transport.Limits.named(null, null, null, null);
        assertEquals(processors, standing.queries());
        assertEquals(Math.max(4, processors), standing.control());
        assertEquals(64L << 20, standing.body());
        assertEquals(Duration.ofSeconds(10), standing.stop());
        // named: each alone, the others as they stood
        assertEquals(new Transport.Limits(32, standing.control(), standing.body(), standing.stop()),
                Transport.Limits.named("32", null, null, null));
        assertEquals(new Transport.Limits(standing.queries(), 3, standing.body(), standing.stop()),
                Transport.Limits.named(null, " 3 ", null, null));
        assertEquals(new Transport.Limits(standing.queries(), standing.control(), 256L << 20, standing.stop()),
                Transport.Limits.named(null, null, "+256", null));
        assertEquals(new Transport.Limits(standing.queries(), standing.control(), standing.body(), Duration.ZERO),
                Transport.Limits.named(null, null, null, "0"));
        assertEquals(new Transport.Limits(10_000, 10_000, 2_047L << 20, Duration.ofHours(1)),
                Transport.Limits.named("10000", "10000", "2047", "3600"), "each at its most");
        // refused by name: no whole number, or one out of its range, however long
        record Refused(String flag, String range, List<String> values) {
        }
        for (Refused r : List.of(
                new Refused("--max-queries", "from 1 to 10000", List.of("0", "-1", "10001", "many", "1.5", "",
                        "99999999999999999999")),
                new Refused("--max-control", "from 1 to 10000", List.of("0", "-4", "10001", "few",
                        "99999999999999999999")),
                new Refused("--max-body", "from 1 to 2047", List.of("0", "2048", "64MiB", "-64",
                        "99999999999999999999")),
                new Refused("--stop-wait", "from 0 to 3600", List.of("-1", "3601", "soon",
                        "99999999999999999999")))) {
            for (String value : r.values()) {
                var e = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                        () -> Transport.Limits.named(
                                r.flag().equals("--max-queries") ? value : null,
                                r.flag().equals("--max-control") ? value : null,
                                r.flag().equals("--max-body") ? value : null,
                                r.flag().equals("--stop-wait") ? value : null), r.flag() + " " + value);
                assertTrue(e.getMessage().startsWith(r.flag() + " "), e.getMessage());
                assertTrue(e.getMessage().contains(r.range()), e.getMessage());
                assertTrue(e.getMessage().endsWith("not " + value), e.getMessage());
            }
        }
        // and limits given as numbers (the record's own check)
        for (org.junit.jupiter.api.function.Executable refused : List.<org.junit.jupiter.api.function.Executable>of(
                () -> new Transport.Limits(0, 1, 1, Duration.ZERO),
                () -> new Transport.Limits(1, 0, 1, Duration.ZERO),
                () -> new Transport.Limits(1, 10_001, 1, Duration.ZERO),
                () -> new Transport.Limits(1, 1, 0, Duration.ZERO),
                () -> new Transport.Limits(1, 1, (2_047L << 20) + 1, Duration.ZERO),
                () -> new Transport.Limits(1, 1, 1, Duration.ofSeconds(-1)),
                () -> new Transport.Limits(1, 1, 1, Duration.ofSeconds(Long.MAX_VALUE)))) {
            org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, refused);
        }
        // the usage names each flag, and the server's start says what is in force
        for (String flag : List.of("--max-queries N", "--max-control N", "--max-body MIB", "--stop-wait SECONDS")) {
            assertTrue(LegendHttpServer.USAGE.contains(flag), flag + ": " + LegendHttpServer.USAGE);
        }
        assertEquals("32 queries at once (--max-queries), 3 other requests (--max-control), a body of 256 MiB at most"
                + " (--max-body), a stop that waits 7 s (--stop-wait); " + processors + " processors",
                Transport.Limits.named("32", "3", "256", "7").said());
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

    @Test
    @DisplayName("a route that only computes for longer than the limit, before its first byte or between two writes,"
            + " answers whole: it is not taken for a client gone")
    void aRouteThatComputesIsNotCut() throws Exception {
        Http.Response first = Http.post(server.getPort(), "/test/thinks/first", "", null);
        assertEquals(200, first.status(), first.text());
        assertEquals("thought first", first.text());
        Http.Response between = Http.post(server.getPort(), "/test/thinks/between", "", null);
        assertEquals(200, between.status(), between.text());
        assertTrue(between.complete(), "the whole answer, its end sent");
        assertEquals(200L * 1024, between.length());
    }

    @Test
    @DisplayName("two limits, neither inside the other: of the routes that run a query two inside at once here, of"
            + " every other route two, the rest of each waiting with no thread; health and a preflight answer with"
            + " both full; none is refused")
    void theRoutesAreAdmittedAFewAtOnceUnderTwoLimits() throws Exception {
        int asked = 8;
        int askedOthers = 6;
        List<CompletableFuture<Http.Response>> answers = new ArrayList<>();
        List<CompletableFuture<Http.Response>> others = new ArrayList<>();
        try (var clients = java.util.concurrent.Executors.newFixedThreadPool(asked + askedOthers)) {
            for (int i = 0; i < asked; i++) {
                answers.add(CompletableFuture.supplyAsync(() -> post("/test/data"), clients));
            }
            // every request has arrived: two inside, six waiting
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while ((INSIDE.get() < LIMITS.queries() || transport.waiting() < asked - LIMITS.queries())
                    && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertEquals(LIMITS.queries(), INSIDE.get(), "inside at once");
            assertEquals(asked - LIMITS.queries(), transport.waiting(), "waiting for a turn");
            // the other routes' limit is its own: with the queries' full and six waiting, two of a route that runs
            // no query are let in, and the other four wait behind those two alone
            for (int i = 0; i < askedOthers; i++) {
                others.add(CompletableFuture.supplyAsync(() -> post("/test/held"), clients));
            }
            until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while ((HELD.get() < LIMITS.control() || transport.waitingControl() < askedOthers - LIMITS.control())
                    && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertEquals(LIMITS.control(), HELD.get(), "of the other routes, inside at once");
            assertEquals(askedOthers - LIMITS.control(), transport.waitingControl(), "of the other routes, waiting");
            assertEquals(asked - LIMITS.queries(), transport.waiting(), "the queries' line is the queries' alone");
            // both limits full, ten requests waiting, and none of them holds a thread: health is under neither
            // limit, and is answered at once, many times over, on the threads no limit can take
            long worst = 0;
            for (int i = 0; i < 20; i++) {
                long t0 = System.nanoTime();
                Http.Response health = Http.post(server.getPort(), "/health", "", null);
                worst = Math.max(worst, System.nanoTime() - t0);
                assertEquals(200, health.status(), health.text());
            }
            assertTrue(worst < TimeUnit.SECONDS.toNanos(2), "health at worst, ms: " + worst / 1_000_000);
            // a preflight runs nothing, so it is under neither limit either, whichever route it asks about
            for (String route : List.of("/test/data", "/test/held")) {
                Http.Response preflight = send("OPTIONS " + route + " HTTP/1.1\r\nHost: localhost\r\n"
                        + "Connection: close\r\n\r\n");
                assertEquals(204, preflight.status(), route);
            }
            // and a wait for a turn is not a client gone: the ten wait past the limit on a write, with nothing read
            // or written on their connections, and are answered whole all the same
            Thread.sleep(LIMIT.toMillis() * 5 / 2);
            assertEquals(asked - LIMITS.queries(), transport.waiting(), "still waiting, past the limit on a write");
            assertEquals(askedOthers - LIMITS.control(), transport.waitingControl(), "the others still waiting too");
            // the queries let go while the other routes' limit is still full: all eight run, so the other routes'
            // line holds no query back
            LET_GO.countDown();
            for (CompletableFuture<Http.Response> answer : answers) {
                Http.Response got = answer.get(20, TimeUnit.SECONDS);
                assertEquals(200, got.status(), got.text());
                assertEquals("ran", got.text());
            }
            assertEquals(LIMITS.queries(), MOST_INSIDE.get(), "never more inside than the limit");
            assertEquals(0, transport.waiting());
            assertEquals(LIMITS.control(), HELD.get(), "the other routes' two still inside");
            assertEquals(askedOthers - LIMITS.control(), transport.waitingControl(), "and their four still waiting");
            HELD_GO.countDown();
            for (CompletableFuture<Http.Response> answer : others) {
                Http.Response got = answer.get(20, TimeUnit.SECONDS);
                assertEquals(200, got.status(), got.text());
                assertEquals("held", got.text());
            }
            assertEquals(LIMITS.control(), MOST_HELD.get(), "never more of the other routes inside than their limit");
            assertEquals(0, transport.waitingControl());
        } finally {
            LET_GO.countDown();
            HELD_GO.countDown();
        }
    }

    private static Http.Response post(String path) {
        try {
            return Http.post(server.getPort(), path, "", null);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** One request, written as given on a socket of its own, and its answer. */
    private static Http.Response send(String request) throws IOException {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(), server.getPort()));
            s.setSoTimeout(10_000);
            s.getOutputStream().write(request.getBytes(StandardCharsets.ISO_8859_1));
            return Http.read(s.getInputStream());
        }
    }

    @Test
    @DisplayName("a request's body over the limit is refused, a 413 that names the limit: its length stated, or sent"
            + " in chunks; one within the limit is answered")
    void aBodyOverTheLimitIsRefused() throws Exception {
        String within = "x".repeat(1000);
        Http.Response answered = Http.post(server.getPort(), "/test/echo", within, null);
        assertEquals(200, answered.status(), answered.text());
        assertEquals(within, answered.text());

        String over = "x".repeat(2000);
        Http.Response stated = send("POST /test/echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                + "Content-Length: " + over.length() + "\r\n\r\n" + over);
        assertEquals(413, stated.status(), stated.text());
        assertTrue(stated.text().contains("1024"), "the refusal names the limit: " + stated.text());

        StringBuilder chunks = new StringBuilder("POST /test/echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
                + "Transfer-Encoding: chunked\r\n\r\n");
        for (int i = 0; i < 4; i++) {
            chunks.append(Integer.toHexString(500)).append("\r\n").append("x".repeat(500)).append("\r\n");
        }
        chunks.append("0\r\n\r\n");
        Http.Response chunked = send(chunks.toString());
        assertEquals(413, chunked.status(), chunked.text());
        assertTrue(chunked.text().contains("1024"), "the refusal names the limit: " + chunked.text());
    }

    @Test
    @DisplayName("a stop waits for the request inside, which is answered whole; after it no request is taken")
    void aStopWaitsForTheRequestInside() throws Exception {
        CountDownLatch inside = new CountDownLatch(1);
        LegendHttpServer.Routes slow = new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return "/test/slow";
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                    LiteV1Api.Response response) {
                inside.countDown();
                try {
                    Thread.sleep(1_500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new LiteV1Api.Answer(500, "interrupted");
                }
                return new LiteV1Api.Answer(200, "finished");
            }
        };
        Served.Carried stopping = Served.on(context -> new LegendHttpServer.Mounted(List.of(slow), List.of()),
                LIMIT, LIMITS);
        stopping.server().start();
        int port = stopping.server().getPort();
        CompletableFuture<Http.Response> answer = CompletableFuture.supplyAsync(() -> {
            try {
                return Http.post(port, "/test/slow", "", null);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
        assertTrue(inside.await(10, TimeUnit.SECONDS), "the request is inside");
        long t0 = System.nanoTime();
        stopping.server().stop();
        long stopped = System.nanoTime() - t0;
        Http.Response got = answer.get(10, TimeUnit.SECONDS);
        assertEquals(200, got.status(), got.text());
        assertEquals("finished", got.text());
        assertTrue(stopped < LIMITS.stop().toNanos(), "the stop returned once the request had ended, ms: "
                + stopped / 1_000_000);
        org.junit.jupiter.api.Assertions.assertThrows(IOException.class,
                () -> Http.post(port, "/test/slow", "", null), "no request is taken after the stop");
    }
}
