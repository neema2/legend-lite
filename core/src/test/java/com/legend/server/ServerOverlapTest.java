// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.base.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REQUESTS OVERLAP, ASKED WITHOUT A CLOCK: a second request is answered while the first is still inside its route.
 * It is what the Arrow scorecard's concurrency row guarded ({@code arrow.concurrent_x100}: 100 while the server
 * answers one request at a time, as it did on the JDK server's one dispatcher thread until the Arrow data path's P0).
 * That row is reported and not gated since 2026-12-12, because its number reads the machine's cores (the serving
 * path's baseline, docs/records/serving-path-2026-12-11/HOMEWORK.md, section 13; the user on the baseline's table,
 * whose row for it reads "none; stop gating it": "Agree with table"). This test holds the yes-or-no it stood for, on
 * every PR (Linux) and, in the nightly, on every platform.
 *
 * <p>It asks the server's dispatch, through a route of its own, and no more. The row timed four real
 * {@code query/run} answers, so it would also have read 100 for a query path that ran one at a time behind a lock of
 * its own; that case shows only in the row's reported number, until the serving path's step 8 measures rows a second
 * at four at once beside a floor.
 *
 * <p>No timing decides it. The first request waits on a latch inside its route; the second is sent only once the
 * first is known to be there, and is answered or not. The waits are bounds that end a failing run, never a measure.
 */
final class ServerOverlapTest {

    /** How long a wait may last before the test fails rather than hangs. */
    private static final long BOUND_SECONDS = 60;

    @Test
    @DisplayName("a second request is answered while the first is held inside its route")
    void aSecondRequestIsAnsweredWhileTheFirstIsHeld() throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        LegendHttpServer.Routes hold = new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return "/test/hold";
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @Nullable String rawQuery,
                    String body, LiteV1Api.Response response) throws IOException {
                if ("first".equals(rawQuery)) {
                    held.countDown();
                    try {
                        if (!release.await(BOUND_SECONDS, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("the first request was never released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted while held", e);
                    }
                }
                return new LiteV1Api.Answer(200, "\"" + rawQuery + "\"");
            }
        };
        LegendHttpServer server = Served.on(0, InetAddress.getLoopbackAddress(),
                LegendHttpServer.Origins.LOOPBACK, null, LegendHttpServer.NO_SOURCES,
                context -> new LegendHttpServer.Mounted(List.of(hold), List.of()));
        server.start();
        // the client closes after the first request is released (a close waits for its requests), the server last
        try (HttpClient client = HttpClient.newHttpClient()) {
            String base = "http://localhost:" + server.getPort() + "/test/hold?";
            try {
                CompletableFuture<HttpResponse<String>> first = client.sendAsync(
                        HttpRequest.newBuilder().uri(URI.create(base + "first")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertTrue(held.await(BOUND_SECONDS, TimeUnit.SECONDS), "the first request never reached its route");

                // a server that answers one request at a time never answers this one: its bound ends the wait
                HttpResponse<String> second = client.send(
                        HttpRequest.newBuilder().uri(URI.create(base + "second")).GET()
                                .timeout(Duration.ofSeconds(BOUND_SECONDS)).build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, second.statusCode(), second.body());
                assertEquals("\"second\"", second.body());
                assertFalse(first.isDone(), () -> "the first request was to be held still when the second was"
                        + " answered, and it had ended: " + ended(first));

                release.countDown();
                HttpResponse<String> held1 = first.get(BOUND_SECONDS, TimeUnit.SECONDS);
                assertEquals(200, held1.statusCode(), held1.body());
                assertEquals("\"first\"", held1.body());
            } finally {
                release.countDown();
            }
        } finally {
            server.stop();
        }
    }

    /** How a request that was to be held ended: its answer, or what failed it. */
    private static String ended(CompletableFuture<HttpResponse<String>> request) {
        try {
            HttpResponse<String> answer = request.getNow(null);
            return answer == null ? "(not ended)" : answer.statusCode() + " " + answer.body();
        } catch (RuntimeException failed) {
            return String.valueOf(failed.getCause() == null ? failed : failed.getCause());
        }
    }
}
