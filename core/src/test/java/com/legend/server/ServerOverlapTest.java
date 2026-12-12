// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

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
 * every PR and every platform.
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
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) throws java.io.IOException {
                if ("first".equals(rawQuery)) {
                    held.countDown();
                    try {
                        if (!release.await(BOUND_SECONDS, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("the first request was never released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new java.io.IOException("interrupted while held", e);
                    }
                }
                return new LiteV1Api.Answer(200, "\"" + rawQuery + "\"");
            }
        };
        LegendHttpServer server = new LegendHttpServer(0, java.net.InetAddress.getLoopbackAddress(),
                LegendHttpServer.Origins.LOOPBACK, null, LegendHttpServer.NO_SOURCES, context -> List.of(hold));
        server.start();
        try {
            HttpClient client = HttpClient.newHttpClient();
            String base = "http://localhost:" + server.getPort() + "/test/hold?";
            CompletableFuture<HttpResponse<String>> first = client.sendAsync(
                    HttpRequest.newBuilder().uri(URI.create(base + "first")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertTrue(held.await(BOUND_SECONDS, TimeUnit.SECONDS), "the first request never reached its route");

            // a server that answers one request at a time never answers this one: the request's bound ends the wait
            HttpResponse<String> second = client.send(
                    HttpRequest.newBuilder().uri(URI.create(base + "second")).GET()
                            .timeout(Duration.ofSeconds(BOUND_SECONDS)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, second.statusCode(), second.body());
            assertEquals("\"second\"", second.body());
            assertFalse(first.isDone(), "the first request was to be held still when the second was answered");

            release.countDown();
            HttpResponse<String> held1 = first.get(BOUND_SECONDS, TimeUnit.SECONDS);
            assertEquals(200, held1.statusCode(), held1.body());
            assertEquals("\"first\"", held1.body());
        } finally {
            release.countDown();
            server.stop();
        }
    }
}
