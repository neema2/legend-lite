// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;

/**
 * THE JDK'S OWN HTTP SERVER AS THE SERVER'S TRANSPORT (the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md, signed off by the user 2026-12-12): the one class of the product that names
 * {@code com.sun.net.httpserver}. It carries each request to the server's routes as an {@link Exchange} and sends what
 * they write, call for call as the handlers did while they spoke the JDK's exchange themselves (until step 0): nothing
 * a client sees moved ({@code ServerWireTest}). The design's step 2 deletes it, with {@link WriteStall}, for Jetty's.
 *
 * <p>It registers one context, {@code /}: the routes choose among themselves by the path
 * ({@code LegendHttpServer.handle}), by the rule the JDK's contexts chose by, the longest prefix the path starts with.
 *
 * <p>What the JDK's server does with what it is handed is kept as it is, and named here so that step 2 shows each
 * difference: a length of zero handed to {@code sendResponseHeaders} means a chunked body and {@code -1} none (so an
 * empty {@link Exchange#whole} goes chunked, and {@link Exchange#stream} maps its lengths: below); a 204 never carries
 * a body, whatever length is given; an answer with no body states a length of zero unless it is a 204; an answer to a
 * HEAD states none; a handler's throw closes the connection, with no terminal chunk where a chunked body was open (the
 * cut: {@code sun.net.httpserver.ServerImpl.Exchange#run}).
 */
final class JdkHttpTransport implements Transport {

    private final HttpServer server;

    /**
     * THE HANDLERS' THREADS (the Arrow data path's P0, docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 4, 2026-12-07):
     * a bounded pool of platform threads, each request's whole run on one of them (one thread of control a request,
     * PLAN_AND_RESULT Q4; RunScope is the thread's). Until then {@code setExecutor(null)}: every request on the JDK
     * server's one dispatcher thread, one at a time. Platform threads, never virtual: a native driver's blocking call
     * would pin a virtual thread's carrier (the plan's section 2, row 2). Each request on a kept database still holds
     * its session's lock ({@code exec.Sessions#locked}); an audit of the server's shared state on that day found one
     * race, the LSP server's documents, serialized in its handler ({@code LegendHttpServer.LspHandler}).
     */
    private final java.util.concurrent.ExecutorService handlers = java.util.concurrent.Executors.newFixedThreadPool(
            Math.max(8, 2 * Runtime.getRuntime().availableProcessors()),
            Thread.ofPlatform().name("legend-http-", 0).daemon(true).factory());

    /** How long a handler {@link #stop} waits for, once interrupted: one inside a native driver's call may not hear the
     *  interrupt (the owner's review of the pull request, 2026-12-07: it kept its database after stop returned), nor
     *  may one waiting for a kept database or the system catalog's turn (an uninterruptible wait). */
    private static final long STOP_WAIT_SECONDS = 10;

    /** A streamed answer whose client stops reading is cut ({@link WriteStall}: decision 10, accepted by the owner
     *  2026-12-09: "Every design needs a write deadline; only its mechanism may change."). */
    private final WriteStall stall;

    /** Bound to {@code port} of {@code bind}, every request handed to {@code routes}; a streamed body's writes timed
     *  by {@code stall}. */
    JdkHttpTransport(InetAddress bind, int port, WriteStall stall, Handler routes) throws IOException {
        this.stall = stall;
        this.server = HttpServer.create(new InetSocketAddress(bind, port), 0);
        server.createContext("/", exchange -> routes.handle(new Carried(exchange, stall)));
    }

    @Override
    public void start() {
        server.setExecutor(handlers);
        stall.start();
        server.start();
    }

    /** Stopped: its connections closed, its handlers interrupted and waited for, {@link #STOP_WAIT_SECONDS} at most (a
     *  handler inside a native driver's call may not hear the interrupt, and one waiting for a kept database or the
     *  system catalog's turn does not; it then runs on, holding or still waiting for its database). */
    @Override
    public void stop() {
        server.stop(0);
        stall.stop();
        handlers.shutdownNow();
        try {
            handlers.awaitTermination(STOP_WAIT_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public int port() {
        return server.getAddress().getPort();
    }

    /** One of the JDK server's exchanges as the routes' {@link Exchange}: each method the JDK's own call, and nothing
     *  decided here. */
    private static final class Carried implements Exchange {
        private final HttpExchange exchange;
        private final WriteStall stall;

        Carried(HttpExchange exchange, WriteStall stall) {
            this.exchange = exchange;
            this.stall = stall;
        }

        @Override
        public String method() {
            return exchange.getRequestMethod();
        }

        @Override
        public String path() {
            return exchange.getRequestURI().getPath();
        }

        @Override
        public String rawPath() {
            return exchange.getRequestURI().getRawPath();
        }

        @Override
        public @com.legend.base.Nullable String rawQuery() {
            return exchange.getRequestURI().getRawQuery();
        }

        @Override
        public @com.legend.base.Nullable String header(String name) {
            return exchange.getRequestHeaders().getFirst(name);
        }

        @Override
        public String protocol() {
            return exchange.getProtocol();
        }

        @Override
        public InputStream body() {
            return exchange.getRequestBody();
        }

        @Override
        public void header(String name, String value) {
            exchange.getResponseHeaders().add(name, value);
        }

        @Override
        public void none(int status) throws IOException {
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        }

        /** In one piece, and not timed: it is written after its run let its database go, so a client that stops
         *  reading holds a thread and no database ({@link WriteStall}'s comment, what it does not cover). */
        @Override
        public void whole(int status, byte[] body) throws IOException {
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        }

        /** A body of no stated length is the JDK's length {@code 0}: chunked. Each write timed: a client that stops
         *  reading is cut ({@link WriteStall}), so the run lets its database go. */
        @Override
        public OutputStream stream(int status) throws IOException {
            exchange.sendResponseHeaders(status, 0);
            return stall.watched(exchange.getResponseBody());
        }

        /** A body of a stated length is the JDK's own, but one of no bytes, which is its {@code -1} (no body: the
         *  JDK then states a length of zero itself). Timed as the other. */
        @Override
        public OutputStream stream(int status, long length) throws IOException {
            exchange.sendResponseHeaders(status, length == 0 ? -1 : length);
            return stall.watched(exchange.getResponseBody());
        }
    }
}
