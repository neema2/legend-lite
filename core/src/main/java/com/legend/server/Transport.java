// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.IOException;

/**
 * WHAT CARRIES THE SERVER'S REQUESTS (the serving path's step 0, docs/designs/2026-12-11-serving-path.md, signed off
 * by the user 2026-12-12): it listens on a port, hands each request to the server's routes as an {@link Exchange} on a
 * thread of its own, and sends what the routes write. The routes name no transport: the server is made with a
 * {@link Binder} and calls only this. The one transport is the JDK's own HTTP server ({@code JdkHttpTransport}) until
 * the design's step 2 puts Jetty's in its place, a module of its own that hands the server its binder.
 *
 * <p>What is a transport's and not the routes': the socket and its threads, how a body is framed on the wire, a client
 * that stops reading (the write stall), and stopping. What is the routes' and not a transport's: which route answers a
 * path, the origin's check, CORS, and every answer's status, headers and body.
 */
public interface Transport {

    /** Requests are taken from now on. */
    void start();

    /** No request is taken any more: its connections closed, its handlers interrupted and waited for. */
    void stop();

    /** The port it listens on. */
    int port();

    /** The server's routes, as a transport calls them: one request answered, on the calling thread. What it throws is
     *  the transport's to end the connection on ({@link Exchange}: a cut answer, or none). */
    @FunctionalInterface
    interface Handler {
        void handle(Exchange exchange) throws IOException;
    }

    /** A transport made for a server's routes: bound to its port, and not started. */
    @FunctionalInterface
    interface Binder {
        Transport bind(Handler routes) throws IOException;
    }
}
