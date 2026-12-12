// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import java.util.List;

/**
 * WHAT CARRIES THE SERVER'S REQUESTS (the serving path's step 0, docs/designs/2026-12-11-serving-path.md, signed off
 * by the user 2026-12-12): it listens on a port, hands each request to the server's routes as an {@link Exchange} on a
 * thread of its own, and sends what the routes write. The routes name no transport, and neither does the core: the
 * server is made with a {@link Binder} and calls only this. The one transport is Jetty's core, in a module of its own
 * ({@code com.legend.server.jetty}, the design's step 2, 2026-12-12), which holds the shipped server's {@code main}
 * and hands the server its {@link Maker}; until step 2 it was the JDK's own HTTP server, inside the core.
 *
 * <p>What is a transport's and not the routes': the socket and its threads, how a body is framed on the wire, a client
 * that stops reading (the write stall), how many requests that run a query are inside at once, how large a request may
 * be, and stopping. What is the routes' and not a transport's: which route answers a path, the origin's check, CORS,
 * and every answer's status, headers and body. A transport's own refusals (a request it cannot read, a body over its
 * limit) are its own answers; no route sees those requests.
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

    /**
     * A transport made for a server's routes: bound to its port, and not started. {@code runs} is plain data, the
     * paths whose routes run a query on a database, each matched as the routes match (a request's decoded path
     * starts with it): a transport bounds how many of those are inside at once and leaves every other route (health,
     * the LSP, compile, plan, the stores) outside that bound, so those always have a thread (the design's step 2).
     */
    @FunctionalInterface
    interface Binder {
        Transport bind(Handler routes, List<String> runs) throws IOException;
    }

    /**
     * Where a transport listens and how long a client may accept no bytes, as the server's settings name them: the
     * address and the port ({@code 0}: any free one), and the write stall ({@code --write-stall SECONDS}), after which
     * a streamed answer whose client has taken nothing is cut, so its run lets its database go (decision 10 of the
     * Arrow data path, accepted by the owner 2026-12-09: "Every design needs a write deadline; only its mechanism may
     * change." The mechanism was a clock of the core's own, {@code WriteStall}, until step 2; it is the transport's
     * idle timeout since).
     */
    record Listen(InetAddress bind, int port, Duration stall) {

        /**
         * The stall unless the server's settings name one: a stalled client's kept database is let go about that long
         * after it stopped reading, and the requests queued behind it take it then (the contributor's choice,
         * 2026-12-07: "20 sec, but make it parameterized"; decision 10, accepted by the owner 2026-12-09).
         */
        public static final Duration DEFAULT_STALL = Duration.ofSeconds(20);

        /**
         * Every stall is shorter than this: it bounds how long one stalled client holds its kept database, and the
         * requests queued behind it wait that long, each stalled client ahead of them in turn. A stall of this or more
         * is refused by name (the owner's review of P0's pull request, 2026-12-09, item 3: "refuse values of 30 s or
         * more"; the number stays item 3's: the contributor's choice, 2026-12-10, awaiting the owner's ruling).
         */
        public static final Duration STALL_CEILING = Duration.ofSeconds(30);

        public Listen {
            // compared as durations: a huge stall is refused here, never overflowed in a transport's arithmetic
            if (stall.isNegative() || stall.isZero() || stall.compareTo(STALL_CEILING) >= 0) {
                throw outOfRange(stall.toString());
            }
        }

        /** The stall {@code --write-stall SECONDS} names, or {@link #DEFAULT_STALL} when it names none: a whole number
         *  of seconds, above zero and under {@link #STALL_CEILING}, else refused by name (where the server is made:
         *  the server does not start). A number too long for a {@code long} is a whole number out of range, refused as
         *  such. */
        public static Duration stall(@com.legend.base.Nullable String seconds) {
            if (seconds == null) {
                return DEFAULT_STALL;
            }
            String text = seconds.strip();
            if (!text.matches("[+-]?[0-9]+")) {
                throw new IllegalArgumentException("--write-stall takes a whole number of seconds, not " + seconds);
            }
            long n;
            try {
                n = Long.parseLong(text);
            } catch (NumberFormatException tooLong) {
                throw outOfRange(seconds);
            }
            if (n <= 0 || n >= STALL_CEILING.getSeconds()) {
                throw outOfRange(seconds);
            }
            return Duration.ofSeconds(n);
        }

        private static IllegalArgumentException outOfRange(String given) {
            return new IllegalArgumentException("--write-stall must be more than 0 and less than "
                    + STALL_CEILING.getSeconds() + " seconds (a stalled client holds its database for about that"
                    + " long, and the requests queued behind it wait as long), not " + given);
        }
    }

    /** What makes a transport's binder from the server's settings: the one thing the module that holds a transport
     *  hands the core ({@code LegendHttpServer.serve}), which names no transport itself. */
    @FunctionalInterface
    interface Maker {
        Binder at(Listen listen);
    }
}
