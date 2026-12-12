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
     * A transport made for a server's routes: bound to its port, and not started. Two lists of paths, plain data,
     * each path matched as the routes match (a request's decoded path starts with it). {@code runs}: the paths whose
     * routes run a query on a database; a transport bounds how many of those are inside at once
     * ({@link Limits#queries}). {@code always}: the paths answered whatever is inside (health), under no bound. Every
     * other route (the LSP, compile, plan, the stores) is under a bound of its own ({@link Limits#control}), outside
     * the first: a full house of queries never keeps one of them waiting, nor they a query, and neither keeps health
     * waiting (the design's step 2; the plan's D4).
     */
    @FunctionalInterface
    interface Binder {
        Transport bind(Handler routes, List<String> runs, List<String> always) throws IOException;
    }

    /**
     * HOW MUCH A TRANSPORT TAKES IN AT ONCE, as the server's settings name it (the serving path's step 2; the plan's
     * D4, the user, 2026-12-12: "should it all be configurable based on server size and connection pool config"):
     * every limit is a flag of the server's command line, and every default is read from the machine the server runs
     * on or stated here once, never a number chosen for one machine. A database's own bound, the size of its pool of
     * connections, is the design's step 6; these are the server's whole, which stand over every database.
     * <ul>
     *   <li>{@code queries} ({@code --max-queries N}): the requests that run a query inside at once; one over it
     *       waits for a turn, holding no thread. By default the machine's processors, as the JVM counts them (a
     *       container's share where one is set): measured on a DuckDB file, nothing finished sooner with more inside
     *       than the machine has processors, and each one more held about a gigabyte until sixteen exports at once
     *       ended the process (docs/records/serving-path-2026-12-11/HOMEWORK.md 15). A server whose queries run on
     *       another machine (a warehouse) is the case for a larger number.</li>
     *   <li>{@code control} ({@code --max-control N}): the requests of every other route inside at once, the paths
     *       answered always aside. By default the processors, and four at least: they compute in this process.</li>
     *   <li>{@code body} ({@code --max-body MIB}): the most bytes a request's body may have; one over it is refused.
     *       By default 64 MiB: a model travels in a body, and a route reads its body whole.</li>
     *   <li>{@code stop} ({@code --stop-wait SECONDS}): how long a stop waits for the requests inside. By default
     *       ten seconds.</li>
     * </ul>
     */
    record Limits(int queries, int control, long body, Duration stop) {

        /** No count is more than this: each request inside holds a thread of the machine's. */
        public static final int MOST = 10_000;

        /** No body is more than this many MiB: a route reads its body whole, into one array. */
        public static final int MOST_BODY_MIB = 2_047;

        /** No stop waits longer than this. */
        public static final Duration LONGEST_STOP = Duration.ofHours(1);

        public Limits {
            if (queries < 1 || queries > MOST) {
                throw outOfRange("--max-queries", 1, MOST, String.valueOf(queries));
            }
            if (control < 1 || control > MOST) {
                throw outOfRange("--max-control", 1, MOST, String.valueOf(control));
            }
            if (body < 1 || body > ((long) MOST_BODY_MIB << 20)) {
                throw new IllegalArgumentException("a request's body is limited to between 1 byte and "
                        + MOST_BODY_MIB + " MiB (--max-body), not " + body + " bytes");
            }
            if (stop.isNegative() || stop.compareTo(LONGEST_STOP) > 0) {
                throw outOfRange("--stop-wait", 0, LONGEST_STOP.getSeconds(), stop.toString());
            }
        }

        /**
         * The limits the server's settings name, each as written on its command line or null where it names none:
         * {@code --max-queries N}, {@code --max-control N}, {@code --max-body MIB}, {@code --stop-wait SECONDS}. One
         * that is no whole number in its range is refused by name (where the server is made: it does not start); one
         * the settings do not name is read from the machine the server runs on, or is the number stated above.
         */
        public static Limits named(@com.legend.base.Nullable String queries, @com.legend.base.Nullable String control,
                @com.legend.base.Nullable String body, @com.legend.base.Nullable String stop) {
            int processors = Runtime.getRuntime().availableProcessors();
            return new Limits(
                    queries == null ? Math.min(MOST, processors) : (int) whole("--max-queries", queries, 1, MOST),
                    control == null ? Math.min(MOST, Math.max(4, processors))
                            : (int) whole("--max-control", control, 1, MOST),
                    (body == null ? 64L : whole("--max-body", body, 1, MOST_BODY_MIB)) << 20,
                    Duration.ofSeconds(stop == null ? 10L
                            : whole("--stop-wait", stop, 0, LONGEST_STOP.getSeconds())));
        }

        /** These limits, as one line of the server's start says them. */
        public String said() {
            return queries + " queries at once (--max-queries), " + control + " other requests (--max-control), a body"
                    + " of " + (body % (1L << 20) == 0 ? (body >> 20) + " MiB" : body + " bytes")
                    + " at most (--max-body), a stop that waits " + stop.toSeconds() + " s (--stop-wait); "
                    + Runtime.getRuntime().availableProcessors() + " processors";
        }

        private static long whole(String flag, String given, long least, long most) {
            String text = given.strip();
            if (!text.matches("[+]?[0-9]+")) {
                throw new IllegalArgumentException(flag + " takes a whole number from " + least + " to " + most
                        + ", not " + given);
            }
            long n;
            try {
                n = Long.parseLong(text);
            } catch (NumberFormatException tooLong) {
                throw outOfRange(flag, least, most, given);
            }
            if (n < least || n > most) {
                throw outOfRange(flag, least, most, given);
            }
            return n;
        }

        private static IllegalArgumentException outOfRange(String flag, long least, long most, String given) {
            return new IllegalArgumentException(flag + " must be from " + least + " to " + most + ", not " + given);
        }
    }

    /**
     * Where a transport listens, how long a client may accept no bytes and how much it takes in at once
     * ({@link Limits}), as the server's settings name them: the address and the port ({@code 0}: any free one), and
     * the write stall ({@code --write-stall SECONDS}), after which
     * a streamed answer whose client has taken nothing is cut, so its run lets its database go (decision 10 of the
     * Arrow data path, accepted by the owner 2026-12-09: "Every design needs a write deadline; only its mechanism may
     * change." The mechanism was a clock of the core's own, {@code WriteStall}, until step 2; it is the transport's
     * idle timeout since).
     */
    record Listen(InetAddress bind, int port, Duration stall, Limits limits) {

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
