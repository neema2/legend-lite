// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A STREAMED ANSWER WHOSE CLIENT STOPS READING IS CUT (the Arrow data path's P0, decision 10 of
 * docs/ARROW_DATA_PATH_PLAN_2026_12_06.md, accepted by the owner 2026-12-09: "Every design needs a write deadline; only
 * its mechanism may change."; found by the owner's review of the pull request, 2026-12-07). A streamed answer is
 * written while its run holds its database (a kept database's lock, the system catalog's turn: {@code exec.Sessions}),
 * so a client that stops reading held that database for as long as it waited, and every request queued behind it waited
 * too. Each write of a streamed body to the socket is timed, in pieces of at most {@link #SLICE} bytes; one that makes
 * no progress for the limit is cut: the writing thread is interrupted inside that write, which closes the connection (a
 * blocking {@code SocketChannel} is interruptible), so the write fails, the run unwinds and lets its database go, and
 * the client sees no terminal chunk (decision 4: a cut answer never reads as whole). A client that reads at least a
 * piece in each limit (64 KiB in 20 s, about 3 KB/s) makes progress and is not cut; one that reads nothing for the
 * limit is, its database let go once the tick sees it (a tenth of the limit) and its run has unwound: about 22 s at the
 * default.
 *
 * <p>The interrupt is confined to the write it cuts: it is issued, and the write ended, under the stream's one monitor,
 * and the writer clears its own flag before the failure goes up, so nothing after the write (a lock's wait, a native
 * driver's call) sees it. Measured by a spike on JDK 25's server before it was built (2026-12-07): the blocked write
 * ended 8 ms after the interrupt, the client read to its end with no terminal chunk, and the interrupted pool thread
 * served the next request.
 *
 * <p>What it does not cover: a client that reads slowly, but reads, holds a kept database for its whole download; a
 * whole answer sent in one piece ({@code LegendHttpServer.sendWhole}: written after its
 * run let its database go, so it holds a thread but no database), and a request's body read from its client. Enough
 * clients stalled at once still hold the pool's threads, each for up to the limit.
 */
final class WriteStall {

    /**
     * The limit unless the server's settings name one ({@code --write-stall SECONDS}): shorter than the 30 s a request
     * waits for a kept database ({@code exec.Sessions.LOCK_WAIT_SECONDS}), so the requests queued behind a stalled
     * client take the database once it is cut, with 10 s for the cut run to unwind (the contributor's choice,
     * 2026-12-07: "20 sec, but make it parameterized"; decision 10, accepted by the owner 2026-12-09).
     */
    static final Duration DEFAULT = Duration.ofSeconds(20);

    /**
     * Every limit is shorter than this: the time a request waits for a kept database or the system catalog's turn
     * before it is refused ({@code exec.Sessions.LOCK_WAIT_SECONDS}, decision 9), so the requests queued behind a
     * stalled client take its database once it is cut, rather than being refused first. A limit of this or more is
     * refused by name, as is one too large to count in nanoseconds (the owner's review of P0's pull request,
     * 2026-12-09, item 3: "refuse values of 30 s or more"; until then nothing held it, and a huge value overflowed).
     * The server reaches no runtime library ({@code tools/deps/core-layers.txt}, 2026-11-09), so it cannot read exec's
     * constant: the number is written again here, and {@code WriteStallTest.theCeilingIsTheKeptDatabasesWait} holds
     * the two equal (the tie by a test proposed by the contributor 2026-12-10, awaiting the owner's ruling).
     */
    static final Duration CEILING = Duration.ofSeconds(30);

    /** A write is timed in pieces of at most this many bytes, so a large write to a client that reads slowly is
     *  progress, not a stall. */
    private static final int SLICE = 64 * 1024;

    private final Duration limit;
    private final long limitNanos;
    /** The streams inside a write now: the tick reads them. */
    private final Set<Watched> writing = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService tick = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().name("legend-http-write-stall").daemon(true).factory());

    /** The limit {@code --write-stall SECONDS} names, or {@link #DEFAULT} when it names none: a whole number of seconds,
     *  above zero and under {@link #CEILING}, else refused by name (where the server is made: the server does not
     *  start). A number too long for a {@code long} is a whole number out of range, refused as such. */
    static Duration of(@com.legend.base.Nullable String seconds) {
        if (seconds == null) {
            return DEFAULT;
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
        if (n <= 0 || n >= CEILING.getSeconds()) {
            throw outOfRange(seconds);
        }
        return Duration.ofSeconds(n);
    }

    WriteStall(Duration limit) {
        // compared as durations, before any count in nanoseconds: a huge limit is refused here, not overflowed below
        if (limit.isNegative() || limit.isZero() || limit.compareTo(CEILING) >= 0) {
            throw outOfRange(limit.toString());
        }
        this.limit = limit;
        this.limitNanos = limit.toNanos();
    }

    private static IllegalArgumentException outOfRange(String given) {
        return new IllegalArgumentException("--write-stall must be more than 0 and less than " + CEILING.getSeconds()
                + " seconds (the time a request waits for a kept database: the requests queued behind a stalled client"
                + " take it once the client is cut), not " + given);
    }

    /** The tick started: every tenth of the limit (10 ms at least), each write in progress checked. */
    void start() {
        long every = Math.max(TimeUnit.MILLISECONDS.toNanos(10), limitNanos / 10);
        tick.scheduleWithFixedDelay(this::check, every, every, TimeUnit.NANOSECONDS);
    }

    void stop() {
        tick.shutdownNow();
    }

    /** {@code out}, an exchange's body, its writes timed. Made, and written, on the request's own thread. */
    OutputStream watched(OutputStream out) {
        return new Watched(out);
    }

    private void check() {
        long now = System.nanoTime();
        for (Watched w : writing) {
            w.check(now);
        }
    }

    /** An exchange's body whose writes are timed; cut once one makes no progress for the limit. */
    private final class Watched extends OutputStream {
        private final OutputStream out;
        /** The request's thread: the one thread that writes its answer (PLAN_AND_RESULT Q4). */
        private final Thread writer = Thread.currentThread();
        /** Whether a write is in progress, and since when ({@link System#nanoTime}). */
        private final AtomicBoolean inWrite = new AtomicBoolean();
        private final AtomicLong since = new AtomicLong();
        private final AtomicBoolean cut = new AtomicBoolean();

        Watched(OutputStream out) {
            this.out = out;
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            int at = 0;
            do {
                int n = Math.min(SLICE, len - at);
                begin();
                try {
                    out.write(b, off + at, n);
                } finally {
                    end();
                }
                at += n;
            } while (at < len);
        }

        @Override
        public void flush() throws IOException {
            begin();
            try {
                out.flush();
            } finally {
                end();
            }
        }

        @Override
        public void close() throws IOException {
            begin();
            try {
                out.close();
            } finally {
                end();
            }
        }

        private void begin() throws IOException {
            if (Thread.currentThread() != writer) {
                throw new IllegalStateException("a streamed answer is written by its request's own thread, "
                        + writer.getName() + ", not " + Thread.currentThread().getName());
            }
            synchronized (this) {
                if (cut.get()) {
                    throw stalled();
                }
                since.set(System.nanoTime());
                inWrite.set(true);
                writing.add(this);
            }
        }

        /** The write ended; if it was cut, the interrupt that cut it cleared and the cut said (it replaces the write's
         *  own failure, the channel's {@code ClosedByInterruptException}). */
        private void end() throws IOException {
            synchronized (this) {
                inWrite.set(false);
                writing.remove(this);
                if (cut.get()) {
                    Thread.interrupted();
                    throw stalled();
                }
            }
        }

        void check(long now) {
            synchronized (this) {
                if (inWrite.get() && now - since.get() > limitNanos && cut.compareAndSet(false, true)) {
                    writer.interrupt();
                }
            }
        }

        private IOException stalled() {
            return new IOException("the client accepted no bytes for " + limit.toMillis()
                    + " ms: its answer is cut short (--write-stall)");
        }
    }
}
