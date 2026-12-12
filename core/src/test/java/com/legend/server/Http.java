// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongConsumer;
import java.util.zip.CRC32;

/**
 * A plain HTTP/1.1 client on one socket, for the Arrow scorecard ({@link ArrowScorecardTest}): it posts one request
 * and reads the answer into a fixed buffer, keeping only its length, its checksum, its first 4 KiB and its timings, so
 * the client allocates next to nothing beside what it measures. It reads a body of a stated length and a chunked one,
 * and says whether the answer was whole: its stated length read, or its terminal chunk seen. A stream cut short (the
 * server's abort after a failure part-way, the plan's decision 4) is an answer that is not whole.
 */
final class Http {

    private Http() {
    }

    /** One answer: its status and headers, its body's length, checksum and head, whether it was whole, and the time
     *  from the request's last byte sent to the body's first and last bytes read. */
    record Response(int status, Map<String, String> headers, long length, long crc, byte[] head, boolean complete,
            long firstByteNanos, long lastByteNanos) {
        String text() {
            return new String(head, StandardCharsets.UTF_8);
        }
    }

    /** POST {@code body} to {@code path} on the loopback {@code port}; {@code progress}, when given, is told the body's
     *  bytes read so far after each read, on this thread (a slow reader waits inside it). */
    static Response post(int port, String path, String body, java.util.function.@com.legend.base.Nullable LongConsumer progress)
            throws IOException {
        return post(port, path, body, progress, "HTTP/1.1", 300_000);
    }

    /** {@link #post(int, String, String, LongConsumer)} as {@code version} ({@code HTTP/1.1} or {@code HTTP/1.0}), a read
     *  waiting at most {@code timeoutMillis}. An HTTP/1.0 body of no stated length ends when the connection closes: it
     *  reads as whole, which is why the server holds an HTTP/1.0 client's answer whole. */
    static Response post(int port, String path, String body, java.util.function.@com.legend.base.Nullable LongConsumer progress,
            String version, int timeoutMillis) throws IOException {
        byte[] payload = body.getBytes(StandardCharsets.UTF_8);
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            socket.setSoTimeout(timeoutMillis);
            OutputStream out = socket.getOutputStream();
            out.write(("POST " + path + " " + version + "\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                    + "Content-Length: " + payload.length + "\r\nConnection: close\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
            out.write(payload);
            out.flush();
            return read(socket.getInputStream(), progress);
        }
    }

    /** The answer read from {@code raw}, a connection whose request has been sent: for a request this class does not
     *  write (one in chunks, one with no body). */
    static Response read(InputStream raw) throws IOException {
        return read(raw, null);
    }

    private static Response read(InputStream raw, java.util.function.@com.legend.base.Nullable LongConsumer progress)
            throws IOException {
        {
            long sent = System.nanoTime();
            InputStream in = new BufferedInputStream(raw, 1 << 16);
            String statusLine = line(in);
            if (statusLine == null) {
                throw new IOException("no answer");
            }
            int status = Integer.parseInt(statusLine.split(" ")[1]);
            Map<String, String> headers = new LinkedHashMap<>();
            for (String h = line(in); h != null && !h.isEmpty(); h = line(in)) {
                int colon = h.indexOf(':');
                if (colon < 0) {
                    throw new IOException("a header line with no colon: " + h);
                }
                headers.put(h.substring(0, colon).trim().toLowerCase(Locale.ROOT), h.substring(colon + 1).trim());
            }
            Body b = new Body(sent, progress);
            boolean complete;
            if ("chunked".equalsIgnoreCase(headers.get("transfer-encoding"))) {
                complete = chunked(in, b);
            } else if (headers.containsKey("content-length")) {
                long n = Long.parseLong(headers.get("content-length"));
                b.copy(in, n);
                complete = b.length == n;
            } else {
                b.copy(in, Long.MAX_VALUE);
                complete = true;
            }
            long last = System.nanoTime() - sent;
            return new Response(status, headers, b.length, b.crc.getValue(), b.head.toByteArray(), complete,
                    b.first < 0 ? last : b.first, last);
        }
    }

    /** A chunked body: whether its terminal chunk was read. */
    private static boolean chunked(InputStream in, Body b) throws IOException {
        while (true) {
            String size = line(in);
            if (size == null) {
                return false;
            }
            int semi = size.indexOf(';');
            long n = Long.parseLong((semi < 0 ? size : size.substring(0, semi)).trim(), 16);
            if (n == 0) {
                // the trailers, then the blank line that ends the answer
                for (String t = line(in); t != null; t = line(in)) {
                    if (t.isEmpty()) {
                        return true;
                    }
                }
                return false;
            }
            long before = b.length;
            b.copy(in, n);
            if (b.length - before != n || line(in) == null) {
                return false;
            }
        }
    }

    /** A header or chunk line, without its CRLF; null at the end of the stream. */
    private static @com.legend.base.Nullable String line(InputStream in) throws IOException {
        StringBuilder s = new StringBuilder();
        int c;
        while ((c = in.read()) != -1) {
            if (c == '\n') {
                int end = s.length();
                return end > 0 && s.charAt(end - 1) == '\r' ? s.substring(0, end - 1) : s.toString();
            }
            s.append((char) c);
        }
        return s.length() == 0 ? null : s.toString();
    }

    /** The body as it is read: counted, checksummed, its head kept, its first byte timed. */
    private static final class Body {
        private final byte[] buffer = new byte[1 << 16];
        private final CRC32 crc = new CRC32();
        private final ByteArrayOutputStream head = new ByteArrayOutputStream();
        private final long sent;
        private final @com.legend.base.Nullable LongConsumer progress;
        private long length;
        private long first = -1;

        Body(long sent, @com.legend.base.Nullable LongConsumer progress) {
            this.sent = sent;
            this.progress = progress;
        }

        void copy(InputStream in, long n) throws IOException {
            long left = n;
            while (left > 0) {
                int r = in.read(buffer, 0, (int) Math.min(buffer.length, left));
                if (r < 0) {
                    return;
                }
                if (first < 0) {
                    first = System.nanoTime() - sent;
                }
                crc.update(buffer, 0, r);
                if (head.size() < 4096) {
                    head.write(buffer, 0, Math.min(r, 4096 - head.size()));
                }
                length += r;
                left -= r;
                if (progress != null) {
                    progress.accept(length);
                }
            }
        }
    }
}
