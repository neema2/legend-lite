// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.zip.CRC32;

/**
 * A request sent as the bytes a test writes, and its answer as the bytes the socket gave back ({@link ServerWireTest};
 * the serving path's step 0, docs/designs/2026-12-11-serving-path.md). Where {@link Http} measures an answer, this one
 * shows it: the status line, every header but the date, how the body is framed and the body, as one line a test pins
 * ({@link Answer#line}). Each request asks the server to close the connection, so the answer is everything read up to
 * the close; an answer the server cut short, or never began, reads as what came.
 */
final class Wire {

    private Wire() {
    }

    /** How long a read waits for the server: a request that is never answered fails its test, never hangs it. */
    private static final int TIMEOUT_MILLIS = 60_000;

    /** A body past this many bytes is shown as its length and checksum. */
    private static final int SHOWN = 2_000;

    /**
     * One answer: its status line, its headers (lower-cased names, sorted, the date dropped, a run's id replaced by a
     * word: {@link #header}), how its body was framed and the body's bytes, the framing taken off.
     *
     * <p>The framing is one of: {@code length N} (a stated length, and that many bytes came); {@code chunked, whole}
     * (the terminal chunk came); {@code chunked, cut} (the connection closed before it); {@code no body} (neither a
     * length nor chunks, and no byte); {@code to the close} (neither, and bytes up to the close); {@code nothing} (the
     * connection closed with no answer at all).
     */
    record Answer(String statusLine, List<String> headers, String framing, byte[] body) {

        /**
         * The answer but its body, as one line: {@code status | cors | headers | framing}. The status is the status
         * line after its {@code HTTP/1.1}; {@code cors} stands for the four headers of the CORS answer naming
         * {@link #ORIGIN} (empty when they are absent; any other mix of them is listed with the headers); the headers
         * are every other one but the two the framing says ({@code content-length}, {@code transfer-encoding}).
         */
        String head() {
            List<String> rest = new ArrayList<>(headers);
            boolean cors = rest.containsAll(CORS);
            if (cors) {
                rest.removeAll(CORS);
            }
            rest.removeIf(h -> h.startsWith("content-length: ") || h.equals("transfer-encoding: chunked"));
            String status = statusLine.startsWith("HTTP/1.1 ") ? statusLine.substring("HTTP/1.1 ".length()).strip()
                    : statusLine;
            return status + " | " + (cors ? "cors" : "") + " | " + String.join(", ", rest) + " | " + framing;
        }

        /** The status's number, or {@code -1} where no answer came. */
        int status() {
            String[] words = statusLine.split(" ");
            return words.length > 1 && words[0].startsWith("HTTP/") ? Integer.parseInt(words[1]) : -1;
        }

        /** {@link #head} and the body ({@link Wire#shown}). */
        String line() {
            return head() + " | " + shown(body);
        }

        /** Its first header named {@code name} (lower case), or null. */
        @com.legend.base.Nullable String header(String name) {
            for (String h : headers) {
                if (h.startsWith(name + ": ")) {
                    return h.substring(name.length() + 2);
                }
            }
            return null;
        }
    }

    /** A page the server allows: a loopback origin. */
    static final String ORIGIN = "http://localhost:5173";

    /** A page it refuses. */
    static final String STRANGER = "https://attacker.example";

    /** The CORS answer's headers for {@link #ORIGIN}, as {@link Answer#headers} holds them. */
    private static final List<String> CORS = List.of(
            "access-control-allow-headers: Content-Type",
            "access-control-allow-methods: GET, POST, PUT, DELETE, OPTIONS",
            "access-control-allow-origin: " + ORIGIN,
            "vary: Origin");

    /**
     * One request of a test, and the label its pinned line carries: the method and the target as sent, then what was
     * added ({@code from an allowed page}, {@code from a stranger's page}, {@code as HTTP/1.0}), or a label given
     * ({@link #as}) where two requests differ only in their bodies.
     */
    record Request(String label, String version, String method, String target, @com.legend.base.Nullable String body,
            List<String> headers) {

        /** With an {@code Origin} the server allows. */
        Request allowed() {
            return with("Origin: " + ORIGIN, ", from an allowed page");
        }

        /** With an {@code Origin} the server refuses. */
        Request stranger() {
            return with("Origin: " + STRANGER, ", from a stranger's page");
        }

        Request http10() {
            return new Request(label + ", as HTTP/1.0", "HTTP/1.0", method, target, body, headers);
        }

        /** Labelled {@code label} in place of its method and target. */
        Request as(String label) {
            return new Request(label, version, method, target, body, headers);
        }

        private Request with(String header, String said) {
            List<String> all = new ArrayList<>(headers);
            all.add(header);
            return new Request(label + said, version, method, target, body, all);
        }

        Answer send(int port) throws IOException {
            return sendAs(version, port, method, target, body, headers.toArray(String[]::new));
        }
    }

    /** A request with no body. */
    static Request request(String method, String target) {
        return new Request(method + " " + target, "HTTP/1.1", method, target, null, List.of());
    }

    /** A request with {@code body}. */
    static Request request(String method, String target, String body) {
        return new Request(method + " " + target, "HTTP/1.1", method, target, body, List.of());
    }

    /** Each of {@code requests} sent in order, a line each: its label, {@code =>}, its answer's {@link Answer#line}. */
    static String lines(int port, Request... requests) throws IOException {
        return lines(requests, answers(port, requests));
    }

    /** Each of {@code requests} sent in order: their answers. */
    static List<Answer> answers(int port, Request... requests) throws IOException {
        List<Answer> all = new ArrayList<>();
        for (Request r : requests) {
            all.add(r.send(port));
        }
        return all;
    }

    /** {@code requests} and their {@code answers}, a line each: its label, {@code =>}, its answer's
     *  {@link Answer#line}. */
    static String lines(Request[] requests, List<Answer> answers) {
        StringBuilder all = new StringBuilder();
        for (int i = 0; i < requests.length; i++) {
            all.append(requests[i].label()).append(" => ").append(answers.get(i).line()).append('\n');
        }
        return all.toString();
    }

    /** {@code method target HTTP/1.1}, with {@code headers} (each {@code Name: value}) and {@code body} when given. */
    static Answer send(int port, String method, String target, @com.legend.base.Nullable String body,
            String... headers) throws IOException {
        return sendAs("HTTP/1.1", port, method, target, body, headers);
    }

    /** {@link #send} as {@code version} ({@code HTTP/1.0}). */
    static Answer sendAs(String version, int port, String method, String target,
            @com.legend.base.Nullable String body, String... headers) throws IOException {
        byte[] payload = body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8);
        StringBuilder head = new StringBuilder(method).append(' ').append(target).append(' ').append(version)
                .append("\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
        for (String h : headers) {
            head.append(h).append("\r\n");
        }
        if (body != null) {
            head.append("Content-Length: ").append(payload.length).append("\r\n");
        }
        head.append("\r\n");
        ByteArrayOutputStream request = new ByteArrayOutputStream();
        request.writeBytes(head.toString().getBytes(StandardCharsets.ISO_8859_1));
        request.writeBytes(payload);
        return read(raw(port, request.toByteArray()), "HEAD".equals(method));
    }

    /** {@code request}'s bytes sent, and every byte read up to the close. */
    static byte[] raw(int port, byte[] request) throws IOException {
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), port)) {
            socket.setSoTimeout(TIMEOUT_MILLIS);
            OutputStream out = socket.getOutputStream();
            out.write(request);
            out.flush();
            ByteArrayOutputStream all = new ByteArrayOutputStream();
            InputStream in = socket.getInputStream();
            byte[] buffer = new byte[1 << 16];
            try {
                for (int n = in.read(buffer); n != -1; n = in.read(buffer)) {
                    all.write(buffer, 0, n);
                }
            } catch (java.net.SocketException reset) {
                // a connection the server reset reads as what came before it
            }
            return all.toByteArray();
        }
    }

    /** The answer in {@code all}, the bytes one connection gave; {@code head} when its request was a HEAD (an answer
     *  to one states its body's length and sends no body). */
    static Answer read(byte[] all, boolean head) {
        int end = indexOf(all, "\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1), 0);
        if (end < 0) {
            return new Answer(all.length == 0 ? "(no answer)" : "(no whole head: " + all.length + " bytes)", List.of(),
                    "nothing", new byte[0]);
        }
        String[] lines = new String(all, 0, end, StandardCharsets.ISO_8859_1).split("\r\n");
        List<String> headers = new ArrayList<>();
        String length = null;
        boolean chunked = false;
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            String name = lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT);
            String value = lines[i].substring(colon + 1).trim();
            if (name.equals("date")) {
                continue;
            }
            if (name.equals("content-length")) {
                length = value;
            }
            if (name.equals("transfer-encoding") && value.equalsIgnoreCase("chunked")) {
                chunked = true;
            }
            headers.add(header(name, value));
        }
        java.util.Collections.sort(headers);
        byte[] rest = java.util.Arrays.copyOfRange(all, end + 4, all.length);
        if (chunked) {
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            boolean whole = unchunk(rest, body);
            return new Answer(lines[0], headers, whole ? "chunked, whole" : "chunked, cut", body.toByteArray());
        }
        if (length != null) {
            long stated = Long.parseLong(length);
            String framing = stated == rest.length || head && rest.length == 0 ? "length " + stated
                    : "length " + stated + ", but " + rest.length + " bytes came";
            return new Answer(lines[0], headers, framing, rest);
        }
        return new Answer(lines[0], headers, rest.length == 0 ? "no body" : "to the close", rest);
    }

    /** A header as its line; a run's id, which is each run's own, as a word. */
    static String header(String name, String value) {
        if (name.equals(LiteV1Planning.EXECUTION_HEADER.toLowerCase(Locale.ROOT))) {
            java.util.UUID.fromString(value);
            return name + ": (a run's id)";
        }
        return name + ": " + value;
    }

    /** {@code rest}'s chunks written to {@code body}; whether the terminal chunk and its blank line came, and nothing
     *  after them. */
    private static boolean unchunk(byte[] rest, ByteArrayOutputStream body) {
        byte[] crlf = "\r\n".getBytes(StandardCharsets.ISO_8859_1);
        int at = 0;
        while (true) {
            int lineEnd = indexOf(rest, crlf, at);
            if (lineEnd < 0) {
                return false;
            }
            String size = new String(rest, at, lineEnd - at, StandardCharsets.ISO_8859_1);
            int semi = size.indexOf(';');
            int n = Integer.parseInt((semi < 0 ? size : size.substring(0, semi)).trim(), 16);
            at = lineEnd + 2;
            if (n == 0) {
                // no trailers are sent: the blank line ends the answer
                return at + 2 == rest.length && rest[at] == '\r' && rest[at + 1] == '\n';
            }
            if (at + n + 2 > rest.length) {
                body.write(rest, at, Math.min(n, rest.length - at));
                return false;
            }
            body.write(rest, at, n);
            at += n + 2;
        }
    }

    private static int indexOf(byte[] in, byte[] what, int from) {
        outer:
        for (int i = from; i + what.length <= in.length; i++) {
            for (int j = 0; j < what.length; j++) {
                if (in[i + j] != what[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    /** A run's or a trace's id, each its own. */
    private static final java.util.regex.Pattern ID = java.util.regex.Pattern.compile(
            "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    /** A saved record's times, the clock's. */
    private static final java.util.regex.Pattern TIME = java.util.regex.Pattern.compile("(At\":)[0-9]{13}");

    /** A body as a test pins it: its text when it is short and text (an id and a saved record's time each a word),
     *  else its length and checksum. */
    static String shown(byte[] body) {
        if (body.length <= SHOWN) {
            try {
                String text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT).decode(java.nio.ByteBuffer.wrap(body))
                        .toString();
                if (text.chars().allMatch(c -> c >= 0x20 || c == '\n' || c == '\r' || c == '\t')) {
                    return TIME.matcher(ID.matcher(text).replaceAll("(an id)")).replaceAll("$1(a time)")
                            .replace("\r", "\\r").replace("\n", "\\n");
                }
            } catch (CharacterCodingException notText) {
                // shown as bytes, below
            }
        }
        CRC32 crc = new CRC32();
        crc.update(body);
        return "(" + body.length + " bytes, crc32 " + Long.toHexString(crc.getValue()) + ")";
    }

    /** {@code bytes} with every id and every saved record's time in them the same word: the same request's answers
     *  from two servers then compare byte for byte. */
    static byte[] steady(byte[] bytes) {
        return TIME.matcher(ID.matcher(new String(bytes, StandardCharsets.ISO_8859_1)).replaceAll("(an id)"))
                .replaceAll("$1(a time)").getBytes(StandardCharsets.ISO_8859_1);
    }

    /** {@code bytes} with every id in them the same word: two runs' answers then compare byte for byte. */
    static byte[] idsAsWords(byte[] bytes) {
        return ID.matcher(new String(bytes, StandardCharsets.ISO_8859_1)).replaceAll("(an id)")
                .getBytes(StandardCharsets.ISO_8859_1);
    }
}
