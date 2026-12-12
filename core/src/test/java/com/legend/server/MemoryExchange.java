// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A ROUTE CALLED WITH NO SOCKET (the serving path's step 0, docs/designs/2026-12-11-serving-path.md: "a route can be
 * called with no socket (a request record in, the response's bytes out)"). Core's {@link Exchange} held in memory: the
 * request made from a method, a target, headers and a body; the response's status, headers, body and how it was framed
 * kept for the test to read.
 *
 * <p>It keeps the contract as the JDK's server keeps it. A whole body must be exactly its stated length, and closing it
 * short is refused, as the JDK refuses it. A streamed body is ended only by its close, and one left open is a cut
 * ({@link Response#ended}). Unlike the JDK's server, a whole body of no bytes reads here as {@code whole}; the JDK's
 * adapter sends it as an empty chunked body ({@code LegendHttpServer.JdkTransport}).
 */
final class MemoryExchange implements Exchange {

    /** How a response was framed: no body, a whole body of a stated length, or a body streamed. */
    enum Framing { EMPTY, WHOLE, STREAMED }

    /** A response as a route answered it. {@code ended}: its body closed (an empty one always is). */
    record Response(int status, Map<String, List<String>> headers, byte[] body, Framing framing, boolean ended) {
        String text() {
            return new String(body, StandardCharsets.UTF_8);
        }

        /** The header {@code name}'s first value, its case ignored, or null. */
        @com.legend.base.Nullable String header(String name) {
            List<String> values = headers.get(name);
            return values == null || values.isEmpty() ? null : values.get(0);
        }
    }

    private final Request request;
    private final Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final ByteArrayOutputStream body = new ByteArrayOutputStream();
    private int status;
    private @com.legend.base.Nullable Framing framing;
    private boolean ended;

    private MemoryExchange(Request request) {
        this.request = request;
    }

    /** {@code route}'s answer to {@code method} {@code target} (a path and an optional query, as sent: still encoded),
     *  with {@code headers}, {@code body} and {@code protocol}. */
    static Response call(Exchange.Route route, String method, String target, Map<String, String> headers, String body,
            String protocol) throws IOException {
        URI uri = URI.create(target);
        Map<String, List<String>> sent = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.forEach((k, v) -> sent.computeIfAbsent(k, x -> new ArrayList<>()).add(v));
        MemoryExchange exchange = new MemoryExchange(new Request(method, uri.getPath(), uri.getRawPath(),
                uri.getRawQuery(), sent, protocol, new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8))));
        route.handle(exchange);
        return exchange.response();
    }

    /** {@link #call} over HTTP/1.1. */
    static Response call(Exchange.Route route, String method, String target, Map<String, String> headers, String body)
            throws IOException {
        return call(route, method, target, headers, body, "HTTP/1.1");
    }

    private Response response() {
        if (framing == null) {
            throw new IllegalStateException("the route sent no response");
        }
        return new Response(status, headers, body.toByteArray(), framing, ended);
    }

    @Override
    public Request request() {
        return request;
    }

    @Override
    public void header(String name, String value) {
        if (framing != null) {
            throw new IllegalStateException("a header added after the response was sent: " + name);
        }
        headers.computeIfAbsent(name, x -> new ArrayList<>()).add(value);
    }

    @Override
    public void sendEmpty(int status) {
        sent(status, Framing.EMPTY);
        ended = true;
    }

    @Override
    public OutputStream sendWhole(int status, long length) {
        sent(status, Framing.WHOLE);
        return new OutputStream() {
            private long written;

            @Override
            public void write(int b) throws IOException {
                write(new byte[] {(byte) b}, 0, 1);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                if (written + len > length) {
                    throw new IOException("too many bytes to write to stream");
                }
                body.write(b, off, len);
                written += len;
            }

            @Override
            public void close() throws IOException {
                if (written != length) {
                    throw new IOException("insufficient bytes written to stream");
                }
                ended = true;
            }
        };
    }

    @Override
    public OutputStream sendStreamed(int status) {
        sent(status, Framing.STREAMED);
        return new OutputStream() {
            @Override
            public void write(int b) {
                body.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                body.write(b, off, len);
            }

            @Override
            public void close() {
                ended = true;
            }
        };
    }

    private void sent(int status, Framing framing) {
        if (this.framing != null) {
            throw new IllegalStateException("a response is sent once");
        }
        this.status = status;
        this.framing = framing;
    }
}
