// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A REQUEST ANSWERED BY THE SERVER'S ROUTES WITH NO SOCKET (the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md): the routes' {@link Exchange} held in memory. A test about a route's answer
 * (its status, its headers, its body, how it ended) calls the routes through this, as a transport would
 * ({@code LegendHttpServer.handle}): the origin's check, the route chosen by the path, CORS, the server's streamed
 * response and its 64 KiB all run; no port is bound and nothing is framed. What a transport does with an answer (a
 * length or chunks, a client that stops reading, the cut as a closed connection) is tested on a socket
 * ({@code ServerWireTest}, {@code StreamedResponseTest}, {@code TransportLimitsTest}).
 *
 * <p>It holds the contract's rules a route must keep, and fails the call whose route breaks one, whatever the route
 * does with the refusal thrown into it: an exchange is answered once, no header is given after the answer went, and a
 * streamed body of a stated length is exactly that long and is not written after its end.
 */
final class Call implements Exchange {

    /** A server's transport that binds nothing: its routes are called through {@link Call}. */
    static final Transport.Binder NO_SOCKET = (routes, runs, always) -> new Transport() {
        @Override
        public void start() {
            throw new IllegalStateException("this server has no socket: its routes are called directly (Call)");
        }

        @Override
        public void stop() {
            // nothing was started
        }

        @Override
        public int port() {
            throw new IllegalStateException("this server has no socket: its routes are called directly (Call)");
        }
    };

    /** A server with no socket: {@code mount}'s modules beside lite's own routes, loopback origins, the saved queries
     *  in {@code queryStore} (or none), file: sources read from {@code sources}. */
    static LegendHttpServer server(java.nio.file.@com.legend.base.Nullable Path queryStore, String sources,
            LegendHttpServer.Mount mount) throws IOException {
        return new LegendHttpServer(LegendHttpServer.Origins.LOOPBACK, queryStore, sources, mount, NO_SOCKET);
    }

    /** Lite's own server with no socket: no module, no store, no file: source read. */
    static LegendHttpServer lite() throws IOException {
        return server(null, LegendHttpServer.NO_SOURCES, LegendHttpServer.LITE);
    }

    /** How an answer ended: sent to its end; cut short (its streamed body begun, and the route threw); or nothing sent
     *  at all (the route threw first). */
    enum Outcome { ENDED, CUT, NOTHING }

    /**
     * What the routes answered: the status ({@code -1} when nothing was sent), the headers in the order given (each
     * {@code name: value}, the name in lower case), which of the contract's three answers it was ({@code none},
     * {@code whole}, {@code stream N} or {@code stream} for a length not stated; empty when nothing was sent), how it
     * ended, the body's bytes, and what the route threw, if it threw.
     */
    record Answered(int status, List<String> headers, String sent, Outcome outcome, byte[] body,
            @com.legend.base.Nullable Throwable thrown) {

        /** The body as text. */
        String text() {
            return new String(body, StandardCharsets.UTF_8);
        }

        /** The first header named {@code name}, its letters' case not told apart, or null. */
        @com.legend.base.Nullable String header(String name) {
            String prefix = name.toLowerCase(Locale.ROOT) + ": ";
            for (String h : headers) {
                if (h.startsWith(prefix)) {
                    return h.substring(prefix.length());
                }
            }
            return null;
        }
    }

    private static final long NOT_STATED = -1;

    private final String method;
    private final URI target;
    private final String protocol;
    private final Map<String, String> asked = new LinkedHashMap<>();
    private final byte[] payload;

    private final List<String> headers = new ArrayList<>();
    private final ByteArrayOutputStream body = new ByteArrayOutputStream();
    private int status = -1;
    private String sent = "";
    private boolean ended;
    /** The first rule of the contract the route broke, or null ({@link #broke}). */
    private @com.legend.base.Nullable IllegalStateException broken;

    private Call(String method, String target, String protocol, List<String> headers, byte[] payload) {
        this.method = method;
        this.target = URI.create(target);
        this.protocol = protocol;
        for (String h : headers) {
            int colon = h.indexOf(':');
            asked.putIfAbsent(h.substring(0, colon).trim().toLowerCase(Locale.ROOT), h.substring(colon + 1).trim());
        }
        this.payload = payload;
    }

    /** {@code method target}, with {@code headers} (each {@code Name: value}) and {@code body} when given, answered by
     *  {@code server}'s routes as an HTTP/1.1 request's is. */
    static Answered send(LegendHttpServer server, String method, String target,
            @com.legend.base.Nullable String body, String... headers) {
        return send(server, "HTTP/1.1", method, target, body == null ? new byte[0]
                : body.getBytes(StandardCharsets.UTF_8), List.of(headers));
    }

    /** {@link #send(LegendHttpServer, String, String, String, String...)} as {@code protocol}, the body as bytes. */
    static Answered send(LegendHttpServer server, String protocol, String method, String target, byte[] body,
            List<String> headers) {
        Call call = new Call(method, target, protocol, headers, body);
        Throwable thrown = null;
        try {
            server.handle(call);
        } catch (IOException | RuntimeException e) {
            // what a transport ends the connection on: the cut, or no answer
            thrown = e;
        }
        if (call.broken != null) {
            // whatever the route did with what was thrown into it (a catch-all that answers again swallows it)
            throw new AssertionError("the route broke the exchange's contract, " + method + " " + target + ": "
                    + call.broken.getMessage(), call.broken);
        }
        return new Answered(call.status, List.copyOf(call.headers), call.sent,
                call.status == -1 ? Outcome.NOTHING : call.ended ? Outcome.ENDED : Outcome.CUT, call.body.toByteArray(),
                thrown);
    }

    /** {@code request} of a wire test, answered by {@code server}'s routes with no socket. */
    static Answered send(LegendHttpServer server, Wire.Request request) {
        return send(server, request.version(), request.method(), request.target(), request.body() == null
                ? new byte[0] : request.body().getBytes(StandardCharsets.UTF_8), request.headers());
    }

    /**
     * THE SAME ANSWER WITH AND WITHOUT A SOCKET: what {@code routes} answer {@code request} with no socket is what
     * {@code onTheWire} carried of the same request to routes made the same way. Compared: the status, every header a
     * route gave (the wire's others are the transport's: the date, the framing's two, and the {@code Connection:
     * close} Jetty answers a request that asked for the close with), how the answer ended, and
     * the body's bytes, ids and a saved record's times as words ({@link Wire#steady}). The transport's own part is
     * left aside: the framing, the status's words, and what it does with a body it may not send (an answer to a HEAD
     * carries none; a cut body arrives short, so what came is the start of what the route wrote).
     */
    static void sameAs(Wire.Answer onTheWire, Wire.Request request, LegendHttpServer routes) {
        Answered direct = send(routes, request);
        String label = request.label() + ", with no socket";
        if (onTheWire.framing().equals("nothing")) {
            assertEquals(Outcome.NOTHING, direct.outcome(), label);
            return;
        }
        assertEquals(onTheWire.status(), direct.status(), label + ": the status");
        List<String> carried = new ArrayList<>(onTheWire.headers());
        carried.removeIf(h -> h.startsWith("content-length: ") || h.equals("transfer-encoding: chunked")
                || h.equals("connection: close"));
        List<String> given = new ArrayList<>();
        for (String h : direct.headers()) {
            int colon = h.indexOf(": ");
            given.add(Wire.header(h.substring(0, colon), h.substring(colon + 2)));
        }
        java.util.Collections.sort(given);
        assertEquals(carried, given, label + ": the headers");
        boolean cut = onTheWire.framing().equals("chunked, cut");
        assertEquals(cut ? Outcome.CUT : Outcome.ENDED, direct.outcome(), label + ": how it ended");
        if (request.method().equals("HEAD")) {
            return;
        }
        if (cut) {
            assertArrayEquals(onTheWire.body(), java.util.Arrays.copyOf(direct.body(), onTheWire.body().length),
                    label + ": what came of the body");
            return;
        }
        assertArrayEquals(Wire.steady(onTheWire.body()), Wire.steady(direct.body()),
                label + ": the body");
    }

    @Override
    public String method() {
        return method;
    }

    @Override
    public String path() {
        return target.getPath();
    }

    @Override
    public String rawPath() {
        return target.getRawPath();
    }

    @Override
    public @com.legend.base.Nullable String rawQuery() {
        return target.getRawQuery();
    }

    @Override
    public @com.legend.base.Nullable String header(String name) {
        return asked.get(name.toLowerCase(Locale.ROOT));
    }

    @Override
    public String protocol() {
        return protocol;
    }

    @Override
    public InputStream body() {
        return new ByteArrayInputStream(payload);
    }

    @Override
    public void header(String name, String value) {
        if (status != -1) {
            throw broke("a header given after the answer went: " + name);
        }
        headers.add(name.toLowerCase(Locale.ROOT) + ": " + value);
    }

    @Override
    public void none(int status) {
        begin(status, "none");
        ended = true;
    }

    @Override
    public void whole(int status, byte[] bytes) {
        begin(status, "whole");
        body.writeBytes(bytes);
        ended = true;
    }

    @Override
    public OutputStream stream(int status) {
        begin(status, "stream");
        return streamed(NOT_STATED);
    }

    @Override
    public OutputStream stream(int status, long length) {
        if (length < 0) {
            throw new IllegalArgumentException("a streamed body's stated length is zero or more: " + length);
        }
        begin(status, "stream " + length);
        return streamed(length);
    }

    /** The body's stream, held to {@code length} bytes where one was stated. */
    private OutputStream streamed(long length) {
        return new OutputStream() {
            @Override
            public void write(int b) {
                write(new byte[] {(byte) b}, 0, 1);
            }

            @Override
            public void write(byte[] b, int off, int len) {
                if (ended) {
                    throw broke("a streamed body written after its end");
                }
                if (length != NOT_STATED && body.size() + len > length) {
                    throw broke("a streamed body of " + length + " bytes stated, and more written");
                }
                body.write(b, off, len);
            }

            @Override
            public void close() {
                if (length != NOT_STATED && body.size() != length) {
                    throw broke("a streamed body of " + length + " bytes stated, and " + body.size()
                            + " written");
                }
                ended = true;
            }
        };
    }

    /** A rule of the contract a route broke: kept, so the call fails even where the route catches what is thrown
     *  here ({@link #send}), and thrown into the route as a transport's refusal would be. */
    private IllegalStateException broke(String rule) {
        IllegalStateException breach = new IllegalStateException(rule);
        if (broken == null) {
            broken = breach;
        }
        return breach;
    }

    private void begin(int status, String sent) {
        if (this.status != -1) {
            throw broke("an exchange is answered once: " + this.status + ", then " + status);
        }
        this.status = status;
        this.sent = sent;
    }

    // ---- the same calls through java.net.http's client --------------------------------------------------------------

    /**
     * {@code server}'s routes behind {@link HttpClient}'s own interface, for a test written against it: each request
     * is answered by the routes with no socket ({@link #send}), its URI's host and port not read. A request the routes
     * answer with nothing, or cut short, fails as a closed connection does: an {@link IOException}.
     */
    static HttpClient client(LegendHttpServer server) {
        return new HttpClient() {
            @Override
            public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
                    throws IOException {
                List<String> headers = new ArrayList<>();
                request.headers().map().forEach((name, values) -> values.forEach(v -> headers.add(name + ": " + v)));
                URI uri = request.uri();
                Answered a = Call.send(server, "HTTP/1.1", request.method(),
                        uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery()),
                        request.bodyPublisher().map(Call::bytes).orElse(new byte[0]), headers);
                if (a.outcome() != Outcome.ENDED) {
                    throw new IOException("the routes ended the connection: " + a.outcome(), a.thrown());
                }
                Map<String, List<String>> answered = new LinkedHashMap<>();
                for (String h : a.headers()) {
                    int colon = h.indexOf(": ");
                    answered.computeIfAbsent(h.substring(0, colon), k -> new ArrayList<>()).add(h.substring(colon + 2));
                }
                HttpHeaders responseHeaders = HttpHeaders.of(answered, (k, v) -> true);
                HttpResponse.BodySubscriber<T> subscriber = handler.apply(new HttpResponse.ResponseInfo() {
                    @Override
                    public int statusCode() {
                        return a.status();
                    }

                    @Override
                    public HttpHeaders headers() {
                        return responseHeaders;
                    }

                    @Override
                    public Version version() {
                        return Version.HTTP_1_1;
                    }
                });
                subscriber.onSubscribe(new Flow.Subscription() {
                    @Override
                    public void request(long n) {
                        // the whole body is handed over below
                    }

                    @Override
                    public void cancel() {
                        // nothing to stop
                    }
                });
                subscriber.onNext(List.of(ByteBuffer.wrap(a.body())));
                subscriber.onComplete();
                T body = subscriber.getBody().toCompletableFuture().join();
                return new HttpResponse<>() {
                    @Override
                    public int statusCode() {
                        return a.status();
                    }

                    @Override
                    public HttpRequest request() {
                        return request;
                    }

                    @Override
                    public Optional<HttpResponse<T>> previousResponse() {
                        return Optional.empty();
                    }

                    @Override
                    public HttpHeaders headers() {
                        return responseHeaders;
                    }

                    @Override
                    public T body() {
                        return body;
                    }

                    @Override
                    public Optional<javax.net.ssl.SSLSession> sslSession() {
                        return Optional.empty();
                    }

                    @Override
                    public URI uri() {
                        return uri;
                    }

                    @Override
                    public Version version() {
                        return Version.HTTP_1_1;
                    }
                };
            }

            @Override
            public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                    HttpResponse.BodyHandler<T> handler) {
                throw new UnsupportedOperationException("a route is called on the test's own thread: send");
            }

            @Override
            public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                    HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> pushes) {
                throw new UnsupportedOperationException("a route is called on the test's own thread: send");
            }

            @Override
            public Optional<java.net.CookieHandler> cookieHandler() {
                return Optional.empty();
            }

            @Override
            public Optional<java.time.Duration> connectTimeout() {
                return Optional.empty();
            }

            @Override
            public Redirect followRedirects() {
                return Redirect.NEVER;
            }

            @Override
            public Optional<java.net.ProxySelector> proxy() {
                return Optional.empty();
            }

            @Override
            public javax.net.ssl.SSLContext sslContext() {
                throw new UnsupportedOperationException("no socket, no TLS");
            }

            @Override
            public javax.net.ssl.SSLParameters sslParameters() {
                throw new UnsupportedOperationException("no socket, no TLS");
            }

            @Override
            public Optional<java.net.Authenticator> authenticator() {
                return Optional.empty();
            }

            @Override
            public Version version() {
                return Version.HTTP_1_1;
            }

            @Override
            public Optional<java.util.concurrent.Executor> executor() {
                return Optional.empty();
            }
        };
    }

    /** A request body's bytes: {@code publisher}'s, which hands them over as they are asked for. */
    private static byte[] bytes(HttpRequest.BodyPublisher publisher) {
        ByteArrayOutputStream all = new ByteArrayOutputStream();
        Throwable[] failed = new Throwable[1];
        boolean[] done = new boolean[1];
        publisher.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(ByteBuffer item) {
                byte[] piece = new byte[item.remaining()];
                item.get(piece);
                all.writeBytes(piece);
            }

            @Override
            public void onError(Throwable throwable) {
                failed[0] = throwable;
            }

            @Override
            public void onComplete() {
                done[0] = true;
            }
        });
        if (failed[0] != null || !done[0]) {
            throw new IllegalStateException("a request body that is not handed over at once", failed[0]);
        }
        return all.toByteArray();
    }
}
