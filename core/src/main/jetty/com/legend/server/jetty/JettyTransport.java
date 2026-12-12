// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server.jetty;

import com.legend.server.Exchange;
import com.legend.server.Transport;
import org.eclipse.jetty.http.HttpException;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.http.UriCompliance;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.CustomRequestLog;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.ErrorHandler;
import org.eclipse.jetty.server.handler.GracefulHandler;
import org.eclipse.jetty.server.handler.QoSHandler;
import org.eclipse.jetty.server.handler.SizeLimitHandler;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;

/**
 * JETTY'S CORE AS THE SERVER'S TRANSPORT (the serving path's step 2, docs/designs/2026-12-11-serving-path.md, signed
 * off by the user 2026-12-12; the choice revalidated against Undertow, Tomcat and Helidon on the user's asking, and
 * ruled the same day: "Jetty yes", docs/records/serving-path-2026-12-11/HOMEWORK.md 14). This module is the only code
 * of the product that names Jetty or slf4j ({@code tools/deps}' {@code SERVER_JARS}); the core names no transport, and
 * is handed this one's {@link #MAKER} by the module's {@link Main}.
 *
 * <p>It carries each request to the server's routes as an {@link Exchange} and sends what they write, deciding nothing
 * about an answer. What is its own, each a setting of a class Jetty ships, at the limits the server's settings name
 * ({@link Transport.Limits}: each a flag, each default read from the machine; the plan's D4):
 * <ul>
 *   <li><b>Threads:</b> one pool of platform threads (a native driver's call would hold a virtual thread's carrier:
 *       the homework's section 14 measured it), sized for the requests that run a query, those of every other route,
 *       the paths answered always, and the acceptor and selectors Jetty takes from the same pool.</li>
 *   <li><b>The requests that run a query</b> ({@link Transport.Binder}'s {@code runs}): {@link QoSHandler} admits
 *       {@link Transport.Limits#queries} at once; one over the limit waits, holding no thread, and none is refused (a
 *       refusal, "busy", is the design's step 6).</li>
 *   <li><b>Every other route</b> (the LSP, compile, plan, the stores): a second {@link QoSHandler}, outside the
 *       first, admits {@link Transport.Limits#control} at once, the others waiting likewise. <b>The paths answered
 *       always</b> ({@code always}: health), a preflight and the transport's own refusals are under neither: the pool
 *       keeps threads no limit can take ({@link #FREE}), so health answers with both limits full.</li>
 *   <li><b>A client that accepts no bytes:</b> the connector's idle timeout is the write stall
 *       ({@link Transport.Listen#stall}): a write that makes no progress that long fails, the route's write throws, and
 *       the answer is cut, so its run lets its database go. A request that only computes is not idle: the idle
 *       listener answers so whenever Jetty asks, which it does only while no read or write is pending (the homework's
 *       section 9).</li>
 *   <li><b>A request's body:</b> {@link SizeLimitHandler}, {@link Transport.Limits#body} bytes on every route,
 *       refused as a 413 that names the limit. <b>Its headers:</b> Jetty's default, 8 KiB.</li>
 *   <li><b>Stop:</b> no new request is taken, those inside are waited for up to {@link Transport.Limits#stop}, then
 *       the connections are closed and the threads interrupted.</li>
 * </ul>
 */
public final class JettyTransport implements Transport {

    /** The module's transport for the server's settings, its limits among them ({@link Transport.Listen}): what
     *  {@link Main} hands the core. */
    public static final Transport.Maker MAKER =
            listen -> (routes, runs, always) -> new JettyTransport(listen, routes, runs, always);

    /** One thread accepts; Jetty's own default of selectors, written out so the pool's size is arithmetic and not a
     *  default read back (the homework's section 11: Jetty takes its acceptors and selectors from the handlers' pool,
     *  and refuses to start with a pool too small for them). */
    private static final int ACCEPTORS = 1;

    private static int selectors() {
        return Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));
    }

    /** The threads no limit can take: for the paths answered always (health), a preflight and the transport's own
     *  refusals, each a moment's work. Two, so one health check never waits for another. */
    private static final int FREE = 2;

    private final Server server;
    private final ServerConnector connector;
    private final QoSHandler queries;
    private final QoSHandler control;

    private JettyTransport(Transport.Listen listen, Transport.Handler routes, List<String> runs, List<String> always)
            throws IOException {
        Transport.Limits limits = listen.limits();
        int selectors = selectors();
        int threads = limits.queries() + limits.control() + FREE + ACCEPTORS + selectors;
        QueuedThreadPool pool = new QueuedThreadPool(threads, Math.min(8, threads));
        pool.setName("legend-http");
        this.server = new Server(pool);

        HttpConfiguration http = new HttpConfiguration();
        // the routes' answers alone: no header of the transport's own beside the date
        http.setSendServerVersion(false);
        // the routes decode a path themselves, as they did under the JDK's server (the saved queries read an encoded
        // "../" as one segment, a refused id): Jetty hands every path over as sent and refuses none as ambiguous
        http.setUriCompliance(UriCompliance.UNSAFE);
        this.connector = new ServerConnector(server, ACCEPTORS, selectors, new HttpConnectionFactory(http));
        connector.setHost(listen.bind().getHostAddress());
        connector.setPort(listen.port());
        connector.setIdleTimeout(listen.stall().toMillis());
        server.addConnector(connector);

        // two limits, neither inside the other's count: a request is under the first if its path runs a query, under
        // the second if it is any other route but one answered always, and under none if it is a preflight
        this.control = admitting(new Routes(routes), limits.control(),
                request -> under(request, runs, always) == Under.CONTROL);
        this.queries = admitting(control, limits.queries(),
                request -> under(request, runs, always) == Under.QUERIES);
        SizeLimitHandler sized = new SizeLimitHandler(limits.body(), -1);
        sized.setHandler(new NeverIdle(queries));
        // the transport's own refusals (a body over the limit, a request line or headers it cannot read) are Jetty's
        // error handler's, in plain text unless the client asks for HTML or JSON; no route writes them
        ErrorHandler refusals = new ErrorHandler();
        refusals.setDefaultResponseMimeType("text/plain");
        server.setErrorHandler(refusals);
        GracefulHandler graceful = new GracefulHandler();
        graceful.setHandler(sized);
        server.setHandler(graceful);
        server.setStopTimeout(limits.stop().toMillis());
        // one line a request, on the logger Jetty's own lines go to (Logs): the method, the path with no query (a
        // query string can carry data), the status, the bytes in and out, the milliseconds
        server.setRequestLog(new CustomRequestLog(Logs::request, "%m %U %s %I %O %{ms}T"));
        try {
            // bound here, where the server is made, so a port in use refuses the start and port() answers at once
            connector.open();
        } catch (IOException | RuntimeException refused) {
            connector.close();
            throw refused;
        }
    }

    /** {@code next} behind a limit of {@code most} of the requests {@code limited} takes, inside at once: one over
     *  it waits, however many wait (a negative count is Jetty's "no limit"; its default refuses the 1025th) and
     *  however long (zero is its "forever"). Nothing is refused before the design's step 6. */
    private static QoSHandler admitting(org.eclipse.jetty.server.Handler next, int most,
            java.util.function.Predicate<Request> limited) {
        QoSHandler admitting = new QoSHandler(next);
        admitting.include(limited);
        admitting.setMaxRequestCount(most);
        admitting.setMaxSuspendedRequestCount(-1);
        admitting.setMaxSuspend(Duration.ZERO);
        return admitting;
    }

    /** Which limit a request is under. */
    private enum Under { QUERIES, CONTROL, NONE }

    /** The limit {@code request} is under, by its path's characters, the rule the routes choose by: the queries' if
     *  it starts with one of {@code runs}; none if it starts with one of {@code always}; else the other routes'. A
     *  preflight is under none (it runs nothing), and neither is a target no route will see. */
    private static Under under(Request request, List<String> runs, List<String> always) {
        if ("OPTIONS".equals(request.getMethod())) {
            return Under.NONE;
        }
        String path;
        try {
            path = target(request).getPath();
        } catch (URISyntaxException unreadable) {
            return Under.NONE;   // refused where the routes would have been called (Routes), running nothing
        }
        if (path == null) {
            return Under.NONE;
        }
        for (String run : runs) {
            if (path.startsWith(run)) {
                return Under.QUERIES;
            }
        }
        for (String free : always) {
            if (path.startsWith(free)) {
                return Under.NONE;
            }
        }
        return Under.CONTROL;
    }

    /** The request's target as {@link URI} reads it: the reading the routes had under the JDK's server, which made a
     *  {@code URI} of the request line's target and handed over its decoded path, its raw path and its raw query. */
    private static URI target(Request request) throws URISyntaxException {
        return new URI(request.getHttpURI().getPathQuery());
    }

    @Override
    public void start() {
        try {
            server.start();
        } catch (Exception failed) {
            throw new IllegalStateException("the server's transport did not start: " + failed.getMessage(), failed);
        }
    }

    /** Stopped: no new request taken, those inside waited for ({@link Transport.Limits#stop}), then the connections
     *  closed and the threads interrupted. A handler inside a native driver's call may not hear the interrupt; it then runs on,
     *  holding its database (as before this transport: the design's step 3 adds the cancel). */
    @Override
    public void stop() {
        try {
            server.stop();
        } catch (Exception failed) {
            throw new IllegalStateException("the server's transport did not stop: " + failed.getMessage(), failed);
        }
    }

    @Override
    public int port() {
        return connector.getLocalPort();
    }

    /** The requests that run a query and wait for a turn now: read by the tests of the limit (and by the design's
     *  step 6, where "busy" is answered). */
    public int waiting() {
        return queries.getSuspendedRequestCount();
    }

    /** The requests of the other routes that wait for a turn now. */
    public int waitingControl() {
        return control.getSuspendedRequestCount();
    }

    /**
     * A request that has arrived is never idle, whatever it waits for: its turn under a limit (so this stands before
     * both {@link QoSHandler}s: a request with no listener is failed by the timeout, and one waiting for a turn has
     * not reached the routes), or its route's computing. Jetty asks only while no read or write
     * is pending; a write that makes no progress, or a body that stops coming, fails by the same timeout without
     * asking (HOMEWORK.md 9).
     */
    private static final class NeverIdle extends org.eclipse.jetty.server.Handler.Wrapper {
        NeverIdle(org.eclipse.jetty.server.Handler next) {
            super(next);
        }

        @Override
        public boolean handle(Request request, Response response, Callback callback) throws Exception {
            request.addIdleTimeoutListener(quiet -> false);
            return super.handle(request, response, callback);
        }
    }

    /** The server's routes as Jetty's handler: each request on one of the pool's threads, start to end. */
    private static final class Routes extends org.eclipse.jetty.server.Handler.Abstract {
        private final Transport.Handler routes;

        Routes(Transport.Handler routes) {
            this.routes = routes;
        }

        @Override
        public boolean handle(Request request, Response response, Callback callback) {
            URI target;
            try {
                target = target(request);
            } catch (URISyntaxException unreadable) {
                // the JDK's server refused such a request line itself, a 400, and no route saw it
                Response.writeError(request, response, callback, 400, "the request's target is no URI");
                return true;
            }
            try {
                routes.handle(new Carried(request, response, target));
                callback.succeeded();
            } catch (Throwable failed) {
                HttpException refusal = refusal(failed);
                if (response.isCommitted()) {
                    // the contract's cut: the answer had begun, so the connection ends with no end of the body
                    callback.failed(failed);
                } else if (refusal != null) {
                    // the transport's own refusal met while the route read its request (a body over the limit, sent
                    // in chunks): answered by its status, with its reason
                    Response.writeError(request, response, callback, refusal.getCode(), refusal.getReason());
                } else {
                    // the contract: a route that throws before any answer is answered by nothing
                    request.getConnectionMetaData().getConnection().getEndPoint().close(failed);
                    callback.failed(failed);
                }
            }
            return true;
        }

        private static @com.legend.base.Nullable HttpException refusal(Throwable failed) {
            for (Throwable t = failed; t != null; t = t.getCause()) {
                if (t instanceof HttpException refused) {
                    return refused;
                }
                if (t.getCause() == t) {
                    break;
                }
            }
            return null;
        }
    }

    /** One of Jetty's requests as the routes' {@link Exchange}: each method Jetty's own call, and nothing decided
     *  here. Every write blocks until Jetty has written it, on the request's own thread. */
    private static final class Carried implements Exchange {
        private final Request request;
        private final Response response;
        private final URI target;

        Carried(Request request, Response response, URI target) {
            this.request = request;
            this.response = response;
            this.target = target;
        }

        @Override
        public String method() {
            return request.getMethod();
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
            return request.getHeaders().get(name);
        }

        @Override
        public String protocol() {
            return request.getConnectionMetaData().getProtocol();
        }

        @Override
        public InputStream body() {
            return Content.Source.asInputStream(request);
        }

        @Override
        public void header(String name, String value) {
            response.getHeaders().add(name, value);
        }

        /** The length stated, zero (Jetty leaves it out where the status allows no body, a 204 or a 304): without
         *  it an answer to a request that asked for the connection's close would state none. */
        @Override
        public void none(int status) throws IOException {
            response.setStatus(status);
            response.getHeaders().put(HttpHeader.CONTENT_LENGTH, 0L);
            Content.Sink.write(response, true, ByteBuffer.allocate(0));
        }

        /** In one piece, its length stated. */
        @Override
        public void whole(int status, byte[] body) throws IOException {
            response.setStatus(status);
            response.getHeaders().put(HttpHeader.CONTENT_LENGTH, (long) body.length);
            Content.Sink.write(response, true, ByteBuffer.wrap(body));
        }

        /** A body of no stated length is chunked, on HTTP/1.1 always: Jetty would end one whose request asked for
         *  the connection's close by that close alone, and a client could not then tell an answer cut short from a
         *  whole one (the contract's cut is the missing last chunk). Naming the encoding is how Jetty is told. On
         *  HTTP/1.0 there are no chunks, and the close ends the body. */
        @Override
        public OutputStream stream(int status) throws IOException {
            response.setStatus(status);
            if (request.getConnectionMetaData().getHttpVersion() == HttpVersion.HTTP_1_1) {
                response.getHeaders().put(HttpHeader.TRANSFER_ENCODING, "chunked");
            }
            return Content.Sink.asOutputStream(response);
        }

        @Override
        public OutputStream stream(int status, long length) throws IOException {
            response.setStatus(status);
            response.getHeaders().put(HttpHeader.CONTENT_LENGTH, length);
            return Content.Sink.asOutputStream(response);
        }
    }
}
