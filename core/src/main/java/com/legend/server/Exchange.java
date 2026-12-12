// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;

/**
 * THE SERVER'S CONTRACT WITH ITS TRANSPORT (the serving path's step 0, docs/designs/2026-12-11-serving-path.md, signed
 * off by the owner 2026-12-12; built ahead of its own pull request by the contributor, with step 5, as an offer:
 * PROPOSED). One request and its one response, as a route sees them, in types core owns: the routes name no transport,
 * and a transport is an adapter of this interface ({@code LegendHttpServer.JdkTransport}, the JDK's server, today). A
 * route's test calls a route with no socket: a {@link Request} in, the response's status, headers and bytes out.
 *
 * <p>A route reads its {@link #request} and answers once, in one of three ways: with no body ({@link #sendEmpty}), with
 * a whole body of a stated length ({@link #sendWhole}), or with a body streamed as it is written ({@link
 * #sendStreamed}). Closing the stream that {@link #sendWhole} or {@link #sendStreamed} gives ENDS the answer. A route
 * that throws with its stream open CUTS it: the transport never closes that stream for it, because closing a streamed
 * body sends its end, and a client would then take the part for the whole (the Arrow data path's decision 4, accepted
 * by the owner 2026-12-09). The 64 KiB held before an answer commits, and the HTTP/1.0 client's whole answer, are
 * core's rules above this interface ({@code LegendHttpServer.Streamed}), never a transport's.
 */
public interface Exchange {

    /**
     * What a route reads.
     *
     * @param method   the request's method, as sent ({@code POST})
     * @param path     its path, decoded ({@link java.net.URI#getPath})
     * @param rawPath  its path as sent, still encoded ({@link java.net.URI#getRawPath}): the saved-query store decodes
     *                 its own segments
     * @param rawQuery its query string as sent, or null when it has none
     * @param headers  its headers: a map whose lookup ignores a name's case (the JDK server's {@code Headers}, or a
     *                 {@link java.util.TreeMap} ordered by {@link String#CASE_INSENSITIVE_ORDER}); read through
     *                 {@link #header}
     * @param protocol its protocol and version, as sent ({@code HTTP/1.1})
     * @param body     its body, a stream read once. It has no size limit yet: a request's size is a row of step 2's
     *                 table of limits, and adding a limit here would change what the server answers
     */
    record Request(String method, String path, String rawPath, @com.legend.base.Nullable String rawQuery,
            Map<String, List<String>> headers, String protocol, InputStream body) {

        /** The header {@code name}'s first value, its case ignored, or null when it was not sent. */
        public @com.legend.base.Nullable String header(String name) {
            List<String> values = headers.get(name);
            return values == null || values.isEmpty() ? null : values.get(0);
        }
    }

    /** The request this exchange answers. */
    Request request();

    /** A header of the response, added before the response is sent. */
    void header(String name, String value);

    /** The response sent with {@code status}, its headers and no body, and ended. */
    void sendEmpty(int status) throws IOException;

    /**
     * The response sent with {@code status}, its headers and a body of exactly {@code length} bytes: the stream the
     * route writes them to. Closing the stream ends the answer.
     */
    OutputStream sendWhole(int status, long length) throws IOException;

    /**
     * The response sent with {@code status} and its headers, its body to be written as it comes, of a length not
     * stated: the stream the route writes it to. Closing the stream ends the answer; a route that throws with it open
     * cuts it.
     */
    OutputStream sendStreamed(int status) throws IOException;

    /** A route: one exchange answered on the request's own thread. */
    @FunctionalInterface
    interface Route {
        void handle(Exchange exchange) throws IOException;
    }
}
