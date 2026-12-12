// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * ONE REQUEST AND ITS ANSWER, AS THE SERVER'S ROUTES SEE THEM (the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md, signed off by the user 2026-12-12): the contract between the server's
 * routes ({@link LegendHttpServer}) and what carries them ({@link Transport}). A route reads its request here and
 * writes its answer here, and names no HTTP server; a transport implements this over its own exchange and decides
 * nothing about an answer. Until step 0 every handler spoke the JDK server's exchange directly, so the routes could
 * not be carried by anything else, nor called without a socket.
 *
 * <p>An answer is one of three. {@link #none}: a status and headers, no body. {@link #whole}: a body in one piece,
 * all of it in hand, so a transport can state its length. {@link #stream}: a body sent as it is written, for the
 * server's streamed response
 * ({@code LegendHttpServer.Streamed}, which holds a body's first bytes and so decides which of the three an answer is;
 * {@link LiteV1Api.Response} is what a route writes to, as before). Headers are given before any of the three.
 *
 * <p>How an answer ends is the contract's too. {@link #none} and {@link #whole} end it; a streamed body ends when its
 * stream is closed. <b>A route that fails once its streamed body has begun throws</b>, its stream left open, and the
 * transport then cuts the answer short: the connection ends with no end of the body sent, so no client takes the part
 * for the whole (the Arrow data path's decision 4, accepted by the owner 2026-12-09). A route that throws before any
 * answer has gone is answered by nothing: the transport ends the connection.
 *
 * <p>One exchange is one thread's: the transport calls the routes on a thread of its own, and every method here is
 * called on that thread (PLAN_AND_RESULT Q4: one thread of control a request).
 */
public interface Exchange {

    // ---- what a route reads ---------------------------------------------------------------------------------------

    /** The request's method, as sent ({@code POST}). */
    String method();

    /** The request's path, its percent-escapes decoded. It starts with {@code /}. */
    String path();

    /** The request's path as sent, its percent-escapes kept: a route that decodes its own segments reads this one
     *  (the saved queries: an encoded {@code ../} stays one segment). */
    String rawPath();

    /** The request's query as sent, or null where it has none. */
    @com.legend.base.Nullable String rawQuery();

    /** The first value of the request's header {@code name}, its letters' case not told apart, or null. */
    @com.legend.base.Nullable String header(String name);

    /**
     * The protocol's version, as the request line said it ({@code HTTP/1.1}). The routes read it for one rule: an
     * HTTP/1.0 client's answer is held whole and sent with its length, never streamed, because HTTP/1.0 has no body
     * whose end a client can tell from a cut ({@code LegendHttpServer.Streamed#of}).
     */
    String protocol();

    /** The request's body, to be read once. No limit on its size is part of this contract: a transport reads what
     *  the client sends, as the JDK's server does today, and a limit comes as a setting of the transport that has one
     *  (the serving path's step 2). */
    InputStream body();

    // ---- what a route writes --------------------------------------------------------------------------------------

    /** A header of the answer, added to those given so far; given before the answer goes. */
    void header(String name, String value);

    /** The answer sent with no body: {@code status} and the headers given. The exchange is over. */
    void none(int status) throws IOException;

    /** The answer sent in one piece: {@code status}, the headers given, then {@code body}, all of it in hand, so a
     *  transport can state its length (how a body of no bytes is framed is the transport's own: Jetty's states a
     *  length of zero; the JDK's adapter, until step 2, sent it as chunks with none). The exchange is over. */
    void whole(int status, byte[] body) throws IOException;

    /**
     * A streamed answer begun, its length not known: {@code status} and the headers given are sent, and the body is
     * what is written to the stream handed back, sent as it is written, its end marked when the stream is closed.
     * Closing the stream ends the answer; a route that throws with it open has its answer cut short (this class's
     * comment).
     */
    OutputStream stream(int status) throws IOException;

    /**
     * A streamed answer begun, its length known: as {@link #stream(int)}, with {@code length} stated to the client,
     * the whole body's (the body ended while the server held it: zero for a body of no bytes). Exactly that many
     * bytes are then written, and the stream closed.
     */
    OutputStream stream(int status, long length) throws IOException;
}
