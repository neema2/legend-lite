// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * THE SERVER'S ROUTING, WITH NO SOCKET (the serving path's step 0, docs/designs/2026-12-11-serving-path.md): what
 * became the server's own when its routes left the JDK server's contexts -- which route answers a path, and which
 * routes a server may be made with -- at the cases no socket can ask. The cases a socket can ask are
 * {@code ServerWireTest}'s, each answered the same with and without one.
 */
final class ServerRoutesTest {

    private static LegendHttpServer.Routes at(String prefix) {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return prefix;
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) {
                return new LiteV1Api.Answer(200, "\"" + prefix + " answered " + path + "\"");
            }
        };
    }

    @Test
    @DisplayName("a path under no route is not found: only one that does not start with '/', which no HTTP server"
            + " hands over")
    void aPathUnderNoRoute() throws IOException {
        Call.Answered none = Call.send(Call.lite(), "GET", "nowhere", null, "Origin: " + Wire.ORIGIN);
        assertEquals(404, none.status());
        assertEquals("none", none.sent());
        assertEquals(List.of(), none.headers(), "not found before the origin's check and CORS, as the JDK's server"
                + " answered a path under no context itself");
        assertEquals(Call.Outcome.ENDED, none.outcome());
    }

    @Test
    @DisplayName("the longest prefix the path starts with answers, by its characters: a module mounted under another's"
            + " path is reached, and the other answers the rest")
    void theLongestPrefixAnswers() throws IOException {
        LegendHttpServer server = Call.server(null, LegendHttpServer.NO_SOURCES,
                context -> new LegendHttpServer.Mounted(List.of(at("/a"), at("/a/b"), at("/api/lite/v1/extra")), List.of()));
        assertEquals("\"/a answered /a\"", Call.send(server, "GET", "/a", null).text());
        assertEquals("\"/a answered /ab\"", Call.send(server, "GET", "/ab", null).text());
        assertEquals("\"/a/b answered /a/b\"", Call.send(server, "GET", "/a/b", null).text());
        assertEquals("\"/a/b answered /a/bc/d\"", Call.send(server, "GET", "/a/bc/d", null).text());
        // a module under lite's own API's path is chosen before lite's operations
        assertEquals("\"/api/lite/v1/extra answered /api/lite/v1/extra\"",
                Call.send(server, "POST", "/api/lite/v1/extra", "{}").text());
    }

    @Test
    @DisplayName("a server is not made with a route whose path does not start with '/', or with two routes at one path")
    void routesRefused() {
        IllegalArgumentException noSlash = assertThrows(IllegalArgumentException.class,
                () -> Call.server(null, LegendHttpServer.NO_SOURCES, context -> new LegendHttpServer.Mounted(List.of(at("a")), List.of())));
        assertEquals("a route's path starts with '/', and this one does not: a", noSlash.getMessage());
        IllegalArgumentException twice = assertThrows(IllegalArgumentException.class,
                () -> Call.server(null, LegendHttpServer.NO_SOURCES, context -> new LegendHttpServer.Mounted(List.of(at("/a"), at("/a")), List.of())));
        assertEquals("two routes at one path: /a", twice.getMessage());
        IllegalArgumentException overLites = assertThrows(IllegalArgumentException.class,
                () -> Call.server(null, LegendHttpServer.NO_SOURCES, context -> new LegendHttpServer.Mounted(List.of(at("/health")), List.of())));
        assertEquals("two routes at one path: /health", overLites.getMessage());
    }

    @Test
    @DisplayName("a server made with no socket serves none: starting it is refused by name")
    void noSocketIsNotStarted() throws IOException {
        LegendHttpServer server = Call.lite();
        assertEquals("this server has no socket: its routes are called directly (Call)",
                assertThrows(IllegalStateException.class, server::start).getMessage());
        server.stop();
    }
}
