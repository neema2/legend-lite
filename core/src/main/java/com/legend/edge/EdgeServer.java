// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.queries.SavedQueries;
import com.legend.server.LegendHttpServer;
import com.legend.server.LiteV1Api;
import com.legend.server.Transport;

import java.io.IOException;
import java.util.List;

/**
 * THE SHIPPED SERVER'S COMPOSITION ROOT (phase D's D1.0b, the orchestrator's ruling of 2026-11-12): lite's own server
 * ({@link LegendHttpServer}, its own routes) with legend-engine's API mounted beside them, for upstream's clients --
 * the pure/v1 routes ({@link PureV1Routes}, planned and run through the edge's dialects in pure/v1's style, {@link PureText#EDGE_CONNECTION}),
 * the saved-query store under legend-engine's path (an adapter over the product's store, the same one lite's own
 * {@code /api/lite/v1/queries} reaches), and its current user. The product server runs alone without any of it (G5:
 * the edge depends on the product, never the reverse).
 */
public final class EdgeServer {

    private EdgeServer() {
    }

    /** The store's path upstream's clients call (legend-engine's query store). */
    static final String QUERY_STORE = "/api/pure/v1/query";

    /** The pure/v1 routes that run a query on a database ({@link LegendHttpServer.Mounted#runs}: plain data the
     *  server hands its transport, which bounds how many are inside at once): {@code execution/execute}, and the three
     *  test-data routes that take the runner ({@link PureV1Routes#asLegendEngine}). */
    static final List<String> RUNS = List.of(
            PureV1Routes.PREFIX + "execution/execute",
            PureV1Routes.PREFIX + "execution/testDataGeneration/");

    /** legend-engine's API, mounted beside lite's own routes. Its routes answer legend-engine's meaning, with no setting
     *  (the user's ruling of 2026-11-20 ~07:55: {@link PureV1Routes#asLegendEngine}). */
    public static final LegendHttpServer.Mount UPSTREAM = context -> new LegendHttpServer.Mounted(List.of(
            pureV1(runner(context.sources())),
            engineStore(context.queryStore(), context.cubeStore()),
            currentUser()), RUNS);

    /** The run of an upstream execute: the product's door, planned in the edge's dialects, its file: sources fenced
     *  to {@code sources} as the server's own runner fences them. */
    public static Shipped runner(@com.legend.base.Nullable String sources) {
        // planned in the edge's style; a raise says the one catalog's sentence, legend-pure's, as the product's run
        // words it (stage B's BE, 2026-11-21: until then RaisedWords reworded it here)
        return (query, runtime, output) -> com.legend.Execution.runOnProjectDatabases(
                query, runtime, sources, output);
    }

    /** The shipped route's runner, by its type: what an edge golden net that claims to record pure/v1 must run
     *  ({@code PureV1EdgeGoldenTest}; the orchestrator's condition 2 on F31, 2026-11-17). */
    public interface Shipped extends LiteV1Api.Runner {
    }

    /** {@code /api/pure/v1/...}: POST only, as upstream serves it. */
    static LegendHttpServer.Routes pureV1(LiteV1Api.Runner runner) {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return PureV1Routes.PREFIX;
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) {
                if (!"POST".equals(method)) {
                    return new LiteV1Api.Answer(405, "{\"error\":\"Method not allowed\"}");
                }
                return PureV1Routes.route(path, rawQuery, body, runner, LiteV1Api.Models.COMPILED, response);
            }
        };
    }

    /** {@code /api/server/v1/currentUser}: legend-engine's current user, the store's anonymous one. */
    static LegendHttpServer.Routes currentUser() {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return "/api/server/v1/currentUser";
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) {
                return new LiteV1Api.Answer(200, "\"" + SavedQueries.ANONYMOUS + "\"");
            }
        };
    }

    /** The shipped server on {@code port} of the loopback interface, loopback origins only, no saved-query store and no
     *  file: source read: the development server, with legend-engine's API mounted, carried by the transport
     *  {@code transport} makes (the edge names none, as the core names none: the serving path's step 2, 2026-12-12,
     *  which also took this class's {@code main}; the shipped root mounts the edge by {@code --engine legend-engine}). */
    public static LegendHttpServer loopback(int port, Transport.Maker transport) throws IOException {
        return new LegendHttpServer(LegendHttpServer.Origins.LOOPBACK, null, LegendHttpServer.NO_SOURCES, UPSTREAM,
                transport.at(new Transport.Listen(java.net.InetAddress.getLoopbackAddress(), port,
                        Transport.Listen.DEFAULT_STALL, Transport.Limits.named(null, null, null, null))));
    }
    /** The product store's routes at legend-engine's path, each answer in legend-engine's shape and words ({@link
     *  StoreWords#engineAnswer}; J9 of the edge audit, 2026-11-17: the envelope moved here from the product's store;
     *  the one-edition program's L7, C39, 2026-12-03: the words too, from the store's typed refusal). */
    static LegendHttpServer.Routes engineStore(@com.legend.base.Nullable com.legend.queries.SavedQueries queryStore,
            @com.legend.base.Nullable com.legend.queries.SavedCubes cubeStore) {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return QUERY_STORE;
            }

            @Override
            public boolean rawPath() {
                return true;
            }

            @Override
            public com.legend.server.LiteV1Api.Answer answer(String method, String path,
                    @com.legend.base.Nullable String rawQuery, String body, LiteV1Api.Response response) {
                com.legend.queries.SavedQueries.Answer a =
                        LegendHttpServer.storeAnswer(QUERY_STORE, queryStore, cubeStore, method, path, rawQuery, body);
                return new com.legend.server.LiteV1Api.Answer(a.status(), StoreWords.engineAnswer(a));
            }
        };
    }
}
