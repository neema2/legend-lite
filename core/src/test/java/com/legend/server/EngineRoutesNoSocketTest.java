// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LEGEND-ENGINE'S ROUTES WITH NO SOCKET (the serving path's step 0, docs/designs/2026-12-11-serving-path.md: "for each
 * data route, the same bytes with and without a socket"; PROPOSED by the contributor as an offer). The edge's module
 * ({@code EdgeServer.UPSTREAM}) mounted on the server's router and on a started server with the same settings, and each
 * request answered the same by both ({@link ServerRoutesTest#assertAlike}): legend-engine's {@code execute} in JSON and
 * in Arrow, small and past the server's held bytes, over HTTP/1.1 and 1.0, its grammar route, its preflight, a refused
 * origin, a wrong method, its saved-query store and its current user. The edge's test, as it mounts the edge's module.
 */
final class EngineRoutesNoSocketTest {

    /** The bench relation's rows: enough that each answer is past the server's held bytes. */
    private static final int ROWS = 3_000;
    private static final String LOOPBACK_ORIGIN = "http://localhost:3000";

    private static Path dir;
    private static String model;
    private static LegendHttpServer.Router router;
    private static LegendHttpServer server;

    @BeforeAll
    static void setUp() throws Exception {
        dir = Files.createTempDirectory("engine-routes");
        Path database = dir.resolve("bench.duckdb");
        ArrowScorecardTest.generate(database, ROWS);
        model = ArrowScorecardTest.Bench.model(database);
        Path store = Files.createDirectories(dir.resolve("store"));
        router = new LegendHttpServer.Router(LegendHttpServer.Origins.LOOPBACK, store, dir.toString(),
                com.legend.edge.EdgeServer.UPSTREAM, ConnectionResolver.liteRunner(dir.toString()),
                new WriteStall(WriteStall.DEFAULT));
        server = new LegendHttpServer(0, InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK, store,
                dir.toString(), com.legend.edge.EdgeServer.UPSTREAM);
        server.start();
    }

    @AfterAll
    static void tearDown() throws IOException {
        if (server != null) {
            server.stop();
        }
        if (dir != null) {
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    @Test
    @DisplayName("each of legend-engine's routes answers the same status, headers and bytes with no socket as the server"
            + " sends, framed the same way")
    void eachRouteAnswersTheSameWithAndWithoutASocket() throws IOException {
        String all = "|bench::Row.all()->project(~[id: r|$r.id, name: r|$r.name, amount: r|$r.amount, ts: r|$r.ts,"
                + " bucket: r|$r.bucket])->sort(~id->ascending())->from(bench::M, bench::RT)";
        String two = "|bench::Row.all()->project(~[id: r|$r.id, name: r|$r.name])->sort(~id->ascending())->limit(2)"
                + "->from(bench::M, bench::RT)";
        String execute = "/api/pure/v1/execution/execute";
        String arrow = execute + "?serializationFormat=ARROW_IPC";
        int compared = 0;
        for (ServerRoutesTest.Request r : List.of(
                post(execute, execute(all), "HTTP/1.1"),
                post(execute, execute(all), "HTTP/1.0"),
                post(execute, execute(two), "HTTP/1.1"),
                post(arrow, execute(all), "HTTP/1.1"),
                post(arrow, execute(all), "HTTP/1.0"),
                post(execute, execute(all.replace("r|$r.bucket", "r|$r.nope")), "HTTP/1.1"),
                post("/api/pure/v1/grammar/grammarToJson/lambda", two, "HTTP/1.1"),
                new ServerRoutesTest.Request("OPTIONS", execute, LOOPBACK_ORIGIN, "", "HTTP/1.1"),
                new ServerRoutesTest.Request("POST", execute, "https://elsewhere.example", execute(two), "HTTP/1.1"),
                new ServerRoutesTest.Request("POST", execute, LOOPBACK_ORIGIN, execute(two), "HTTP/1.1"),
                ServerRoutesTest.Request.get(execute, null),
                ServerRoutesTest.Request.get("/api/pure/v1/query/nope", null),
                ServerRoutesTest.Request.get("/api/server/v1/currentUser", null))) {
            ServerRoutesTest.assertAlike(r, router, server.getPort());
            compared++;
        }
        assertEquals(13, compared);
    }

    private static ServerRoutesTest.Request post(String target, String body, String version) {
        return new ServerRoutesTest.Request("POST", target, null, body, version);
    }

    /** legend-engine's execute request for {@code query} over the bench model, given as text. */
    private static String execute(String query) {
        Map<String, Object> text = new LinkedHashMap<>();
        text.put("_type", "text");
        text.put("code", model);
        return "{\"clientVersion\":\"vX_X_X\",\"function\":"
                + com.legend.edge.PureV1Routes.grammarToJsonLambda(query, false).json() + ",\"model\":"
                + Json.toCompact(text) + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
    }
}
