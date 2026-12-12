// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.legend.server.Wire.request;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * WHAT THE SHIPPED SERVER SENDS FOR LEGEND-ENGINE'S ROUTES, AS A CLIENT'S SOCKET READS IT (the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md): {@link ServerWireTest}'s pins for the edge's mount
 * ({@code com.legend.edge.EdgeServer#UPSTREAM}) -- pure/v1's operations, its execute in JSON and in Arrow, the saved
 * queries at legend-engine's path and its current user -- recorded from the server as it stood before step 0 and
 * unchanged by it. {@link #theShippedServer}'s three lines were written with step 0's last commit; main's server, as
 * it stood before the step, answers the same three (the step's audit ran them, 2026-12-12).
 */
final class EdgeServerWireTest {

    private static LegendHttpServer server;

    /** The same routes with no socket, a store of their own ({@code ServerWireTest}'s). */
    private static LegendHttpServer direct;

    @TempDir
    static Path store;

    @TempDir
    static Path directStore;

    private static final String LAMBDA = "/api/pure/v1/grammar/grammarToJson/lambda";

    private static final String EXECUTE = "/api/pure/v1/execution/execute";

    @BeforeAll
    static void start() throws IOException {
        server = Served.on(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                store, LegendHttpServer.NO_SOURCES, com.legend.edge.EdgeServer.UPSTREAM);
        server.start();
        direct = Call.server(directStore, LegendHttpServer.NO_SOURCES, com.legend.edge.EdgeServer.UPSTREAM);
    }

    @AfterAll
    static void stop() {
        server.stop();
    }

    /** {@code requests} sent in order, their lines ({@link Wire#lines}) the ones pinned; and each answered the same by
     *  the routes with no socket ({@link Call#sameAs}). */
    private static void pinned(String lines, Wire.Request... requests) throws IOException {
        List<Wire.Answer> onTheWire = Wire.answers(server.getPort(), requests);
        assertEquals(lines, Wire.lines(requests, onTheWire));
        for (int i = 0; i < requests.length; i++) {
            Call.sameAs(onTheWire.get(i), requests[i], direct);
        }
    }

    private static Wire.Request get(String target) {
        return request("GET", target);
    }

    private static Wire.Request post(String target, String body) {
        return request("POST", target, body);
    }

    /** legend-engine's execute input for {@link ServerWireTest#PARTIES}: its lambda as the server's own route reads
     *  it, the model as text, the runtime by name. */
    private static String executeInput() throws IOException {
        Wire.Answer lambda = post(LAMBDA, ServerWireTest.PARTIES).send(server.getPort());
        assertEquals("200 OK", lambda.head().split(" \\| ")[0]);
        return "{\"clientVersion\":\"vX_X_X\",\"function\":" + new String(lambda.body(), StandardCharsets.UTF_8)
                + ",\"model\":" + Json.toCompact(Map.of("_type", "text", "code", ServerWireTest.PARTY))
                + ",\"runtime\":{\"_type\":\"runtimePointer\",\"runtime\":\"proj::RT\"}"
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
    }

    @Test
    @DisplayName("the shipped server as the edge makes it (EdgeServer.loopback), started on a socket: lite's routes"
            + " and legend-engine's")
    void theShippedServer() throws IOException {
        LegendHttpServer shipped =
                com.legend.edge.EdgeServer.loopback(0, com.legend.server.jetty.JettyTransport.MAKER);
        shipped.start();
        try {
            assertEquals("""
                    POST /api/lite/v1/model/check => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}
                    GET /api/server/v1/currentUser => 200 OK |  | connection: close, content-type: application/json | length 11 | "anonymous"
                    GET /api/pure/v1/query/q1 => 500 Server Error |  | connection: close, content-type: application/json | length 140 | {"code":-1,"message":"Query store has not been configured properly (legend-lite: start the server with --query-store DIR)","status":"error"}
                    """,
                    Wire.lines(shipped.getPort(), post("/api/lite/v1/model/check", ServerWireTest.A_CLASS),
                            get("/api/server/v1/currentUser"), get("/api/pure/v1/query/q1")));
        } finally {
            shipped.stop();
        }
    }

    @Test
    @DisplayName("pure/v1's operations: POST alone, the path decoded, a refusal in legend-engine's shape; its user")
    void operations() throws IOException {
        pinned("""
                OPTIONS /api/pure/v1/execution/execute, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /api/pure/v1/grammar/grammarToJson/lambda, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":1,"startLine":1}}
                POST /api/pure/v1/grammar/grammarToJson%2Flambda => 200 OK |  | connection: close, content-type: application/json | length 257 | {"_type":"lambda","body":[{"_type":"integer","sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":2,"startLine":1},"value":1}],"parameters":[],"sourceInformation":{"endColumn":2,"endLine":1,"sourceId":"","startColumn":1,"startLine":1}}
                GET /api/pure/v1/execution/generatePlan => 405 Method Not Allowed |  | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}
                POST /api/pure/v1/no/such/route => 404 Not Found |  | connection: close, content-type: application/json | length 109 | {"code":-1,"message":"no such legend-engine API in legend-lite: /api/pure/v1/no/such/route","status":"error"}
                GET /api/server/v1/currentUser, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 11 | "anonymous"
                lite's own route beside them => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}
                """,
                request("OPTIONS", EXECUTE).allowed(), post(LAMBDA, "|1").allowed(),
                post("/api/pure/v1/grammar/grammarToJson%2Flambda", "|1"),
                get("/api/pure/v1/execution/generatePlan"), post("/api/pure/v1/no/such/route", "{}"),
                get("/api/server/v1/currentUser").allowed(),
                post("/api/lite/v1/model/check", ServerWireTest.A_CLASS).as("lite's own route beside them"));
    }

    @Test
    @DisplayName("pure/v1's execute: the rows in legend-engine's JSON, an HTTP/1.0 client's the same")
    void executeInJson() throws IOException {
        String input = executeInput();
        pinned("""
                POST /api/pure/v1/execution/execute, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 652 | {"builder": {"_type":"tdsBuilder","columns":[{"name":"id","type":"Integer","relationalType":"INTEGER"},{"name":"name","type":"String","relationalType":"VARCHAR(1024)"},{"name":"joined","type":"StrictDate","relationalType":"DATE"}]}, "activities": [{"_type":"relational","comment":"-- \\"executionTraceID\\" : \\"(an id)\\"","sql":"SELECT t0.ID AS id, t0.NAME AS name, t0.JOINED AS joined\\nFROM \\"PARTY\\".\\"PARTY\\" AS t0\\nORDER BY t0.ID NULLS LAST"}], "result" : {"columns" : ["id","name","joined"], "rows" : [{"values": [1,"Meridian Capital","2021-03-04"]},{"values": [9223372036854775807,"Halberd Securities","2022-05-06"]}]}}
                POST /api/pure/v1/execution/execute, as HTTP/1.0 => 200 OK |  | content-type: application/json | length 652 | {"builder": {"_type":"tdsBuilder","columns":[{"name":"id","type":"Integer","relationalType":"INTEGER"},{"name":"name","type":"String","relationalType":"VARCHAR(1024)"},{"name":"joined","type":"StrictDate","relationalType":"DATE"}]}, "activities": [{"_type":"relational","comment":"-- \\"executionTraceID\\" : \\"(an id)\\"","sql":"SELECT t0.ID AS id, t0.NAME AS name, t0.JOINED AS joined\\nFROM \\"PARTY\\".\\"PARTY\\" AS t0\\nORDER BY t0.ID NULLS LAST"}], "result" : {"columns" : ["id","name","joined"], "rows" : [{"values": [1,"Meridian Capital","2021-03-04"]},{"values": [9223372036854775807,"Halberd Securities","2022-05-06"]}]}}
                """,
                post(EXECUTE, input).allowed(), post(EXECUTE, input).http10());
    }

    @Test
    @DisplayName("pure/v1's execute in Arrow: the socket carries the route's own bytes, an HTTP/1.0 client's the same")
    void executeInArrow() throws IOException {
        String input = executeInput();
        String asked = "serializationFormat=ARROW_IPC";
        // each run names its own trace, in the answer: the two are compared with every id the same word
        LiteV1Api.Buffered whole = new LiteV1Api.Buffered();
        LiteV1Api.Answer routed = whole.answer(com.legend.edge.PureV1Routes.route(EXECUTE, asked, input,
                com.legend.edge.EdgeServer.runner(LegendHttpServer.NO_SOURCES), LiteV1Api.Models.COMPILED, whole));
        assertEquals(200, routed.status(), routed.json());
        for (Wire.Request arrow : List.of(post(EXECUTE + "?" + asked, input).allowed(),
                post(EXECUTE + "?" + asked, input).http10())) {
            Wire.Answer sent = arrow.send(server.getPort());
            assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | "
                    + (arrow.version().equals("HTTP/1.0") ? "" : "connection: close, ") + "content-type: "
                    + routed.contentType() + ", x-legend-response-format: FormatNotSet | length "
                    + routed.body().length, sent.head(), arrow.label());
            assertArrayEquals(Wire.idsAsWords(routed.body()), Wire.idsAsWords(sent.body()), arrow.label());
            Call.sameAs(sent, arrow, direct);
        }
    }

    @Test
    @DisplayName("the saved queries at legend-engine's path: the one store, legend-engine's shape and words")
    void savedQueries() throws IOException {
        String query = "{\"id\":\"q1\",\"name\":\"one\",\"groupId\":\"demo\",\"artifactId\":\"trading\","
                + "\"versionId\":\"0.0.0\",\"content\":\"|demo::trading::Trade.all()\","
                + "\"executionContext\":{\"_type\":\"explicitExecutionContext\","
                + "\"mapping\":\"demo::trading::TradingMapping\",\"runtime\":\"demo::trading::H2Runtime\"},"
                + "\"taggedValues\":[]}";
        pinned("""
                OPTIONS /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /api/pure/v1/query, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::trading::H2Runtime"},"content":"|demo::trading::Trade.all()","lastUpdatedAt":(a time),"createdAt":(a time),"lastOpenAt":(a time),"deletedAt":null,"validUntil":null,"version":1,"taggedValues":[],"stereotypes":null,"defaultParameterValues":null,"owner":"anonymous","gridConfig":null}
                GET /api/pure/v1/query/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::trading::H2Runtime"},"content":"|demo::trading::Trade.all()","lastUpdatedAt":(a time),"createdAt":(a time),"lastOpenAt":(a time),"deletedAt":null,"validUntil":null,"version":1,"taggedValues":[],"stereotypes":null,"defaultParameterValues":null,"owner":"anonymous","gridConfig":null}
                GET /api/lite/v1/queries/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::trading::H2Runtime"},"content":"|demo::trading::Trade.all()","lastUpdatedAt":(a time),"createdAt":(a time),"lastOpenAt":(a time),"deletedAt":null,"validUntil":null,"version":1,"taggedValues":[],"stereotypes":null,"defaultParameterValues":null,"owner":"anonymous","gridConfig":null}
                GET /api/pure/v1/query/nope => 404 Not Found |  | connection: close, content-type: application/json | length 45 | {"message":"Can't find query with ID 'nope'"}
                GET /api/pure/v1/query/%2E%2E%2Fq1 => 404 Not Found |  | connection: close, content-type: application/json | length 46 | {"message":"Can't find query with ID '../q1'"}
                DELETE /api/pure/v1/query/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                """,
                request("OPTIONS", "/api/pure/v1/query/q1").allowed(),
                post("/api/pure/v1/query", query).allowed(), get("/api/pure/v1/query/q1"),
                get("/api/lite/v1/queries/q1"), get("/api/pure/v1/query/nope"),
                get("/api/pure/v1/query/%2E%2E%2Fq1"), request("DELETE", "/api/pure/v1/query/q1").allowed());
    }
}
