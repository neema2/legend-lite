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
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.legend.server.Wire.request;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WHAT THE SERVER SENDS, AS A CLIENT'S SOCKET READS IT (the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md, signed off 2026-12-12): every kind of answer lite's own server gives, each
 * pinned as one line ({@link Wire.Answer#line}): the status, the CORS answer, every other header but the date, how the
 * body is framed, and the body. The lines were recorded from the server as it stood before step 0, when its handlers
 * spoke the JDK server's exchange directly, and step 0 moved the routes onto core's own contract without changing one:
 * that is the step's proof that nothing a client sees moved. The edge's routes are pinned the same way in
 * {@code EdgeServerWireTest}.
 *
 * <p>Some lines are the JDK server's own doing and are pinned as they are, so that the design's step 2 (Jetty in its
 * place) shows each one it changes: an answer to an HTTP/1.0 request says {@code HTTP/1.1}; a status the JDK has no
 * words for (422) has none; an answer with no body states a length of zero unless it is a 204; an empty whole answer
 * goes chunked; an answer to a HEAD states no length; a path is matched by its leading characters, so
 * {@code /healthz} is health's.
 */
final class ServerWireTest {

    private static LegendHttpServer server;

    /** The same routes with no socket ({@link Call}): each pinned request is answered by them too, and the answer is
     *  the one the socket carried ({@link Call#sameAs}). Its saved queries are a store of its own. */
    private static LegendHttpServer direct;

    @TempDir
    static Path store;

    @TempDir
    static Path directStore;

    /** {@code /test/stream?size=N[&fail]}: N bytes of a pattern in 1 KiB writes, then a refusal if asked. */
    private static final LegendHttpServer.Routes STREAM = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/stream";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) throws IOException {
            String[] asked = rawQuery.split("&");
            int size = Integer.parseInt(asked[0].substring("size=".length()));
            OutputStream out = response.open("application/octet-stream", Map.of("X-Test", "streamed"));
            byte[] chunk = new byte[1024];
            for (int at = 0; at < size; at += chunk.length) {
                for (int i = 0; i < chunk.length; i++) {
                    chunk[i] = (byte) (at + i);
                }
                out.write(chunk, 0, Math.min(chunk.length, size - at));
            }
            return switch (asked.length == 1 ? "" : asked[1]) {
                case "" -> LiteV1Api.Answer.written();
                case "fail" -> LiteV1Api.refuse(LiteV1Api.Kind.DATA, "the run failed after " + size + " bytes");
                case "none" -> new LiteV1Api.Answer(204, "");
                case "own" -> new LiteV1Api.Answer(200, "a body of its own");
                default -> throw new IllegalArgumentException(rawQuery);
            };
        }
    };

    /** {@code /test/answer?STATUS[&TEXT]}: a whole answer of that status and text, a header with it. */
    private static final LegendHttpServer.Routes ANSWER = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/answer";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            String[] asked = rawQuery.split("&");
            return new LiteV1Api.Answer(Integer.parseInt(asked[0]), asked.length == 1 ? "" : asked[1], "text/plain",
                    null, Map.of("X-Test", "whole"));
        }
    };

    /** {@code /test/fault?throws} throws; {@code ?unwritten} answers that it wrote a body it never opened. */
    private static final LegendHttpServer.Routes FAULT = new LegendHttpServer.Routes() {
        @Override
        public String prefix() {
            return "/test/fault";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                LiteV1Api.Response response) {
            if ("unwritten".equals(rawQuery)) {
                return LiteV1Api.Answer.written();
            }
            throw new IllegalStateException("the route threw");
        }
    };

    /** What a route was handed, as its answer: the decoded path's module and the raw path's. */
    private static LegendHttpServer.Routes echo(String prefix, boolean raw) {
        return new LegendHttpServer.Routes() {
            @Override
            public String prefix() {
                return prefix;
            }

            @Override
            public boolean rawPath() {
                return raw;
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, String rawQuery, String body,
                    LiteV1Api.Response response) {
                Map<String, Object> read = new LinkedHashMap<>();
                read.put("method", method);
                read.put("path", path);
                read.put("query", String.valueOf(rawQuery));
                read.put("body", body);
                return new LiteV1Api.Answer(200, Json.toCompact(read));
            }
        };
    }

    @BeforeAll
    static void start() throws IOException {
        LegendHttpServer.Mount modules = context -> new LegendHttpServer.Mounted(
                List.of(STREAM, ANSWER, FAULT, echo("/test/echo", false), echo("/test/raw", true)), List.of());
        server = Served.on(0, java.net.InetAddress.getLoopbackAddress(), LegendHttpServer.Origins.LOOPBACK,
                store, LegendHttpServer.NO_SOURCES, modules);
        server.start();
        direct = Call.server(directStore, LegendHttpServer.NO_SOURCES, modules);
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

    static final String PARTY = """
            Class proj::Party { id: Integer[1]; name: String[1]; joined: StrictDate[1]; }
            ###Relational
            Database proj::PartyDB ( Schema PARTY ( Table PARTY (ID BIGINT PRIMARY KEY, NAME VARCHAR(200), JOINED DATE) ) )
            ###Mapping
            Mapping proj::PartyMapping
            (
              *proj::Party: Relational
              {
                ~primaryKey ([proj::PartyDB] PARTY.PARTY.ID)
                ~mainTable [proj::PartyDB] PARTY.PARTY
                id: [proj::PartyDB] PARTY.PARTY.ID,
                name: [proj::PartyDB] PARTY.PARTY.NAME,
                joined: [proj::PartyDB] PARTY.PARTY.JOINED
              }
            )
            ###Connection
            RelationalDatabaseConnection proj::Conn { store: proj::PartyDB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime proj::RT { mappings: [ proj::PartyMapping ]; connections: [ proj::PartyDB: [ db: proj::Conn ] ]; }
            ###Data
            Data proj::PartyData
            {
              Relational
              #{
                PARTY.PARTY:
                  'ID,NAME,JOINED\\n1,Meridian Capital,2021-03-04\\n9223372036854775807,Halberd Securities,2022-05-06\\n';
              }#
            }
            """;

    static final String PARTIES = "|proj::Party.all()->project(~[id: p|$p.id, name: p|$p.name, joined: p|$p.joined])"
            + "->sort(~id->ascending())->from(proj::PartyMapping, proj::RT)";

    static String run(String format) {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("model", PARTY);
        request.put("query", Json.parse(com.legend.door.Parse.lambdaJson(PARTIES, false)));
        request.put("runtime", "proj::RT");
        request.put("format", format);
        return Json.toCompact(request);
    }


    static final String A_CLASS = "{\"model\":\"Class a::A { x: Integer[1]; }\"}";

    @Test
    @DisplayName("health, the preflight and a path under no route; a stranger's page is refused before any of them")
    void healthAndNoRoute() throws IOException {
        pinned("""
                GET /health => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                GET /health, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                GET /health, from a stranger's page => 403 Forbidden |  | connection: close, content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}
                HEAD /health => 200 OK |  | connection: close, content-type: application/json | length 15 |\s
                GET /health, as HTTP/1.0 => 200 OK |  | content-type: application/json | length 15 | {"status":"ok"}
                GET /healthz => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                GET /health/x => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                OPTIONS /anything, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                OPTIONS /anything => 204 No Content |  | connection: close | no body |\s
                GET /nothing => 404 Not Found |  | connection: close | length 0 |\s
                POST /nothing, from an allowed page => 404 Not Found |  | connection: close | length 0 |\s
                GET /nothing, from a stranger's page => 403 Forbidden |  | connection: close, content-type: application/json | length 56 | {"error":"origin not allowed: https://attacker.example"}
                POST /api/lite/v1 => 404 Not Found |  | connection: close | length 0 |\s
                """,
                get("/health"), get("/health").allowed(), get("/health").stranger(), request("HEAD", "/health"),
                get("/health").http10(), get("/healthz"), get("/health/x"),
                request("OPTIONS", "/anything").allowed(), request("OPTIONS", "/anything"),
                get("/nothing"), post("/nothing", "{}").allowed(), get("/nothing").stranger(),
                post("/api/lite/v1", "{}"));
    }

    @Test
    @DisplayName("the LSP route: POST alone; a notification answers nothing, a request its result")
    void lsp() throws IOException {
        String shutdown = "{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"shutdown\"}";
        pinned("""
                OPTIONS /lsp, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                GET /lsp, from an allowed page => 405 Method Not Allowed | cors | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}
                POST /lsp, a notification => 204 No Content |  | connection: close, content-type: application/json | no body |\s
                POST /lsp, a request, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}
                POST /lsp, not JSON => 200 OK |  | connection: close, content-type: application/json | length 75 | {"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}
                POST /lspx => 200 OK |  | connection: close, content-type: application/json | length 38 | {"jsonrpc":"2.0","id":7,"result":null}
                """,
                request("OPTIONS", "/lsp").allowed(), get("/lsp").allowed(),
                post("/lsp", "{\"jsonrpc\":\"2.0\",\"method\":\"initialized\",\"params\":{}}").as("POST /lsp, a notification"),
                post("/lsp", shutdown).allowed().as("POST /lsp, a request, from an allowed page"),
                post("/lsp", "not json").as("POST /lsp, not JSON"),
                post("/lspx", shutdown));
    }

    @Test
    @DisplayName("lite's operations: POST alone, the path decoded, a refusal in lite's shape")
    void liteOperations() throws IOException {
        pinned("""
                OPTIONS /api/lite/v1/query/run, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /api/lite/v1/model/check, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 13 | {"errors":[]}
                POST /api/lite/v1/model%2Fcheck => 200 OK |  | connection: close, content-type: application/json | length 13 | {"errors":[]}
                GET /api/lite/v1/query/run => 400 Bad Request |  | connection: close, content-type: application/json | length 91 | {"kind":"request","message":"lite's operations take POST, not GET: /api/lite/v1/query/run"}
                POST /api/lite/v1/nope => 400 Bad Request |  | connection: close, content-type: application/json | length 73 | {"kind":"request","message":"no such legend-lite API: /api/lite/v1/nope"}
                """,
                request("OPTIONS", "/api/lite/v1/query/run").allowed(),
                post("/api/lite/v1/model/check", A_CLASS).allowed(), post("/api/lite/v1/model%2Fcheck", A_CLASS),
                get("/api/lite/v1/query/run"), post("/api/lite/v1/nope", "{}"));
    }

    @Test
    @DisplayName("lite's data route: the rows as JSON and as Arrow, the run's id a header, an HTTP/1.0 client's the same")
    void liteRun() throws IOException {
        pinned("""
                query/run in JSON, from an allowed page => 200 OK | cors | connection: close, content-type: application/json, legend-execution-id: (a run's id) | length 234 | {"shape":"RELATION","columns":[{"name":"id","type":"Integer"},{"name":"name","type":"String"},{"name":"joined","type":"StrictDate"}],"rows":[[1,"Meridian Capital","2021-03-04"],[9223372036854775807,"Halberd Securities","2022-05-06"]]}
                query/run in JSON, as HTTP/1.0 => 200 OK |  | content-type: application/json, legend-execution-id: (a run's id) | length 234 | {"shape":"RELATION","columns":[{"name":"id","type":"Integer"},{"name":"name","type":"String"},{"name":"joined","type":"StrictDate"}],"rows":[[1,"Meridian Capital","2021-03-04"],[9223372036854775807,"Halberd Securities","2022-05-06"]]}
                query/run in CSV => 400 Bad Request |  | connection: close, content-type: application/json | length 82 | {"kind":"request","message":"a query runs in the format json or arrow, not 'csv'"}
                """,
                post("/api/lite/v1/query/run", run("json")).allowed().as("query/run in JSON, from an allowed page"),
                post("/api/lite/v1/query/run", run("json")).http10().as("query/run in JSON, as HTTP/1.0"),
                post("/api/lite/v1/query/run", run("csv")).as("query/run in CSV"));
        // Arrow's bytes are the writer's, pinned where it is tested: here, that the socket carries the route's own
        for (Wire.Request arrow : List.of(post("/api/lite/v1/query/run", run("arrow")).allowed(),
                post("/api/lite/v1/query/run", run("arrow")).http10())) {
            Wire.Answer sent = arrow.send(server.getPort());
            LiteV1Api.Answer routed = Held.route("/api/lite/v1/query/run", run("arrow"),
                    ConnectionResolver.liteRunner(LegendHttpServer.NO_SOURCES), LiteV1Api.Models.COMPILED);
            assertEquals(200, routed.status(), routed.json());
            assertEquals("200 OK | " + (arrow.headers().isEmpty() ? "" : "cors") + " | "
                    + (arrow.version().equals("HTTP/1.0") ? "" : "connection: close, ") + "content-type: "
                    + routed.contentType() + ", legend-execution-id: (a run's id) | length " + routed.body().length,
                    sent.head(), arrow.label());
            assertArrayEquals(routed.body(), sent.body(), arrow.label());
            Call.sameAs(sent, arrow, direct);
        }
    }

    @Test
    @DisplayName("lite's user operation: POST at its own path alone")
    void user() throws IOException {
        pinned("""
                OPTIONS /api/lite/v1/user, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /api/lite/v1/user, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 20 | {"user":"anonymous"}
                GET /api/lite/v1/user => 400 Bad Request |  | connection: close, content-type: application/json | length 105 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not GET /api/lite/v1/user"}
                POST /api/lite/v1/userx => 400 Bad Request |  | connection: close, content-type: application/json | length 107 | {"kind":"request","message":"lite's user operation is POST /api/lite/v1/user, not POST /api/lite/v1/userx"}
                """,
                request("OPTIONS", "/api/lite/v1/user").allowed(), post("/api/lite/v1/user", "").allowed(),
                get("/api/lite/v1/user"), post("/api/lite/v1/userx", ""));
    }

    @Test
    @DisplayName("the saved queries: the raw path read, a record deleted answers no body")
    void savedQueries() throws IOException {
        String query = "{\"id\":\"q1\",\"name\":\"one\",\"groupId\":\"demo\",\"artifactId\":\"trading\","
                + "\"versionId\":\"0.0.0\",\"content\":\"|demo::trading::Trade.all()\","
                + "\"executionContext\":{\"_type\":\"explicitExecutionContext\","
                + "\"mapping\":\"demo::trading::TradingMapping\",\"runtime\":\"demo::trading::H2Runtime\"},"
                + "\"taggedValues\":[]}";
        pinned("""
                OPTIONS /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /api/lite/v1/queries, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::trading::H2Runtime"},"content":"|demo::trading::Trade.all()","lastUpdatedAt":(a time),"createdAt":(a time),"lastOpenAt":(a time),"deletedAt":null,"validUntil":null,"version":1,"taggedValues":[],"stereotypes":null,"defaultParameterValues":null,"owner":"anonymous","gridConfig":null}
                GET /api/lite/v1/queries/q1 => 200 OK |  | connection: close, content-type: application/json | length 538 | {"id":"q1","name":"one","description":null,"groupId":"demo","artifactId":"trading","versionId":"0.0.0","originalVersionId":null,"executionContext":{"_type":"explicitExecutionContext","mapping":"demo::trading::TradingMapping","runtime":"demo::trading::H2Runtime"},"content":"|demo::trading::Trade.all()","lastUpdatedAt":(a time),"createdAt":(a time),"lastOpenAt":(a time),"deletedAt":null,"validUntil":null,"version":1,"taggedValues":[],"stereotypes":null,"defaultParameterValues":null,"owner":"anonymous","gridConfig":null}
                GET /api/lite/v1/queries/nope => 404 Not Found |  | connection: close, content-type: application/json | length 64 | {"kind":"notFound","message":"no saved query has the ID 'nope'"}
                GET /api/lite/v1/queries/%2E%2E%2Fq1 => 404 Not Found |  | connection: close, content-type: application/json | length 65 | {"kind":"notFound","message":"no saved query has the ID '../q1'"}
                DELETE /api/lite/v1/queries/q1, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                DELETE /api/lite/v1/queries/q1 => 404 Not Found |  | connection: close, content-type: application/json | length 62 | {"kind":"notFound","message":"no saved query has the ID 'q1'"}
                """,
                request("OPTIONS", "/api/lite/v1/queries/q1").allowed(),
                post("/api/lite/v1/queries", query).allowed(), get("/api/lite/v1/queries/q1"),
                get("/api/lite/v1/queries/nope"), get("/api/lite/v1/queries/%2E%2E%2Fq1"),
                request("DELETE", "/api/lite/v1/queries/q1").allowed(), request("DELETE", "/api/lite/v1/queries/q1"));
    }

    @Test
    @DisplayName("the diagram route: POST alone, its failures in its own shape")
    void diagram() throws IOException {
        pinned("""
                OPTIONS /engine/diagram, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                GET /engine/diagram => 405 Method Not Allowed |  | connection: close, content-type: application/json | length 30 | {"error":"Method not allowed"}
                POST /engine/diagram, no code => 400 Bad Request |  | connection: close, content-type: application/json | length 32 | {"error":"Missing 'code' field"}
                POST /engine/diagram, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 200 | {"classes":[{"id":"a::A","name":"A","package":"a","stereotype":"","description":"","tags":[],"properties":[{"name":"x","type":"Integer","multiplicity":"[1]"}]}],"associations":[],"generalisations":[]}
                POST /engine/diagram, not JSON => 500 Server Error |  | connection: close, content-type: application/json | length 49 | {"error":"Expected null literal at line 1 col 1"}
                """,
                request("OPTIONS", "/engine/diagram").allowed(), get("/engine/diagram"),
                post("/engine/diagram", "{}").as("POST /engine/diagram, no code"),
                post("/engine/diagram", "{\"code\":\"Class a::A { x: Integer[1]; }\"}").allowed(),
                post("/engine/diagram", "not json").as("POST /engine/diagram, not JSON"));
    }

    @Test
    @DisplayName("a streamed body: whole with its length while the server holds it, chunked past that; a failure the"
            + " refusal while held; an HTTP/1.0 client's held whole")
    void aStreamedBody() throws IOException {
        pinned("""
                OPTIONS /test/stream?size=10, from an allowed page => 204 No Content | cors | connection: close | no body |\s
                POST /test/stream?size=0 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | length 0 |\s
                POST /test/stream?size=10000, from an allowed page => 200 OK | cors | connection: close, content-type: application/octet-stream, x-test: streamed | length 10000 | (10000 bytes, crc32 d1ffc4fc)
                POST /test/stream?size=65536 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | length 65536 | (65536 bytes, crc32 b11de6a1)
                POST /test/stream?size=65537 => 200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed | chunked, whole | (65537 bytes, crc32 73626115)
                POST /test/stream?size=327803, from an allowed page => 200 OK | cors | connection: close, content-type: application/octet-stream, x-test: streamed | chunked, whole | (327803 bytes, crc32 a204c5fa)
                POST /test/stream?size=10000&fail, from an allowed page => 422 Unprocessable Entity | cors | connection: close, content-type: application/json | length 60 | {"kind":"data","message":"the run failed after 10000 bytes"}
                POST /test/stream?size=100&none => 204 No Content |  | connection: close, content-type: application/json | no body |\s
                POST /test/stream?size=0, as HTTP/1.0 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | length 0 |\s
                POST /test/stream?size=327803, as HTTP/1.0 => 200 OK |  | content-type: application/octet-stream, x-test: streamed | length 327803 | (327803 bytes, crc32 a204c5fa)
                POST /test/stream?size=327803&fail, as HTTP/1.0 => 422 Unprocessable Entity |  | content-type: application/json | length 61 | {"kind":"data","message":"the run failed after 327803 bytes"}
                """,
                request("OPTIONS", "/test/stream?size=10").allowed(),
                post("/test/stream?size=0", ""), post("/test/stream?size=10000", "").allowed(),
                post("/test/stream?size=65536", ""), post("/test/stream?size=65537", ""),
                post("/test/stream?size=327803", "").allowed(),
                post("/test/stream?size=10000&fail", "").allowed(), post("/test/stream?size=100&none", ""),
                post("/test/stream?size=0", "").http10(), post("/test/stream?size=327803", "").http10(),
                post("/test/stream?size=327803&fail", "").http10());
    }

    @Test
    @DisplayName("a streamed body that fails once some of it has gone is cut: no terminal chunk, whatever the route"
            + " then answered")
    void aStreamedBodyCut() throws IOException {
        for (String after : List.of("fail", "none", "own")) {
            Wire.Answer cut = post("/test/stream?size=196608&" + after, "").send(server.getPort());
            assertEquals("200 OK |  | connection: close, content-type: application/octet-stream, x-test: streamed"
                    + " | chunked, cut",
                    cut.head(), after);
            // what came is what the route wrote before it failed, no more: Jetty sends each write as it is made, so
            // every byte of them arrives (the JDK's server kept the last in its chunk buffer, and they never came);
            // the cut is the last chunk that never comes, pinned above
            assertTrue(cut.body().length >= LegendHttpServer.Streamed.HELD && cut.body().length <= 196608,
                    after + ": " + cut.body().length + " bytes came");
            // with no socket the routes say the same, and how: every byte written, then a throw with the body open
            Wire.Request asked = post("/test/stream?size=196608&" + after, "");
            Call.sameAs(cut, asked, direct);
            Call.Answered said = Call.send(direct, asked);
            assertEquals("stream", said.sent(), after);
            assertEquals(196608, said.body().length, after);
            assertTrue(said.thrown() != null, after + ": a cut answer is a route's throw");
        }
        pinned("""
                the server goes on serving => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                """,
                get("/health").as("the server goes on serving"));
    }

    @Test
    @DisplayName("a whole answer: its headers with it, none of a body under a 204")
    void aWholeAnswer() throws IOException {
        pinned("""
                GET /test/answer?200&hello, from an allowed page => 200 OK | cors | connection: close, content-type: text/plain, x-test: whole | length 5 | hello
                GET /test/answer?200 => 200 OK |  | connection: close, content-type: text/plain, x-test: whole | length 0 |\s
                GET /test/answer?404&gone => 404 Not Found |  | connection: close, content-type: text/plain, x-test: whole | length 4 | gone
                GET /test/answer?204, from an allowed page => 204 No Content | cors | connection: close, x-test: whole | no body |\s
                GET /test/answer?204&ignored => 204 No Content |  | connection: close, x-test: whole | no body |\s
                HEAD /test/answer?200&hello => 200 OK |  | connection: close, content-type: text/plain, x-test: whole | length 5 |\s
                GET /test/answer?200, as HTTP/1.0 => 200 OK |  | content-type: text/plain, x-test: whole | length 0 |\s
                """,
                get("/test/answer?200&hello").allowed(), get("/test/answer?200"), get("/test/answer?404&gone"),
                get("/test/answer?204").allowed(), get("/test/answer?204&ignored"),
                request("HEAD", "/test/answer?200&hello"), get("/test/answer?200").http10());
    }

    @Test
    @DisplayName("a route that throws, or answers what it did not do, is answered by nothing: the connection closes")
    void aRouteThatFails() throws IOException {
        pinned("""
                GET /test/fault?throws => (no answer) |  |  | nothing |\s
                GET /test/fault?unwritten => (no answer) |  |  | nothing |\s
                POST /test/stream?size=100&own => (no answer) |  |  | nothing |\s
                the server goes on serving => 200 OK |  | connection: close, content-type: application/json | length 15 | {"status":"ok"}
                """,
                get("/test/fault?throws"), get("/test/fault?unwritten"), post("/test/stream?size=100&own", ""),
                get("/health").as("the server goes on serving"));
    }

    @Test
    @DisplayName("what a route reads: the method, the path decoded or as sent, the query as sent, the body's bytes")
    void whatARouteReads() throws IOException {
        pinned("""
                PUT /test/echo/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 95 | {"method":"PUT","path":"/test/echo/a b/c","query":"x=%20y&z","body":"line one\\r\\nline two\\né"}
                DELETE /test/raw/a%20b%2Fc?x=%20y&z, from an allowed page => 200 OK | cors | connection: close, content-type: application/json | length 77 | {"method":"DELETE","path":"/test/raw/a%20b%2Fc","query":"x=%20y&z","body":""}
                GET /test/echo => 200 OK |  | connection: close, content-type: application/json | length 61 | {"method":"GET","path":"/test/echo","query":"null","body":""}
                """,
                request("PUT", "/test/echo/a%20b%2Fc?x=%20y&z", "line one\r\nline two\n\u00e9").allowed(),
                request("DELETE", "/test/raw/a%20b%2Fc?x=%20y&z", "").allowed(), get("/test/echo"));
    }

    @Test
    @DisplayName("a connection is kept: two requests sent on one are both answered, in order")
    void twoRequestsOnOneConnection() throws IOException {
        String two = "GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
                + "GET /test/answer?200&second HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
        String all = new String(Wire.raw(server.getPort(), two.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1)),
                java.nio.charset.StandardCharsets.ISO_8859_1);
        int first = all.indexOf("HTTP/1.1 200 OK");
        int health = all.indexOf("{\"status\":\"ok\"}");
        int second = all.indexOf("HTTP/1.1 200 OK", first + 1);
        assertTrue(first == 0 && health > first && second > health && all.endsWith("second"), all);
    }
}
