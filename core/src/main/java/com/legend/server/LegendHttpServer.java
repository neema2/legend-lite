package com.legend.server;

import com.legend.queries.FileCubeRecords;
import com.legend.queries.FileRecords;
import com.legend.queries.SavedCubes;
import com.legend.queries.SavedQueries;
import com.legend.json.Json;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Legend Studio Lite HTTP Server.
 *
 * <p>Its routes speak a contract of the server's own ({@link Exchange}) and name no HTTP server (the serving path's
 * step 0, docs/designs/2026-12-11-serving-path.md, signed off by the user 2026-12-12); what carries them is a
 * {@link Transport}, which the core does not name: the shipped one is Jetty's core, in a module of its own that holds
 * the server's {@code main} (the design's step 2, 2026-12-12; the JDK's built-in server until then).
 *
 * Endpoints (lite's own; phase D's D1.0b, 2026-11-12: legend-engine's routes are the edge's, a {@link Mount} the
 * shipped server mounts only when configured -- {@code --engine legend-engine}, a {@link MountProvider} found by
 * ServiceLoader; K2's server half, the user's ruling of 2026-11-18: "Product root, edge opt-in"):
 * - POST /lsp - Handle LSP JSON-RPC messages (diagnostics, completions, etc.)
 * - POST /api/lite/v1/<operation> - lite's own API, v1 ({@link LiteV1Api#route}: the model's and the query's
 *   operations, the model actions, #TS's two; {@code user} from the store)
 * - /api/lite/v1/queries - the saved queries and DataCube's saved pages ({@link SavedQueries}, {@link SavedCubes})
 * - POST /engine/diagram - a class diagram from a Pure model
 * - GET /health - Health check
 *
 * <p>The server's doors (execution plan W0.1, 2026-09-29). It binds the LOOPBACK interface unless
 * {@code LEGEND_LITE_BIND} names another address, and it refuses every request whose {@code Origin}
 * header names a page outside the allow-list (loopback origins, plus {@code LEGEND_LITE_ALLOWED_ORIGINS}).
 * A browser always sends {@code Origin} on a cross-origin POST, including a "simple" text/plain one that
 * skips the CORS preflight, so a web page elsewhere cannot drive a model's connections through this
 * server; a request with no {@code Origin} comes from a local non-browser client. The CORS answer echoes
 * the allowed origin instead of {@code *}. The raw-SQL route {@code /engine/sql} is gone.
 */
public class LegendHttpServer {

    /** What carries the requests to {@link #handle} ({@link Transport}). */
    private final Transport transport;
    /** The routes, each under its path's prefix: filled where the server is made, read by {@link #handle}. */
    private final List<Route> routes = new java.util.ArrayList<>();
    private final PureLspServer lspServer;
    private final Origins origins;
    /** The saved-query store {@code --query-store DIR} names, or null (its calls are then refused). */
    private final @com.legend.base.Nullable SavedQueries queryStore;
    /** DataCube's saved pages, beside the queries ({@code DIR/dataCube}; the program's B6), or null. */
    private final @com.legend.base.Nullable SavedCubes cubeStore;
    /** The product door with its run's parameter values, its file: sources fenced to the folders the server's startup
     *  settings name, none when they name none ({@link #sources}; the user's ruling of 2026-11-10): {@code query/run}'s
     *  ({@link LiteV1Planning#queryRun}; the edge program's H7 and lite's API v1, 2026-11-17). */
    private final LiteV1Planning.Runner liteRunner;
    /**
     * A module of routes the server mounts beside lite's own (phase D's D1.0b, 2026-11-12): everything under its
     * {@link #prefix}, answered by {@link #answer}. Lite's own server mounts none; the shipped binary's root, the edge's
     * ({@code com.legend.edge.EdgeServer}), mounts legend-engine's API (G5: the product names no module of the edge's).
     */
    public interface Routes {
        /** The path prefix it answers under ({@code /api/pure/v1/}). */
        String prefix();

        /** Whether it reads the request's RAW path, decoding its own segments (the saved-query store: an encoded
         *  {@code ../} stays one segment, a refused id); every other module reads the decoded path, as pure/v1's
         *  handler always did (the D part 1 audit's nit, 2026-11-15). */
        default boolean rawPath() {
            return false;
        }

        /** The answer of one request: its method, path, raw query string (or null) and body; a streamed answer's body
         *  written to {@code response} ({@link LiteV1Api.Response}: the Arrow data path's P0, 2026-12-07). */
        LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery, String body,
                LiteV1Api.Response response) throws IOException;
    }

    /** What the server hands a module it mounts: its file fence and its stores. */
    public record Context(String sources, @com.legend.base.Nullable SavedQueries queryStore,
            @com.legend.base.Nullable SavedCubes cubeStore) {
    }

    /**
     * What a mount hands the server, plain data: its {@code modules}, and {@code runs}, the paths under them whose
     * routes run a query on a database (a request's decoded path starts with one). The server hands the paths on to
     * its transport, which bounds how many such requests are inside at once ({@link Transport.Binder},
     * {@link Transport.Limits#queries}: the serving path's step 2, 2026-12-12); nothing else reads them, and no route
     * is chosen by them.
     */
    public record Mounted(List<Routes> modules, List<String> runs) {
        public Mounted {
            modules = List.copyOf(modules);
            runs = List.copyOf(runs);
        }
    }

    /** The modules a server mounts, made from its {@link Context}. */
    @FunctionalInterface
    public interface Mount {
        Mounted routes(Context context);
    }

    /** Lite's own server: no module beside its own routes. */
    public static final Mount LITE = context -> new Mounted(List.of(), List.of());

    /** Lite's own routes that run a query on a database ({@link Mounted#runs}'s meaning): {@code query/run}. */
    static final List<String> RUNS = List.of("/api/lite/v1/query/run");

    /** The paths answered whatever is inside, under no limit of the transport's ({@link Transport.Binder}): health,
     *  which whoever watches the server asks while every turn is taken (the serving path's step 2, D4). */
    static final List<String> ALWAYS = List.of("/health");

    /**
     * The server's routes, carried by the transport {@code transport} binds for them: the one constructor, and it
     * names no HTTP server (the serving path's step 0; since step 2, 2026-12-12, the core holds no transport at all,
     * and the constructors that took a port are gone with the JDK's server). {@code queryStore}: the directory
     * {@code --query-store DIR} names -- the saved queries in it, DataCube's saved pages in its {@code dataCube} --
     * or null, every call of the store's then refused. {@code sources}: the folders a model's file: sources may read
     * ({@link #sources}: {@code any}, {@code none}, or folders separated by the platform's path separator).
     * {@code mount}'s modules are served beside lite's own routes.
     *
     * <p>The settings are checked first, so a folder that is none refuses the start before anything is made. The
     * transport is bound last, once the routes and the mount's modules are made, because it is handed the paths that
     * run a query ({@link Mounted#runs}); until step 2 it was bound before the stores were opened.
     */
    public LegendHttpServer(Origins origins, java.nio.file.@com.legend.base.Nullable Path queryStore, String sources,
            Mount mount, Transport.Binder transport) throws IOException {
        // the folders validated once, where the server starts: a folder that is none refuses the start, never every
        // query after it (the A delta audit's 5, 2026-11-11)
        validateSources(sources);
        this.liteRunner = ConnectionResolver.liteRunner(sources);
        this.lspServer = new PureLspServer();
        this.origins = origins;
        this.queryStore = queryStore == null ? null
                : new SavedQueries(new FileRecords(queryStore), System::currentTimeMillis);
        this.cubeStore = queryStore == null ? null
                : new SavedCubes(new FileCubeRecords(queryStore.resolve("dataCube")), System::currentTimeMillis);
        setupRoutes();
        Mounted mounted = mount.routes(new Context(sources, this.queryStore, this.cubeStore));
        for (Routes module : mounted.modules()) {
            route(module.prefix(), new ModuleHandler(module));
        }
        List<String> runs = new java.util.ArrayList<>(RUNS);
        runs.addAll(mounted.runs());
        this.transport = transport.bind(new Entry(), List.copyOf(runs), ALWAYS);
    }

    /**
     * The pages allowed to call this server: any loopback origin ({@code http[s]://localhost},
     * {@code 127.0.0.1} or {@code [::1]}, any port), plus the exact origins listed.
     */
    public static final class Origins {

        public static final Origins LOOPBACK = new Origins(java.util.Set.of());

        private static final Pattern LOOPBACK_ORIGIN = Pattern.compile(
                "https?://(localhost|127\\.0\\.0\\.1|\\[::1\\])(:[0-9]{1,5})?");

        private final java.util.Set<String> extra;

        private Origins(java.util.Set<String> extra) {
            this.extra = java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(extra));
        }

        /** {@code LEGEND_LITE_ALLOWED_ORIGINS}: comma-separated exact origins, e.g. {@code https://studio.example}. */
        public static Origins fromEnv(@com.legend.base.Nullable String list) {
            if (list == null || list.strip().isEmpty()) {
                return LOOPBACK;
            }
            java.util.Set<String> out = new java.util.LinkedHashSet<>();
            for (String o : list.split(",")) {
                if (!o.strip().isEmpty()) {
                    out.add(o.strip());
                }
            }
            return new Origins(out);
        }

        public boolean allows(String origin) {
            return LOOPBACK_ORIGIN.matcher(origin).matches() || extra.contains(origin);
        }
    }

    /** What answers the requests under one path. The server's own type and not {@link Transport.Handler}: a
     *  transport knows one handler, the server's ({@link #handle}), and which route answers is none of its business. */
    @FunctionalInterface
    private interface RouteHandler {
        void handle(Exchange exchange) throws IOException;
    }

    /** A handler and the prefix of the paths it answers. */
    private record Route(String prefix, RouteHandler handler) {
    }

    /** {@code handler} answers every path that starts with {@code path}, unless a longer route's prefix does too
     *  ({@link #handle}). A path that does not start with {@code /}, or one a route already has, is refused by name,
     *  the server not made (as the JDK's server refused a context: an {@link IllegalArgumentException}). */
    private void route(String path, RouteHandler handler) {
        if (!path.startsWith("/")) {
            throw new IllegalArgumentException("a route's path starts with '/', and this one does not: " + path);
        }
        for (Route r : routes) {
            if (r.prefix().equals(path)) {
                throw new IllegalArgumentException("two routes at one path: " + path);
            }
        }
        routes.add(new Route(path, handler));
    }

    /**
     * THE DOOR'S ENTRY FOR A REQUEST: what the transport is handed, and calls with each exchange. A class and not a
     * method reference, so the one-seam scoreboard reads the transport's call (a method reference's later calls it
     * cannot follow) and holds it against the door's named entries, {@code OneSeamScoreboardTest.DOOR_ENTRIES} (the
     * user, 2026-12-12, of the serving path's one-seam question: "1 - option a").
     */
    private final class Entry implements Transport.Handler {
        @Override
        public void handle(Exchange exchange) throws IOException {
            LegendHttpServer.this.handle(exchange);
        }
    }

    /**
     * ONE REQUEST ANSWERED: what a transport calls ({@link Transport.Handler}), and what a test calls with no socket.
     * The route is the one with the longest prefix the request's decoded path starts with, by its characters and not
     * its segments ({@code /healthz} is health's): the rule the JDK's server chose a context by, and the routes' own
     * since the serving path's step 0. Every route passes the origin check first; a refused origin never reaches a
     * handler. A path under no route is not found; with {@code /} always a route ({@link #setupRoutes}), that is a
     * path that does not start with {@code /}, which the JDK's server answers itself and never hands over.
     */
    void handle(Exchange exchange) throws IOException {
        String path = exchange.path();
        Route chosen = null;
        for (Route r : routes) {
            if (path.startsWith(r.prefix()) && (chosen == null || r.prefix().length() > chosen.prefix().length())) {
                chosen = r;
            }
        }
        if (chosen == null) {
            exchange.none(404);
            return;
        }
        String origin = exchange.header("Origin");
        if (origin != null && !origins.allows(origin)) {
            sendResponse(exchange, 403,
                    "{\"error\":\"origin not allowed: " + Json.escape(origin) + "\"}");
            return;
        }
        chosen.handler().handle(exchange);
    }

    private void setupRoutes() {
        // LSP Protocol - diagnostics, completions, etc.
        route("/lsp", new LspHandler());

        // lite's own API, v1 (lite's API v1 spec §2, 2026-11-17): one POST per operation, /api/lite/v1/<operation>
        // (LiteV1Api.route); legend-engine's pure/v1 routes are the edge's module, mounted by the shipped binary's root
        // (phase D's D1.0b, 2026-11-12; spec §6)
        route("/api/lite/v1/", new LiteHandler(liteRunner));
        // the saved queries and DataCube's saved pages at lite's own route, queries/ (spec §2 and §7: the same store and
        // the same records; the orchestrator's ruling of 2026-11-12: the store is the product's, legend-engine's
        // /api/pure/v1/query the edge's adapter over it)
        route("/api/lite/v1/queries",
                new ModuleHandler(storeRoutes("/api/lite/v1/queries", queryStore, cubeStore)));
        // the current user, the store's (spec §2's user; the orchestrator's Q-b ruling of 2026-11-17)
        route("/api/lite/v1/user", new ModuleHandler(USER));
        route("/engine/diagram", new DiagramHandler());

        // Health check
        route("/health", exchange -> {
            addCorsHeaders(exchange);
            sendResponse(exchange, 200, "{\"status\":\"ok\"}");
        });

        // CORS preflight for all routes
        route("/", exchange -> {
            if ("OPTIONS".equals(exchange.method())) {
                addCorsHeaders(exchange);
                exchange.none(204);
            } else {
                exchange.none(404);
            }
        });
    }

    private class LspHandler implements RouteHandler {
        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.method())) {
                exchange.none(204);
                return;
            }
            if (!"POST".equals(exchange.method())) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                return;
            }
            try {
                String body = readBody(exchange);
                // one message at a time: the LSP server's documents are one map, its handling not made for two threads
                // (the handlers' pool, the Arrow data path's P0, 2026-12-07: an audit of the server's shared state
                // found this map the one race)
                List<String> responses;
                synchronized (lspServer) {
                    responses = lspServer.handleMessage(body);
                }
                if (responses.isEmpty()) {
                    sendResponse(exchange, 204, "");
                } else if (responses.size() == 1) {
                    sendResponse(exchange, 200, responses.get(0));
                } else {
                    sendResponse(exchange, 200, "[" + String.join(",", responses) + "]");
                }
            } catch (Exception e) {
                sendResponse(exchange, 500, "{\"error\":\"" + Json.escape(e.getMessage()) + "\"}");
            }
        }
    }

    /** The store's refusals of a record that does not exist, as the store writes their kind (lower case,
     *  {@code SavedQueries.refused}): lite's {@code notFound}, 404 (the user, 2026-11-17 ~23:31) -- a batch with
     *  missing IDs too, naming them (the orchestrator's ruling, the same night: upstream's 500 is the edge's alone). A
     *  path the store does not serve ({@code NO_SUCH_ROUTE}) is no such record: a malformed request,
     *  {@link #MALFORMED_REQUEST}. */
    private static final java.util.Set<String> MISSING = java.util.Set.of(
            SavedQueries.Refusal.Kind.QUERY_NOT_FOUND.name().toLowerCase(java.util.Locale.ROOT),
            SavedQueries.Refusal.Kind.QUERIES_NOT_FOUND.name().toLowerCase(java.util.Locale.ROOT),
            SavedQueries.Refusal.Kind.VERSION_NOT_FOUND.name().toLowerCase(java.util.Locale.ROOT));

    /** The store's refusals of a malformed request whatever the store's status (upstream's 500 or 404, the edge's
     *  alone): lite's {@code request}, 400 (spec §3; PR #118 fix round, 2026-11-18) -- a path the store does not serve,
     *  a body's field it cannot read, a body it cannot read, a search with no search term. */
    private static final java.util.Set<String> MALFORMED_REQUEST = java.util.Set.of(
            SavedQueries.Refusal.Kind.NO_SUCH_ROUTE.name().toLowerCase(java.util.Locale.ROOT),
            SavedQueries.Refusal.Kind.FIELD_UNREAD.name().toLowerCase(java.util.Locale.ROOT),
            SavedQueries.Refusal.Kind.UNREADABLE.name().toLowerCase(java.util.Locale.ROOT),
            SavedQueries.Refusal.Kind.NO_SEARCH_TERM.name().toLowerCase(java.util.Locale.ROOT));

    /**
     * The saved queries and DataCube's saved pages under {@code prefix} ({@code /dataCube...} the pages, anything else
     * the queries), answered by the stores' own operations ({@link SavedQueries#answer}, {@link SavedCubes#answer}) for
     * the anonymous user, a refusal in lite's one error shape ({@code {kind, message}}, spec §3: {@code internal} for
     * the store's failure, {@code notFound} for a saved query, a version or a saved page that does not exist (the user,
     * 2026-11-17 ~23:31: 404), {@code request} for any other request it refuses -- a malformed request (a path it does
     * not serve, a body or a parameter it cannot read, a search with no term) at 400 whatever the store's status, the
     * kind read from the store's own, never from the status (PR #118 fix round, 2026-11-18): lite's own route. The edge's adapter at legend-engine's path wraps the store in legend-engine's shape
     * from the same typed answers ({@link #storeAnswer}).
     */
    public static Routes storeRoutes(String prefix, @com.legend.base.Nullable SavedQueries queryStore,
            @com.legend.base.Nullable SavedCubes cubeStore) {
        return new Routes() {
            @Override
            public String prefix() {
                return prefix;
            }

            @Override
            public boolean rawPath() {
                return true;
            }

            @Override
            public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                    String body, LiteV1Api.Response response) throws IOException {
                SavedQueries.Answer a = storeAnswer(prefix, queryStore, cubeStore, method, path, rawQuery, body);
                SavedQueries.Refusal refusal = a.refusal();
                if (refusal == null) {
                    return new LiteV1Api.Answer(a.status(), a.json());
                }
                // the store's refusal, its words its own message, its kind the store's own (read from the typed
                // refusal since the one-edition program's L7, C39, 2026-12-03: until then from the JSON the store
                // wrote): lite's shape, the store's status
                String message = String.valueOf(refusal.getMessage());
                String storeKind = refusal.kind() == null ? "" : refusal.kind().name().toLowerCase(java.util.Locale.ROOT);
                // a record missing first, whatever the store's status (a batch's is upstream's 500), answered with its
                // kind's 404; any other refusal its store's status
                if (MISSING.contains(storeKind)) {
                    return new LiteV1Api.Answer(LiteV1Api.Kind.NOT_FOUND.status(),
                            new LiteV1Api.Refusal(LiteV1Api.Kind.NOT_FOUND, message, null, null).json());
                }
                if (MALFORMED_REQUEST.contains(storeKind)) {
                    return new LiteV1Api.Answer(LiteV1Api.Kind.REQUEST.status(),
                            new LiteV1Api.Refusal(LiteV1Api.Kind.REQUEST, message, null, null).json());
                }
                LiteV1Api.Kind kind = a.status() >= 500 ? LiteV1Api.Kind.INTERNAL : LiteV1Api.Kind.REQUEST;
                return new LiteV1Api.Answer(a.status(), new LiteV1Api.Refusal(kind, message, null, null).json());
            }
        };
    }

    /** A store request under {@code prefix} answered by the stores' own operations ({@code /dataCube...} the pages,
     *  anything else the queries) for the anonymous user: their typed answer, which each mount presents -- lite's route
     *  in lite's one error shape ({@link #storeRoutes}), the edge's at legend-engine's path in legend-engine's shape and
     *  words (D1.8; the one-edition program's L7, C39, 2026-12-03: until then the mount handed the store its words). */
    public static SavedQueries.Answer storeAnswer(String prefix, @com.legend.base.Nullable SavedQueries queryStore,
            @com.legend.base.Nullable SavedCubes cubeStore, String method, String path,
            @com.legend.base.Nullable String rawQuery, String body) {
        String rest = path.substring(prefix.length());
        return rest.equals("/dataCube") || rest.startsWith("/dataCube/")
                ? SavedCubes.answer(cubeStore, method, rest.substring("/dataCube".length()), rawQuery, body,
                        SavedQueries.ANONYMOUS)
                : SavedQueries.answer(queryStore, method, rest, rawQuery, body, SavedQueries.ANONYMOUS);
    }

    /** A mounted module's route ({@link Routes}): the CORS preflight answered, the body read RAW, the module's answer
     *  sent with its headers (none for a 204). */
    private static final class ModuleHandler implements RouteHandler {
        private final Routes module;

        ModuleHandler(Routes module) {
            this.module = module;
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.method())) {
                exchange.none(204);
                return;
            }
            String body;
            try (InputStream in = exchange.body()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            // the RAW path for the query store, as its route read it before the modules (main's LegendHttpServer): it
            // decodes its own segments (SavedQueries' and SavedCubes' ids), so an encoded "../" stays one segment, a
            // refused id (#81's saved-pages test); the DECODED path for every other module, as pure/v1's handler read it
            // (the D part 1 audit's nit, 2026-11-15: a percent-encoded pure/v1 path 404ed)
            LiteV1Api.Response response = Streamed.of(exchange);
            LiteV1Api.Answer answer = module.answer(exchange.method(), module.rawPath()
                    ? exchange.rawPath() : exchange.path(), exchange.rawQuery(), body, response);
            if (answer.status() == 204 && !(response instanceof Streamed s && s.opened())) {
                answer.headers().forEach(exchange::header);
                exchange.none(204);
                return;
            }
            respond(exchange, answer, response);
        }
    }

    /**
     * An answer sent: a streamed one's body finished ({@link Streamed}), a held one ({@link LiteV1Api.Buffered}: an
     * HTTP/1.0 client's) and any other in one piece. A streamed answer that failed is answered as its refusal while
     * none of its body has gone, and cut short once some has: the handler throws with its body's stream open, which the
     * transport answers by ending the connection with no end of the body sent ({@link Exchange}; the JDK's server: no
     * terminal chunk, sun.net.httpserver.ServerImpl.Exchange#run), so no HTTP/1.1 client takes the part for the whole
     * (the plan's decision 4, accepted by the owner 2026-12-09: "An explicit end-of-answer status on lite's own API
     * comes later (#171). legend-engine's door keeps the cut, to match its format."). A route that answered
     * {@link LiteV1Api.Answer#written} with no body opened, or opened one and answered a body of its own, is refused by
     * name.
     */
    static void respond(Exchange exchange, LiteV1Api.Answer answer, LiteV1Api.Response response)
            throws IOException {
        if (response instanceof LiteV1Api.Buffered whole) {
            sendWhole(exchange, whole.answer(answer));
            return;
        }
        Streamed streamed = (Streamed) response;
        if (!streamed.opened()) {
            if (answer.isWritten()) {
                throw new IllegalStateException("a route answered that it wrote its body, and opened none");
            }
            sendWhole(exchange, answer);
        } else if (answer.status() == 200) {
            if (!answer.isWritten()) {
                throw new IllegalStateException("a route wrote a body and answered a body of its own too");
            }
            streamed.finish();
        } else if (!streamed.committed()) {
            sendWhole(exchange, answer);
        } else {
            // (no line of the server's own: stderr's prints are frozen until the trace switchboard exists,
            // ObservabilityGuardrailTest; the JDK's server logs the throw at TRACE)
            throw new IOException("the answer failed after its first bytes were sent, cut short (" + answer.status()
                    + "): " + answer.json());
        }
    }

    /** An answer sent in one piece, its headers with it. */
    private static void sendWhole(Exchange exchange, LiteV1Api.Answer answer) throws IOException {
        answer.headers().forEach(exchange::header);
        sendResponse(exchange, answer.status(), answer.body(), answer.contentType());
    }

    /**
     * THE SERVER'S STREAMED RESPONSE (the Arrow data path's P0, docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 4,
     * 2026-12-07): the body held until {@link #HELD} bytes are written, then sent as the route writes it, chunked. A body
     * that ends held is sent whole, its length stated, as any answer is; one whose route fails while it is held is
     * dropped for the refusal ({@link #respond}). The route never closes it: {@link #finish} ends it.
     */
    static final class Streamed extends LiteV1Api.Response {
        /** The bytes held before the answer goes: a failure before them is still answered as a refusal. */
        static final int HELD = 64 * 1024;

        private final Exchange exchange;
        private @com.legend.base.Nullable Body body;

        Streamed(Exchange exchange) {
            this.exchange = exchange;
        }

        /**
         * The response {@code exchange}'s answer is written to: streamed, or held whole for an HTTP/1.0 client. HTTP/1.0
         * has no chunked body, so a streamed body there is ended by closing the connection, and an answer cut short
         * would read as whole (the P0 audit's MUST-FIX 1, 2026-12-07: a proxy speaking HTTP/1.0 to its upstream, nginx's
         * default, would hand its own client the part as the whole). Held whole, it goes with its length, as every
         * answer went before P0. The rule is the routes', whatever carries them ({@link Exchange#protocol}).
         */
        static LiteV1Api.Response of(Exchange exchange) {
            return "HTTP/1.0".equalsIgnoreCase(exchange.protocol()) ? new LiteV1Api.Buffered()
                    : new Streamed(exchange);
        }

        @Override
        public OutputStream open(String contentType, java.util.Map<String, String> headers) {
            if (body != null) {
                throw new IllegalStateException("an answer's body is opened once");
            }
            body = new Body(exchange, contentType, headers);
            return body;
        }

        boolean opened() {
            return body != null;
        }

        boolean committed() {
            return body != null && body.raw != null;
        }

        /** The body ended: what is held sent with its length, or the chunked body's last chunk. */
        void finish() throws IOException {
            java.util.Objects.requireNonNull(body, "no body was opened").finish();
        }
    }

    /** {@link Streamed}'s body: held, then sent. */
    private static final class Body extends OutputStream {
        private final Exchange exchange;
        private final String contentType;
        private final java.util.Map<String, String> headers;
        private final byte[] held = new byte[Streamed.HELD];
        private int count;
        /** The exchange's body, once the answer has gone. */
        private @com.legend.base.Nullable OutputStream raw;

        Body(Exchange exchange, String contentType, java.util.Map<String, String> headers) {
            this.exchange = exchange;
            this.contentType = contentType;
            this.headers = headers;
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            OutputStream out = raw;
            if (out == null) {
                if (count + len <= held.length) {
                    System.arraycopy(b, off, held, count, len);
                    count += len;
                    return;
                }
                // the answer goes: its headers, its length not stated, then what was held
                head();
                raw = exchange.stream(200);
                out = raw;
                out.write(held, 0, count);
                count = 0;
            }
            out.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
            OutputStream out = raw;
            if (out != null) {
                out.flush();
            }
        }

        @Override
        public void close() {
            // the route never closes the body: the server ends it (finish)
        }

        void finish() throws IOException {
            OutputStream out = raw;
            if (out == null) {
                // the body ended while it was held: it goes with its length, as any answer does
                head();
                raw = exchange.stream(200, count);
                out = raw;
                out.write(held, 0, count);
            }
            out.close();
        }

        /** The answer's headers given, before its status and body go ({@link Exchange#stream}; the transport times
         *  each write of the body, so a client that stops reading is cut and the run lets its database go). */
        private void head() {
            exchange.header("Content-Type", contentType);
            headers.forEach(exchange::header);
        }
    }

    /**
     * {@code /api/lite/v1/<operation>}: lite's own API, one POST per operation ({@link LiteV1Api#route}; spec §5), the
     * body read RAW -- a grammar text's line endings are part of its source positions. Any other method is refused in
     * lite's shape, kind {@code request}.
     */
    private static final class LiteHandler implements RouteHandler {
        private final LiteV1Planning.Runner runner;

        LiteHandler(LiteV1Planning.Runner runner) {
            this.runner = runner;
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.method())) {
                exchange.none(204);
                return;
            }
            String body;
            try (InputStream in = exchange.body()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            String path = exchange.path();
            // a streamed answer (query/run's Arrow) written to the response as the run makes it
            LiteV1Api.Response response = Streamed.of(exchange);
            LiteV1Api.Answer answer = "POST".equals(exchange.method())
                    ? LiteV1Api.route(path, body, runner, LiteV1Api.Models.COMPILED, response)
                    : LiteV1Api.refuse(LiteV1Api.Kind.REQUEST, "lite's operations take POST, not "
                            + exchange.method() + ": " + path);
            respond(exchange, answer, response);
        }
    }

    /** Lite's {@code user} operation: {@code {user}}, who the store keeps saved queries for -- its user, the owner of
     *  what is saved (the orchestrator's Q-b ruling of 2026-11-17; spec §2; legend-engine's
     *  {@code /api/server/v1/currentUser} is the edge's). POST, its request none: an empty body, or an empty object. */
    static final Routes USER = new Routes() {
        @Override
        public String prefix() {
            return "/api/lite/v1/user";
        }

        @Override
        public LiteV1Api.Answer answer(String method, String path, @com.legend.base.Nullable String rawQuery,
                String body, LiteV1Api.Response response) {
            if (!"POST".equals(method) || !path.equals(prefix())) {
                return LiteV1Api.refuse(LiteV1Api.Kind.REQUEST, "lite's user operation is POST " + prefix() + ", not "
                        + method + " " + path);
            }
            return LiteV1Api.answer(() -> {
                // strip().isEmpty(), not isBlank(): text the tab writes alike (ArchitectureTest's portable-text rule)
                if (!body.strip().isEmpty()) {
                    LiteV1Api.read(body, "a user request", java.util.Set.of());
                }
                return Json.toCompact(java.util.Map.of("user", SavedQueries.ANONYMOUS));
            });
        }
    };

    /** The CORS answer for an ALLOWED origin (the route's check ran first): it names that origin, never {@code *}. */
    private static void addCorsHeaders(Exchange exchange) {
        String origin = exchange.header("Origin");
        if (origin == null) {
            return;
        }
        exchange.header("Access-Control-Allow-Origin", origin);
        exchange.header("Vary", "Origin");
        exchange.header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        exchange.header("Access-Control-Allow-Headers", "Content-Type");
    }

    /** The request's body as text, each line ended by a line feed (the LSP's and the diagram's routes: lite's own
     *  API and the mounted modules read the body's bytes as they came). */
    private static String readBody(Exchange exchange) throws IOException {
        try (InputStream is = exchange.body();
                BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append("\n");
            }
            return sb.toString();
        }
    }

    private static void sendResponse(Exchange exchange, int status, String body) throws IOException {
        sendResponse(exchange, status, body.getBytes(StandardCharsets.UTF_8), "application/json");
    }

    /** {@code bytes} sent in one piece under {@code status} and {@code contentType} ({@link Exchange#whole}). */
    private static void sendResponse(Exchange exchange, int status, byte[] bytes, String contentType)
            throws IOException {
        exchange.header("Content-Type", contentType);
        exchange.whole(status, bytes);
    }


    /**
     * HTTP handler for /engine/diagram — delegates to DiagramService.
     */
    private class DiagramHandler implements RouteHandler {
        private final DiagramService diagramService = new DiagramService();

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.method())) {
                exchange.none(204);
                return;
            }
            if (!"POST".equals(exchange.method())) {
                sendResponse(exchange, 405, "{\"error\":\"Method not allowed\"}");
                return;
            }

            try {
                String body = readBody(exchange);
                Json.Obj request = Json.parseObject(body);
                String pureSource = request.getStringOr("code", null);

                if (pureSource == null || pureSource.strip().isEmpty()) {
                    sendResponse(exchange, 400, "{\"error\":\"Missing 'code' field\"}");
                    return;
                }

                DiagramService.DiagramData data = diagramService.extract(pureSource);
                String json = diagramService.toJson(data);
                sendResponse(exchange, 200, json);

            } catch (Throwable e) {
                System.err.println("DiagramHandler error: " + e);
                e.printStackTrace(System.err);
                System.err.flush();
                try {
                    sendResponse(exchange, 500, "{\"error\":\"" + Json.escape(e.getMessage()) + "\"}");
                } catch (Throwable ignore) {
                    // response already committed
                }
            }
        }
    }

    /** The fence of a server whose startup settings name no folder: none (the user's ruling of 2026-11-10). */
    public static final String NO_SOURCES = "none";

    /** The server's command line, its {@code --help}. */
    static final String USAGE = """
            legend-lite server: [PORT] [--query-store DIR] [--sources DIR]... [--engine NAME] [--query-log FILE]
                                [--write-stall SECONDS] [--max-queries N] [--max-control N] [--max-body MIB]
                                [--stop-wait SECONDS] [--help]
              PORT                the port to listen on (or $PORT; 8080 by default)
              --query-store DIR   the saved queries' directory (DataCube's saved pages in DIR/dataCube)
              --sources DIR       a folder a model's file: sources may read, repeatable (or $LEGEND_LITE_SOURCE_DIRS,
                                  folders separated by the path separator); 'any' reads every file. With none given the
                                  server reads no file: source: each is refused by name
              --engine NAME       mount the module NAME beside lite's own API: legend-engine
                                  serves legend-engine's /api/pure/v1; none by default, an unknown name refused
              --query-log FILE    append one JSON line per query the server plans from text to FILE: its model, its
                                  query and its runtime's name, as written (a secret written into a model's text is
                                  in the file: a file the server makes is its owner's alone); none by default
              --write-stall SECONDS  cut a streamed answer whose client has accepted no bytes for SECONDS, so its run
                                  lets its database go (20 by default; more than 0 and less than 30; a stalled
                                  client holds its database for about that long, and the requests behind it wait)
              --max-queries N     the most requests that run a query inside at once; one over it waits for a turn
                                  (the machine's processors by default: more finish no sooner on a database in
                                  this process and each holds memory; raise it where queries run on another
                                  machine; 1 to 10000)
              --max-control N     the most requests of every other route inside at once (compile, plan, the LSP,
                                  the stores; the processors by default, 4 at least; 1 to 10000); /health is under
                                  neither limit and always answers
              --max-body MIB      the most a request's body may be, in MiB; one over it is refused, a 413 (64 by
                                  default; 1 to 2047)
              --stop-wait SECONDS how long a stop waits for the requests inside before it ends them (10 by
                                  default; 0 to 3600)
            Environment: LEGEND_LITE_BIND (the listen address, loopback by default), LEGEND_LITE_ALLOWED_ORIGINS (the
            pages beside loopback that may call it), LEGEND_LITE_SOURCE_DIRS (as
            --sources).""";

    /**
     * The folders a model's {@code file:} sources may read, from the server's startup settings (the user's ruling of
     * 2026-11-10: the library reads any file by default, the SERVER fences them to the folders its settings name): each
     * {@code --sources DIR} of {@code args}, else {@code env} ({@code LEGEND_LITE_SOURCE_DIRS}), else none -- every
     * {@code file:} source refused by name until a folder is named. {@code any} widens it to every file.
     */
    static String sources(String[] args, @com.legend.base.Nullable String env) {
        java.util.List<String> dirs = new java.util.ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if ("--sources".equals(args[i]) && i + 1 < args.length) {
                dirs.add(args[++i]);
            }
        }
        if (!dirs.isEmpty()) {
            return dirs.contains("any") ? "any" : String.join(java.io.File.pathSeparator, dirs);
        }
        return env == null || env.strip().isEmpty() ? NO_SOURCES : env.strip();
    }

    /** {@code sources} ({@link #sources}) refused by name where a folder it names is no directory: the server does not
     *  start (the A delta audit's 5, 2026-11-11). */
    static void validateSources(String sources) {
        if (sources.equals("any") || sources.equals(NO_SOURCES)) {
            return;
        }
        for (String d : sources.split(java.util.regex.Pattern.quote(java.io.File.pathSeparator))) {
            if (!d.strip().isEmpty() && !java.nio.file.Files.isDirectory(java.nio.file.Path.of(d.strip()))) {
                throw new IllegalArgumentException("the server's sources folder '" + d.strip() + "' (--sources DIR or"
                        + " LEGEND_LITE_SOURCE_DIRS) is no directory: the server does not start");
            }
        }
    }

    public void start() {
        transport.start();
        System.out.println("Legend HTTP server started on port " + transport.port());
    }

    /** Stopped: its connections closed, its handlers interrupted and waited for ({@link Transport#stop}). */
    public void stop() {
        transport.stop();
    }

    public int getPort() {
        return transport.port();
    }

    /** THE SHIPPED SERVER'S ROOT, BUT ITS TRANSPORT (K2's server half, the user's ruling of 2026-11-18: "Product root,
     *  edge opt-in"): lite's own server, started as {@link #serve} starts one, mounting beside lite's routes only the
     *  module its configuration names ({@link #configured}): none by default. The shipped binary's {@code main} is
     *  the transport module's ({@code com.legend.server.jetty.Main}, the serving path's step 2, 2026-12-12), which
     *  calls this with its own {@code transport}: the core names none. */
    public static void launch(String[] args, Transport.Maker transport) throws IOException {
        Mount mount;
        try {
            mount = configured(engineOf(args));
        } catch (IllegalArgumentException refused) {
            // an engine no module answers: refused by name, the server not started
            System.err.println("ERROR: " + refused.getMessage());
            System.exit(2);
            return;
        }
        serve(args, mount, transport);
    }

    /** The engine the startup settings name: {@code --engine NAME} of {@code args}, else none. */
    static @com.legend.base.Nullable String engineOf(String[] args) {
        for (int i = 0; i < args.length; i++) {
            if ("--engine".equals(args[i])) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("--engine names no engine");
                }
                return args[i + 1];
            }
        }
        return null;
    }

    /** The module {@code engine} names: none ({@link #LITE}) where it names none; else the {@link MountProvider} on the
     *  class path whose {@link MountProvider#engine} it is, found by {@link java.util.ServiceLoader} -- the product
     *  names no module of its own -- an engine none answers refused by name, never served without it. */
    public static Mount configured(@com.legend.base.Nullable String engine) {
        if (engine == null) {
            return LITE;
        }
        List<String> known = new java.util.ArrayList<>();
        for (MountProvider p : java.util.ServiceLoader.load(MountProvider.class)) {
            if (p.engine().equals(engine)) {
                return p.mount();
            }
            known.add(p.engine());
        }
        throw new IllegalArgumentException("no module answers the engine '" + engine + "' (--engine);"
                + " this server carries " + (known.isEmpty() ? "none" : String.join(", ", known)));
    }

    /** A server started from the command line's {@code args} and the environment (the port, {@code --query-store DIR},
     *  {@code --sources DIR}..., {@code LEGEND_LITE_BIND}, {@code LEGEND_LITE_ALLOWED_ORIGINS},
     *  {@code LEGEND_LITE_SOURCE_DIRS}), {@code mount}'s modules beside lite's own routes, carried by the transport
     *  {@code transport} makes for the address, the port, the write stall and the limits the settings name
     *  ({@link Transport.Limits}: each a flag, each default read from the machine). */
    public static void serve(String[] args, Mount mount, Transport.Maker transport) throws IOException {
        int port = 8080;
        String envPort = System.getenv("PORT");
        if (envPort != null && !envPort.strip().isEmpty()) {
            try {
                port = Integer.parseInt(envPort);
            } catch (NumberFormatException e) {
                System.err.println("Invalid PORT env var: " + envPort);
            }
        }
        // arguments: [port] [--query-store DIR] (the saved-query store's directory) [--sources DIR]... (the folders
        // a model's file: sources may read) [--help]
        java.nio.file.Path queryStore = null;
        String writeStall = null;
        String maxQueries = null;
        String maxControl = null;
        String maxBody = null;
        String stopWait = null;
        for (int i = 0; i < args.length; i++) {
            if ("--help".equals(args[i]) || "-h".equals(args[i])) {
                System.out.println(USAGE);
                return;
            }
            if ("--query-store".equals(args[i]) && i + 1 < args.length) {
                queryStore = java.nio.file.Path.of(args[++i]);
            } else if ("--engine".equals(args[i]) && i + 1 < args.length) {
                i++;   // read by main (engineOf), which chose the module to mount
            } else if ("--sources".equals(args[i]) && i + 1 < args.length) {
                i++;   // read by sources(args, ...) below
            } else if ("--write-stall".equals(args[i]) && i + 1 < args.length) {
                // how long a streamed answer's client may accept no bytes before it is cut (Transport.Listen; decision
                // 10, accepted by the owner 2026-12-09); read where the server is made, a value that is no whole
                // number of seconds from 1 to 29 refusing the start by name
                writeStall = args[++i];
            } else if ("--max-queries".equals(args[i]) && i + 1 < args.length) {
                // how much the transport takes in at once (Transport.Limits; the serving path's step 2, D4): read
                // where the server is made, as --write-stall is, a value out of its range refusing the start by name
                maxQueries = args[++i];
            } else if ("--max-control".equals(args[i]) && i + 1 < args.length) {
                maxControl = args[++i];
            } else if ("--max-body".equals(args[i]) && i + 1 < args.length) {
                maxBody = args[++i];
            } else if ("--stop-wait".equals(args[i]) && i + 1 < args.length) {
                stopWait = args[++i];
            } else if ("--query-log".equals(args[i]) && i + 1 < args.length) {
                // the query log (step 9's S11, 2026-11-30): the planner's typed observer heard by the server, which
                // owns the file; off unless named
                QueryLog log = new QueryLog(java.nio.file.Path.of(args[++i]));
                com.legend.planner.PlanningObserver.install(log);
                // every line handed over is written before the process ends (the audit of step 9's S11, 2026-11-30: the
                // log's writer is a thread of its own)
                Runtime.getRuntime().addShutdownHook(new Thread(log::close));
            } else {
                try {
                    port = Integer.parseInt(args[i]);
                } catch (NumberFormatException e) {
                    System.err.println("Invalid port: " + args[i]);
                }
            }
        }

        String bind = System.getenv("LEGEND_LITE_BIND");
        java.net.InetAddress address = bind == null || bind.strip().isEmpty()
                ? java.net.InetAddress.getLoopbackAddress()
                : java.net.InetAddress.getByName(bind);
        if (!address.isLoopbackAddress()) {
            System.err.println("WARNING: LEGEND_LITE_BIND=" + bind + " exposes this server beyond this machine;"
                    + " a caller's model runs its connections' setup SQL on this host.");
        }
        String sources = sources(args, System.getenv("LEGEND_LITE_SOURCE_DIRS"));
        if (sources.equals(NO_SOURCES)) {
            System.err.println("NOTE: no --sources DIR given: a model's file: sources are refused (any widens to every"
                    + " file).");
        }
        LegendHttpServer server;
        Transport.Limits limits;
        try {
            limits = Transport.Limits.named(maxQueries, maxControl, maxBody, stopWait);
            server = new LegendHttpServer(Origins.fromEnv(System.getenv("LEGEND_LITE_ALLOWED_ORIGINS")), queryStore,
                    sources, mount,
                    transport.at(new Transport.Listen(address, port, Transport.Listen.stall(writeStall), limits)));
        } catch (IllegalArgumentException refused) {
            // a startup setting that names no folder, a --write-stall that is no whole number of seconds from 1 to
            // 29, or a limit out of its range: refused by name, the server not started
            System.err.println("ERROR: " + refused.getMessage());
            System.exit(2);
            return;
        }
        server.start();
        // what is in force, said once: each default is read from this machine (Transport.Limits)
        System.out.println("Limits: " + limits.said());

        System.out.println();
        System.out.println("======================================");
        System.out.println("  Legend Studio Lite - Backend Ready");
        System.out.println("======================================");
        System.out.println();
        System.out.println("Endpoints:");
        System.out.println("  POST http://localhost:" + port + "/lsp         - LSP Protocol");
        System.out.println("  POST http://localhost:" + port + "/api/lite/v1/<operation> - legend-lite's own API");
        System.out.println("  POST http://localhost:" + port + "/api/lite/v1/model/check - every compile error");
        System.out.println("  GET  http://localhost:" + port + "/health         - Health check");
        System.out.println();
        System.out.println("Press Ctrl+C to stop");

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
    }
}
