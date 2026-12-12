package com.legend.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.legend.queries.FileCubeRecords;
import com.legend.queries.FileRecords;
import com.legend.queries.SavedCubes;
import com.legend.queries.SavedQueries;
import com.legend.json.Json;



import java.io.*;
import java.net.InetSocketAddress;
import java.util.concurrent.Executor;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Legend Studio Lite HTTP Server.
 * 
 * Its transport is the JDK's built-in HTTP server, no external dependency, behind one adapter
 * ({@link JdkTransport}): the routes speak core's own contract ({@link Exchange}; the serving path's step 0,
 * docs/designs/2026-12-11-serving-path.md, PROPOSED by the contributor as an offer) and name no transport.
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

    /** The socket the server listens on, its requests handed to the {@link Router} (the JDK's server: {@link
     * JdkTransport}, the one class that names it since the serving path's step 0). */
    private final JdkTransport transport;
    /**
     * THE HANDLERS' THREADS (the Arrow data path's P0, docs/ARROW_DATA_PATH_PLAN_2026_12_06.md section 4, 2026-12-07):
     * a bounded pool of platform threads, each request's whole run on one of them (one thread of control a request,
     * PLAN_AND_RESULT Q4; RunScope is the thread's). Until then {@code setExecutor(null)}: every request on the JDK
     * server's one dispatcher thread, one at a time. Platform threads, never virtual: a native driver's blocking call
     * would pin a virtual thread's carrier (the plan's section 2, row 2). Each request on a kept database still holds its
     * session's lock ({@code exec.Sessions#locked}); an audit of the server's shared state on that day found one race,
     * the LSP server's documents, serialized below.
     */
    private final java.util.concurrent.ExecutorService handlers = java.util.concurrent.Executors.newFixedThreadPool(
            Math.max(8, 2 * Runtime.getRuntime().availableProcessors()),
            Thread.ofPlatform().name("legend-http-", 0).daemon(true).factory());

    /** How long a handler {@link #stop} waits for, once interrupted: one inside a native driver's call may not hear the
     *  interrupt (the owner's review of the pull request, 2026-12-07: it kept its database after stop returned), nor
     *  may one waiting for a kept database or the system catalog's turn (an uninterruptible wait). */
    private static final long STOP_WAIT_SECONDS = 10;

    /** A streamed answer whose client stops reading is cut ({@link WriteStall}: decision 10, accepted by the owner
     *  2026-12-09: "Every design needs a write deadline; only its mechanism may change."). */
    private final WriteStall stall;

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

    /** The modules a server mounts, made from its {@link Context}. */
    @FunctionalInterface
    public interface Mount {
        List<Routes> routes(Context context);
    }

    /** Lite's own server: no module beside its own routes. */
    public static final Mount LITE = context -> List.of();

    /** On the loopback interface, loopback origins only: the development server, reading no file: source. */
    public LegendHttpServer(int port) throws IOException {
        this(port, java.net.InetAddress.getLoopbackAddress(), Origins.LOOPBACK, null);
    }

    /** {@code queryStore}: the directory {@code --query-store DIR} names -- the saved queries in it, DataCube's saved
     *  pages in its {@code dataCube} -- or null, every call of the store's then refused. No file: source is read. */
    public LegendHttpServer(int port, java.net.InetAddress bind, Origins origins,
            java.nio.file.@com.legend.base.Nullable Path queryStore) throws IOException {
        this(port, bind, origins, queryStore, NO_SOURCES);
    }

    /** {@link #LegendHttpServer(int, java.net.InetAddress, Origins, java.nio.file.Path)}, its file: sources read from
     *  the folders {@code sources} names ({@link #sources}: {@code any}, {@code none}, or folders separated by the
     *  platform's path separator). */
    public LegendHttpServer(int port, java.net.InetAddress bind, Origins origins,
            java.nio.file.@com.legend.base.Nullable Path queryStore, String sources) throws IOException {
        this(port, bind, origins, queryStore, sources, LITE);
    }

    /** {@link #LegendHttpServer(int, java.net.InetAddress, Origins, java.nio.file.Path, String)} with {@code mount}'s
     *  modules beside lite's own routes. */
    public LegendHttpServer(int port, java.net.InetAddress bind, Origins origins,
            java.nio.file.@com.legend.base.Nullable Path queryStore, String sources, Mount mount) throws IOException {
        this(port, bind, origins, queryStore, sources, mount, WriteStall.DEFAULT);
    }

    /** {@link #LegendHttpServer(int, java.net.InetAddress, Origins, java.nio.file.Path, String, Mount)}, a streamed
     *  answer cut once its client has accepted no bytes for {@code writeStall} ({@code --write-stall SECONDS};
     *  {@link WriteStall}). */
    public LegendHttpServer(int port, java.net.InetAddress bind, Origins origins,
            java.nio.file.@com.legend.base.Nullable Path queryStore, String sources, Mount mount,
            java.time.Duration writeStall) throws IOException {
        this.stall = new WriteStall(writeStall);
        // the folders validated once, where the server starts: a folder that is none refuses the start, never every
        // query after it (the A delta audit's 5, 2026-11-11)
        validateSources(sources);
        LiteV1Planning.Runner liteRunner = ConnectionResolver.liteRunner(sources);
        this.transport = new JdkTransport(new InetSocketAddress(bind, port));
        transport.route(new Router(origins, queryStore, sources, mount, liteRunner, stall));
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

    /**
     * THE SERVER'S ROUTES WITH NO TRANSPORT (the serving path's step 0, docs/designs/2026-12-11-serving-path.md;
     * PROPOSED by the contributor as an offer): every request passes the origin check first, and a refused origin never
     * reaches a route; then the route whose path is the longest prefix of the request's decoded path answers it. That
     * is the JDK server's own matching of its contexts, a plain prefix of the decoded path with no dot segments (probed
     * on JDK 21 and 25, 2026-12-12), which it did for this class before the contract, one context a route. A route is
     * added once: a path added twice refuses the server's start, as the JDK server refused a context added twice. The
     * router is made from the server's settings alone, with no socket and no thread of the server's, so a route's test
     * calls a route with a request and reads its response (one place makes it, so the calls into a mounted module's
     * {@link Routes} stay those OneSeamLedgerTest pins).
     */
    static final class Router implements Exchange.Route {
        private final Origins origins;
        /** Each route by its path, in the order added (the matching reads them all; the longest prefix wins). */
        private final java.util.Map<String, Exchange.Route> routes = new java.util.LinkedHashMap<>();

        Router(Origins origins, java.nio.file.@com.legend.base.Nullable Path queryStore, String sources, Mount mount,
                LiteV1Planning.Runner liteRunner, WriteStall stall) {
            this.origins = origins;
            // the saved-query store {@code --query-store DIR} names, or null (its calls are then refused); DataCube's
            // saved pages beside the queries ({@code DIR/dataCube}; the program's B6), or null
            SavedQueries queries = queryStore == null ? null
                    : new SavedQueries(new FileRecords(queryStore), System::currentTimeMillis);
            SavedCubes cubes = queryStore == null ? null
                    : new SavedCubes(new FileCubeRecords(queryStore.resolve("dataCube")), System::currentTimeMillis);
            // LSP Protocol - diagnostics, completions, etc.
            route("/lsp", new LspHandler(new PureLspServer()));

            // lite's own API, v1 (lite's API v1 spec §2, 2026-11-17): one POST per operation, /api/lite/v1/<operation>
            // (LiteV1Api.route); legend-engine's pure/v1 routes are the edge's module, mounted by the shipped binary's
            // root (phase D's D1.0b, 2026-11-12; spec §6). The product door with its run's parameter values, its file:
            // sources fenced to the folders the server's startup settings name, none when they name none (#sources; the
            // user's ruling of 2026-11-10): query/run's (LiteV1Planning#queryRun; the edge program's H7 and lite's API
            // v1, 2026-11-17)
            route("/api/lite/v1/", new LiteHandler(liteRunner, stall));
            // the saved queries and DataCube's saved pages at lite's own route, queries/ (spec §2 and §7: the same
            // store and the same records; the orchestrator's ruling of 2026-11-12: the store is the product's,
            // legend-engine's /api/pure/v1/query the edge's adapter over it)
            route("/api/lite/v1/queries", new ModuleHandler(storeRoutes("/api/lite/v1/queries", queries, cubes),
                    stall));
            // the current user, the store's (spec §2's user; the orchestrator's Q-b ruling of 2026-11-17)
            route("/api/lite/v1/user", new ModuleHandler(USER, stall));
            route("/engine/diagram", new DiagramHandler());

            // Health check
            route("/health", exchange -> {
                addCorsHeaders(exchange);
                sendResponse(exchange, 200, "{\"status\":\"ok\"}");
            });

            // CORS preflight for all routes
            route("/", exchange -> {
                if ("OPTIONS".equals(exchange.request().method())) {
                    addCorsHeaders(exchange);
                    exchange.sendEmpty(204);
                } else {
                    exchange.sendEmpty(404);
                }
            });
            for (Routes module : mount.routes(new Context(sources, queries, cubes))) {
                route(module.prefix(), new ModuleHandler(module, stall));
            }
        }

        private void route(String path, Exchange.Route route) {
            if (routes.putIfAbsent(path, route) != null) {
                throw new IllegalArgumentException("a route is added once, and " + path + " was added twice");
            }
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            String origin = exchange.request().header("Origin");
            if (origin != null && !origins.allows(origin)) {
                sendResponse(exchange, 403,
                        "{\"error\":\"origin not allowed: " + Json.escape(origin) + "\"}");
                return;
            }
            String path = exchange.request().path();
            String best = "";
            Exchange.Route route = null;
            for (java.util.Map.Entry<String, Exchange.Route> r : routes.entrySet()) {
                if (path.startsWith(r.getKey()) && (route == null || r.getKey().length() > best.length())) {
                    best = r.getKey();
                    route = r.getValue();
                }
            }
            // "/" is a route, a prefix of every path the JDK server hands on
            java.util.Objects.requireNonNull(route, "no route answers " + path).handle(exchange);
        }
    }

    private static final class LspHandler implements Exchange.Route {
        private final PureLspServer lspServer;

        LspHandler(PureLspServer lspServer) {
            this.lspServer = lspServer;
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.request().method())) {
                exchange.sendEmpty(204);
                return;
            }
            if (!"POST".equals(exchange.request().method())) {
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
    private static final class ModuleHandler implements Exchange.Route {
        private final Routes module;
        private final WriteStall stall;

        ModuleHandler(Routes module, WriteStall stall) {
            this.module = module;
            this.stall = stall;
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.request().method())) {
                exchange.sendEmpty(204);
                return;
            }
            String body;
            try (InputStream in = exchange.request().body()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            // the RAW path for the query store, as its route read it before the modules (main's LegendHttpServer): it
            // decodes its own segments (SavedQueries' and SavedCubes' ids), so an encoded "../" stays one segment, a
            // refused id (#81's saved-pages test); the DECODED path for every other module, as pure/v1's handler read it
            // (the D part 1 audit's nit, 2026-11-15: a percent-encoded pure/v1 path 404ed)
            LiteV1Api.Response response = Streamed.of(exchange, stall);
            LiteV1Api.Answer answer = module.answer(exchange.request().method(), module.rawPath()
                    ? exchange.request().rawPath() : exchange.request().path(),
                    exchange.request().rawQuery(), body, response);
            if (answer.status() == 204 && !(response instanceof Streamed s && s.opened())) {
                answer.headers().forEach(exchange::header);
                exchange.sendEmpty(204);
                return;
            }
            respond(exchange, answer, response);
        }
    }

    /**
     * An answer sent: a streamed one's body finished ({@link Streamed}), a held one ({@link LiteV1Api.Buffered}: an
     * HTTP/1.0 client's) and any other in one piece. A streamed answer that failed is answered as its refusal while
     * none of its body has gone, and cut short once some has: the handler throws with its write unfinished, and the
     * transport closes the connection with no terminal chunk (the JDK's server:
     * sun.net.httpserver.ServerImpl.Exchange#run; {@link Exchange}), so no HTTP/1.1 client takes the part for the whole
     * (the plan's decision 4, accepted by the owner 2026-12-09: "An explicit end-of-answer status on lite's own API
     * comes later (#171). legend-engine's door keeps the cut, to match its format."). A route that answered {@link
     * LiteV1Api.Answer#written} with no body opened, or opened one and answered a body of its own, is refused by name.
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
     * 2026-12-07): the body held until {@link #HELD} bytes are written, then sent as the route writes it, chunked. A
     * body that ends held is sent whole, its length stated, as any answer is; one whose route fails while it is held is
     * dropped for the refusal ({@link #respond}). The route never closes it: {@link #finish} ends it. Core's, above the
     * transport since the serving path's step 0 ({@link Exchange}): the held bytes and the HTTP/1.0 client's whole
     * answer are what an answer means, never a transport's setting.
     */
    static final class Streamed extends LiteV1Api.Response {
        /** The bytes held before the answer goes: a failure before them is still answered as a refusal. */
        static final int HELD = 64 * 1024;

        private final Exchange exchange;
        private final WriteStall stall;
        private @com.legend.base.Nullable Body body;
        /** The text writer {@link #openText} handed out, flushed by {@link #finish} before the body ends (#171's step 1
         *  as the serving path's step 5: a route that never flushed it would otherwise end its answer short). */
        private java.io.@com.legend.base.Nullable Writer text;

        Streamed(Exchange exchange, WriteStall stall) {
            this.exchange = exchange;
            this.stall = stall;
        }

        /**
         * The response {@code exchange}'s answer is written to: streamed, or held whole for an HTTP/1.0 client. HTTP/1.0
         * has no chunked body, so a streamed body there is ended by closing the connection, and an answer cut short
         * would read as whole (the P0 audit's MUST-FIX 1, 2026-12-07: a proxy speaking HTTP/1.0 to its upstream, nginx's
         * default, would hand its own client the part as the whole). Held whole, it goes with its length, as every
         * answer went before P0.
         */
        static LiteV1Api.Response of(Exchange exchange, WriteStall stall) {
            return "HTTP/1.0".equalsIgnoreCase(exchange.request().protocol()) ? new LiteV1Api.Buffered()
                    : new Streamed(exchange, stall);
        }

        @Override
        public OutputStream open(String contentType, java.util.Map<String, String> headers) {
            if (body != null) {
                throw new IllegalStateException("an answer's body is opened once");
            }
            body = new Body(exchange, contentType, headers, stall);
            return body;
        }

        @Override
        public java.io.Writer openText(String contentType, java.util.Map<String, String> headers) {
            java.io.Writer w = new java.io.OutputStreamWriter(open(contentType, headers), StandardCharsets.UTF_8);
            text = w;
            return w;
        }

        boolean opened() {
            return body != null;
        }

        boolean committed() {
            return body != null && body.raw != null;
        }

        /** The body ended: a text writer's last characters flushed into it, then what is held sent with its length,
         *  or the chunked body's last chunk. */
        void finish() throws IOException {
            Body b = java.util.Objects.requireNonNull(body, "no body was opened");
            java.io.Writer w = text;
            if (w != null) {
                w.flush();
            }
            b.finish();
        }
    }

    /** {@link Streamed}'s body: held, then sent. */
    private static final class Body extends OutputStream {
        private final Exchange exchange;
        private final String contentType;
        private final java.util.Map<String, String> headers;
        private final WriteStall stall;
        private final byte[] held = new byte[Streamed.HELD];
        private int count;
        /** The exchange's body, once the answer has gone. */
        private @com.legend.base.Nullable OutputStream raw;

        Body(Exchange exchange, String contentType, java.util.Map<String, String> headers, WriteStall stall) {
            this.exchange = exchange;
            this.contentType = contentType;
            this.headers = headers;
            this.stall = stall;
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
                // the answer goes: its headers, streamed, then what was held
                out = send(false);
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
                if (count == 0) {
                    // nothing held: the answer goes with no body
                    head();
                    exchange.sendEmpty(200);
                    return;
                }
                out = send(true);
                out.write(held, 0, count);
            }
            out.close();
        }

        /** The answer's status and headers sent, its body whole ({@code whole}: what is held, its length stated) or
         *  streamed. */
        private OutputStream send(boolean whole) throws IOException {
            head();
            OutputStream sent = whole ? exchange.sendWhole(200, count) : exchange.sendStreamed(200);
            // each write timed: a client that stops reading is cut (WriteStall), so the run lets its database go
            raw = stall.watched(sent);
            return raw;
        }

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
    private static final class LiteHandler implements Exchange.Route {
        private final LiteV1Planning.Runner runner;
        private final WriteStall stall;

        LiteHandler(LiteV1Planning.Runner runner, WriteStall stall) {
            this.runner = runner;
            this.stall = stall;
        }

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.request().method())) {
                exchange.sendEmpty(204);
                return;
            }
            String body;
            try (InputStream in = exchange.request().body()) {
                body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            String path = exchange.request().path();
            // a streamed answer (query/run's, in Arrow and, since #171's step 1, in JSON) written to the response as the
            // run makes it
            LiteV1Api.Response response = Streamed.of(exchange, stall);
            LiteV1Api.Answer answer = "POST".equals(exchange.request().method())
                    ? LiteV1Api.route(path, body, runner, LiteV1Api.Models.COMPILED, response)
                    : LiteV1Api.refuse(LiteV1Api.Kind.REQUEST, "lite's operations take POST, not "
                            + exchange.request().method() + ": " + path);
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
    public static void addCorsHeaders(Exchange exchange) {
        String origin = exchange.request().header("Origin");
        if (origin == null) {
            return;
        }
        exchange.header("Access-Control-Allow-Origin", origin);
        exchange.header("Vary", "Origin");
        exchange.header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        exchange.header("Access-Control-Allow-Headers", "Content-Type");
    }

    public static String readBody(Exchange exchange) throws IOException {
        try (InputStream is = exchange.request().body();
                BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append("\n");
            }
            return sb.toString();
        }
    }

    public static void sendResponse(Exchange exchange, int status, String body) throws IOException {
        sendResponse(exchange, status, body, "application/json");
    }

    static void sendResponse(Exchange exchange, int status, String body, String contentType) throws IOException {
        sendResponse(exchange, status, body.getBytes(StandardCharsets.UTF_8), contentType);
    }

    static void sendResponse(Exchange exchange, int status, byte[] bytes, String contentType) throws IOException {
        exchange.header("Content-Type", contentType);
        try (OutputStream os = exchange.sendWhole(status, bytes.length)) {
            os.write(bytes);
        }
    }


    /**
     * HTTP handler for /engine/diagram — delegates to DiagramService.
     */
    private static final class DiagramHandler implements Exchange.Route {
        private final DiagramService diagramService = new DiagramService();

        @Override
        public void handle(Exchange exchange) throws IOException {
            addCorsHeaders(exchange);
            if ("OPTIONS".equals(exchange.request().method())) {
                exchange.sendEmpty(204);
                return;
            }
            if (!"POST".equals(exchange.request().method())) {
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

    /**
     * THE JDK'S SERVER AS AN ADAPTER OF CORE'S CONTRACT (the serving path's step 0,
     * docs/designs/2026-12-11-serving-path.md; PROPOSED by the contributor as an offer): the one class of core that
     * names {@code com.sun.net.httpserver}. It binds a socket, hands every exchange to one {@link Exchange.Route} (the
     * server's router), and maps the contract's three ways to answer onto the JDK's lengths: no body is {@code -1}, a
     * body streamed is {@code 0} (chunked), and a whole body is its length. A whole body of no bytes goes out as a
     * length of {@code 0} too, so the JDK sends an empty chunked body, as the server did before the contract. That is
     * this transport's quirk, kept so no answer changes; another transport states a length of 0.
     *
     * <p>A class of this one, not a file of its own: the transport's call into the routes is then the server's own, as
     * it was while the JDK's server called each route itself. As a class of its own, OneSeamScoreboardTest reads its
     * call as one more way into a mounted module's {@link Routes}, a hook (3 to 4), and that pin rises only on the
     * owner's word: the choice is put to the owner with the offer.
     *
     * <p>The JDK server matches a request to a context by the longest context path that is a plain prefix of the
     * decoded path. One context, {@code /}, takes every request here, and the router matches the same way. A route's
     * throw reaches the JDK server unchanged, and the stream it left open is not closed for it: the server then closes
     * the connection with no terminal chunk, and that is how an answer is cut.
     */
    private static final class JdkTransport {

        private final HttpServer server;

        /** Bound to {@code address}, answering nothing until {@link #route} is called. */
        JdkTransport(InetSocketAddress address) throws IOException {
            this.server = HttpServer.create(address, 0);
        }

        /** Every request answered by {@code route}. */
        void route(Exchange.Route route) {
            server.createContext("/", exchange -> route.handle(new JdkExchange(exchange)));
        }

        /** Started, each request's handler on one of {@code handlers}' threads. */
        void start(Executor handlers) {
            server.setExecutor(handlers);
            server.start();
        }

        /** Stopped: no request accepted, the open connections closed. */
        void stop() {
            server.stop(0);
        }

        int port() {
            return server.getAddress().getPort();
        }

        /** One JDK exchange as core's {@link Exchange}. */
        private static final class JdkExchange implements Exchange {
            private final HttpExchange exchange;
            private final Request request;

            JdkExchange(HttpExchange exchange) {
                this.exchange = exchange;
                this.request = new Request(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                        exchange.getRequestURI().getRawPath(), exchange.getRequestURI().getRawQuery(),
                        exchange.getRequestHeaders(), exchange.getProtocol(), exchange.getRequestBody());
            }

            @Override
            public Request request() {
                return request;
            }

            @Override
            public void header(String name, String value) {
                exchange.getResponseHeaders().add(name, value);
            }

            @Override
            public void sendEmpty(int status) throws IOException {
                exchange.sendResponseHeaders(status, -1);
                exchange.close();
            }

            @Override
            public OutputStream sendWhole(int status, long length) throws IOException {
                exchange.sendResponseHeaders(status, length);
                return exchange.getResponseBody();
            }

            @Override
            public OutputStream sendStreamed(int status) throws IOException {
                exchange.sendResponseHeaders(status, 0);
                return exchange.getResponseBody();
            }
        }
    }

    /** The fence of a server whose startup settings name no folder: none (the user's ruling of 2026-11-10). */
    public static final String NO_SOURCES = "none";

    /** The server's command line, its {@code --help}. */
    static final String USAGE = """
            legend-lite server: [PORT] [--query-store DIR] [--sources DIR]... [--engine NAME] [--query-log FILE]
                                [--write-stall SECONDS] [--help]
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
        stall.start();
        transport.start(handlers);
        System.out.println("Legend HTTP server started on port " + transport.port());
    }

    /** Stopped: its connections closed, its handlers interrupted and waited for, {@link #STOP_WAIT_SECONDS} at most (a
     *  handler inside a native driver's call may not hear the interrupt, and one waiting for a kept database or the
     *  system catalog's turn does not; it then runs on, holding or still waiting for its database). */
    public void stop() {
        transport.stop();
        stall.stop();
        handlers.shutdownNow();
        try {
            handlers.awaitTermination(STOP_WAIT_SECONDS, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public int getPort() {
        return transport.port();
    }

    /** THE SHIPPED SERVER'S ROOT (K2's server half, the user's ruling of 2026-11-18: "Product root, edge opt-in"): lite's
     *  own server, started as {@link #serve} starts one, mounting beside lite's routes only the module its configuration
     *  names ({@link #configured}): none by default. */
    public static void main(String[] args) throws IOException {
        Mount mount;
        try {
            mount = configured(engineOf(args));
        } catch (IllegalArgumentException refused) {
            // an engine no module answers: refused by name, the server not started
            System.err.println("ERROR: " + refused.getMessage());
            System.exit(2);
            return;
        }
        serve(args, mount);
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
     *  {@code LEGEND_LITE_SOURCE_DIRS}), {@code mount}'s modules beside lite's own routes: lite's own main, and the
     *  shipped binary's root, the edge's. */
    public static void serve(String[] args, Mount mount) throws IOException {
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
                // how long a streamed answer's client may accept no bytes before it is cut (WriteStall; decision 10,
                // accepted by the owner 2026-12-09); read where the server is made, a value that is no whole number
                // of seconds from 1 to 29 refusing the start by name
                writeStall = args[++i];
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
        try {
            server = new LegendHttpServer(port, address,
                    Origins.fromEnv(System.getenv("LEGEND_LITE_ALLOWED_ORIGINS")), queryStore, sources, mount,
                    WriteStall.of(writeStall));
        } catch (IllegalArgumentException refused) {
            // a startup setting that names no folder, or a --write-stall that is no whole number of seconds from 1 to
            // 29: refused by name, the server not started
            System.err.println("ERROR: " + refused.getMessage());
            System.exit(2);
            return;
        }
        server.start();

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
