package com.legend.integration;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.json.Json;
import com.legend.model.AuthenticationSpec;
import com.legend.model.ConnectionDefinition;
import com.legend.model.ConnectionSpecification;
import com.legend.model.DataDefinition;
import com.legend.model.DatabaseDefinition;
import com.legend.model.ImportScope;
import com.legend.model.RelationalDataType;
import com.legend.model.RuntimeDefinition;
import com.legend.model.ServiceDefinition;
import com.legend.protocol.Protocol;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.protocol.spec.CString;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.setup.CsvSeed;
import com.legend.values.PureDateLiteral;

import java.io.BufferedReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * THE STRESS CORPUS ON DEEPHAVEN, AGAINST THE REFERENCE (docs/DEEPHAVEN_TRADER_DEMOS_2026_10_24.md, task 15): every
 * {@code stress::} service test over the corpus's store and its test data, planned on a Deephaven runtime, run on a
 * Deephaven server, and judged as the stress suites judge it ({@link StressSuites}: the referee's {@code EqualToJson}
 * expectation, {@link com.legend.compat.EqualToJson#diff}). Lite sends a plan to Deephaven only from the browser tab (no sender
 * of Java's: docs/DEEPHAVEN_PLAN_2026_10_22.md L3s), so the run is in three steps, this tool the first and the last:
 * <ul>
 *   <li>{@code cases OUT}: {@code cases.json} -- each test, its plan on a runtime whose store is a Deephaven server's
 *       (the service's mappings, its store bound to a Deephaven connection), the plan's result type and the test's
 *       expected JSON; or why it has none (its plan refused, its data not the corpus's own) -- and {@code tables.json},
 *       the corpus's test data: each table its declared columns' Deephaven kinds and its rows' text, CSV read as the
 *       stress suites read it ({@link CsvSeed});</li>
 *   <li>the browser lane (datacube/test/deephaven/corpus.mjs) seeds a Deephaven server with the tables, sends each
 *       plan, and writes each answer's rows, or the server's refusal, one JSON line a test;</li>
 *   <li>{@code judge CASES RESULTS OUT}: each answer's rows, each value as a JDBC result's would be serialized (a
 *       timestamp the engine's nine digits, a date, a number, a boolean, a string), judged against its expectation; the
 *       verdicts' ledgers and their counts, failures by reason.</li>
 * </ul>
 * The services this does not take, by reason: a multi-execution service, one over another store or with test data of
 * its own (the server holds the corpus's one store and its one data), a test whose expectation is not JSON.
 */
final class StressOnDeephaven {

    private StressOnDeephaven() {}

    /** The corpus's store, and its test data: the tables the server holds. */
    static final String STORE = "store::DB";
    static final String DATA = "stress::TestData";

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("cases")) {
            cases(Path.of(args[1]), null, null);
        } else if (args.length == 5 && args[0].equals("cases")) {
            cases(Path.of(args[1]), Files.readString(Path.of(args[2])) + "\n" + Files.readString(Path.of(args[3])),
                    Files.readString(Path.of(args[4])));
        } else if (args.length == 4 && args[0].equals("judge")) {
            System.exit(judge(Path.of(args[1]), Path.of(args[2]), Path.of(args[3])));
        } else {
            throw new IllegalArgumentException(
                    "usage: cases OUT [DESK_MODEL DESK_ENVIRONMENTS DESK_ROWS] | judge CASES RESULTS OUT");
        }
    }

    // ---- CASES ------------------------------------------------------------------------------------------------------

    static void cases(Path out, @com.legend.base.Nullable String desk, @com.legend.base.Nullable String deskRows)
            throws Exception {
        Files.createDirectories(out);
        List<Compiler.ModelSource> sources = new ArrayList<>(StressCorpus.sources(List.of()));
        if (desk != null) {
            sources.add(new Compiler.ModelSource("market.pure", desk));
        }
        var module = Compiler.parseSources(sources);
        ModelContext ctx = Compiler.buildModel(module.model());
        List<ServiceDefinition> services = module.model().elements().stream()
                .filter(el -> el instanceof ServiceDefinition svc && svc.qualifiedName().startsWith("stress::")
                        && svc.testSuites() != null)
                .map(el -> (ServiceDefinition) el)
                .sorted(Comparator.comparing(ServiceDefinition::qualifiedName))
                .toList();
        Map<String, ModelContext> overlays = new LinkedHashMap<>();
        List<Object> cases = new ArrayList<>();
        Map<String, Integer> without = new TreeMap<>();
        int planned = 0;
        for (ServiceDefinition svc : services) {
            for (Protocol.PServiceTestSuite suite : svc.testSuites()) {
                for (Protocol.PServiceTestSuite.PSuiteTest test : suite.tests()) {
                    Map<String, Object> c = new LinkedHashMap<>();
                    c.put("id", svc.qualifiedName() + " / " + suite.id() + " / " + test.id());
                    try {
                        String runtime = runtimeOf(ctx, svc, suite);
                        ModelContext on = overlays.computeIfAbsent(runtime, r -> onDeephaven(ctx, r));
                        List<String> expected = new ArrayList<>();
                        for (Protocol.PTestAssertion a : test.assertions()) {
                            if (!(a.expected() instanceof Protocol.PExternalFormatData ef)
                                    || !"application/json".equalsIgnoreCase(ef.contentType())) {
                                throw new Without("an expectation that is not JSON (" + a.id() + ")");
                            }
                            expected.add(ef.data());
                        }
                        List<ValueSpecification> statements = new ArrayList<>();
                        if (test.parameters() != null) {
                            for (Protocol.PServiceTestSuite.PSuiteParam p : test.parameters()) {
                                statements.add(new AppliedFunction("letFunction", List.of(new CString(p.name()), p.value())));
                            }
                        }
                        statements.addAll(body(svc.functionBody()));
                        com.legend.plan.QueryPlan plan;
                        try {
                            ValueSpecification resolved = Compiler.resolveQuery(statements, new ImportScope(List.of()), on);
                            plan = Compiler.queryResolved(on, resolved).plan(runtime + DEEPHAVEN);
                        } catch (RuntimeException e) {
                            throw new Without("planned: " + reason(e));
                        }
                        if (plan.shape() != com.legend.plan.ResultShape.TABULAR) {
                            throw new Without("a " + plan.shape() + " result");
                        }
                        // a tabular result's rows as the stress suites serialize them (ServiceTestRunner.serialize)
                        String format = test.serializationFormat() == null ? "DEFAULT" : test.serializationFormat();
                        if (!format.equals("PURE_TDSOBJECT") && !format.equals("RAW")) {
                            throw new Without("serialization format " + format);
                        }
                        c.put("sql", plan.sql());
                        Object type = com.legend.edge.UpstreamRelationType.of(plan.rootType());
                        c.put("type", type);
                        // the columns of an enumeration of the model, which the tab reads as their names' text
                        List<String> enumerations = new ArrayList<>();
                        java.util.regex.Matcher m = java.util.regex.Pattern.compile("\"fullPath\":\"([^\"]+)\"")
                                .matcher(Json.toCompact(type));
                        while (m.find()) {
                            if (on.findEnum(m.group(1)).isPresent() && !enumerations.contains(m.group(1))) {
                                enumerations.add(m.group(1));
                            }
                        }
                        c.put("enumerations", enumerations);
                        c.put("expected", expected);
                        planned++;
                    } catch (Without w) {
                        c.put("without", w.getMessage());
                        without.merge(bucket(w.getMessage()), 1, Integer::sum);
                    }
                    cases.add(c);
                }
            }
        }
        Files.writeString(out.resolve("cases.json"), Json.toCompact(cases), StandardCharsets.UTF_8);
        Files.writeString(out.resolve("tables.json"), Json.toCompact(tables(ctx, seed(ctx))), StandardCharsets.UTF_8);
        if (desk != null && deskRows != null) {
            List<Protocol.PRelationalCsvTable> rows = withRows(seed(ctx), deskRows);
            Files.writeString(out.resolve("desk-cases.json"), Json.toCompact(deskCases(ctx, rows)), StandardCharsets.UTF_8);
            Files.writeString(out.resolve("desk-tables.json"), Json.toCompact(tables(ctx, rows)), StandardCharsets.UTF_8);
        }
        System.out.printf("[deephaven] %d tests, %d planned on Deephaven; without a plan:%n", cases.size(), planned);
        without.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .forEach(e -> System.out.printf("[deephaven]   %5d  %s%n", e.getValue(), e.getKey()));
    }

    // ---- THE DESK'S SCREENS ------------------------------------------------------------------------------------------

    /**
     * THE TRADING DESK'S SCREENS ON BOTH TARGETS (2026-10-27; the user: "no code difference between duckdb vs DeepHaven?
     * Is it all abstracted by legend query?"): each screen as the desk calls it (datacube/demo/deephaven/market/
     * screens.ts, its arguments the desk's: EMA_ALPHA, OPTION_RATE, BLOCK_SHARES and BLOCK_NOTIONAL, the watchlist's
     * five and the stock's one), over the corpus's tables -- planned on a Deephaven runtime as every corpus test is,
     * its expectation the rows the same call answers on DuckDB through the same runtime's mappings, serialized as the
     * stress suites serialize a DuckDB answer. The same model, the same query; only the target differs.
     *
     * <p>Over the corpus's tables with a few rows of the desk's added (datacube/test/deephaven/desk-rows.csv: its limits,
     * option positions, FX crosses and answered quotes, which the corpus's seed does not hold, so six screens answered
     * no rows), held by a server of their own: the corpus's expectations are over its seed alone. The trading model's
     * rule (DH34) puts what the screens need into the corpus through its generators and its oracle; these rows are this
     * check's input, beside it until they are.
     */
    static final List<String> SCREENS = List.of("watchlist()", "tape()", "day()", "stock(0.1)", "largestNames(1)",
            "largestNames(5)", "marketMap()", "news()", "flow(10000.0, 1000000.0)", "blocks(10000.0, 1000000.0)",
            "positionsLive()", "dayLossLimits()", "grossLimits()", "deskLimits(0.8)", "fills()", "orders()",
            "optionChain(0.05)", "optionBook(0.05)", "fxRates()", "fxCrosses()", "rfqs()", "rfqsAnswered()",
            "markouts()");

    /** The runtime of the desk's data space each target's twin is made from (its mappings): its "In this tab" context's
     *  (datacube/demo/deephaven/market/environments.pure) -- each twin binds the corpus's store itself. */
    static final String DESK_RUNTIME = "market::InTabRuntime";

    /** Each screen's case (above): its plan on Deephaven and the reference's rows over `rows` as its expectation. */
    private static List<Object> deskCases(ModelContext ctx, List<Protocol.PRelationalCsvTable> rows) throws Exception {
        ModelContext on = onDeephaven(ctx, DESK_RUNTIME);
        ModelContext duck = onReference(ctx, DESK_RUNTIME, rows);
        List<Object> cases = new ArrayList<>();
        try (java.sql.Connection session = com.legend.testbackend.TestBackends.platform().open()) {
            for (String screen : SCREENS) {
                String query = "|market::screens::" + screen;
                Map<String, Object> c = new LinkedHashMap<>();
                c.put("id", DESK + query);
                ValueSpecification parsed = Compiler.parseQuery(query);
                com.legend.plan.QueryPlan plan = Compiler.queryResolved(on,
                        Compiler.resolveQuery(body(parsed), new ImportScope(List.of()), on)).plan(DESK_RUNTIME + DEEPHAVEN);
                // the reference's rows as legend-engine's PURE_TDSOBJECT (objects keyed by column), what the desk's
                // cases expect: the product's run on the twin, its answer written by the result library's writer
                java.io.StringWriter answer = new java.io.StringWriter();
                com.legend.Execution.run(Compiler.queryResolved(duck,
                                Compiler.resolveQuery(body(parsed), new ImportScope(List.of()), duck)),
                        DESK_RUNTIME + REFERENCE,
                        com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(session)),
                        com.legend.exec.PlanSessions.of(com.legend.testbackend.TestSessions.over(session)),
                        com.legend.exec.ProductRun.Establish.DECLARED_SETUP,
                        new com.legend.result.Output.Rows(new com.legend.compat.TdsObjectsWriter(answer,
                                com.legend.executionplan.ExecutionPlan.TdsResult.Shape.RELATION)));
                if (!(com.legend.sql.Json.parse(answer.toString()) instanceof List<?> answered)) {
                    throw new IllegalStateException(query + " answered no rows on the reference: " + answer);
                }
                c.put("sql", plan.sql());
                c.put("type", com.legend.edge.UpstreamRelationType.of(plan.rootType()));
                c.put("enumerations", List.of());
                c.put("expected", List.of(com.legend.sql.Json.canonical(answered)));
                System.out.printf("[deephaven] %s: %d rows on the reference%n", query, answered.size());
                cases.add(c);
            }
        }
        return cases;
    }

    /** The corpus's test data: its tables' CSV. */
    private static List<Protocol.PRelationalCsvTable> seed(ModelContext ctx) {
        DataDefinition data = ctx.findData(DATA).orElseThrow();
        // each kind classified where it is read (census M17, EmbeddedDataKinds): the corpus's is a store's CSV rows
        return switch (data.body().value()) {
            case Protocol.PRelationalCsvData csv -> csv.tables();
            case Protocol.PDataReference other -> refused(other);
            case Protocol.PModelStoreData other -> refused(other);
            case Protocol.PExternalFormatData other -> refused(other);
            case Protocol.PServiceStoreData other -> refused(other);
            case Protocol.PRelationData other -> refused(other);
        };
    }

    private static List<Protocol.PRelationalCsvTable> refused(Protocol.PEmbeddedDataValue value) {
        // the service tests' words for data of a kind not loaded (ServiceTestRunner.notImplemented)
        throw new com.legend.error.NotImplementedException("the stress corpus on Deephaven: "
                + com.legend.protocol.EmbeddedDataKinds.name(value) + " data is not implemented yet"
                + " (legend-lite loads a relational store's CSV rows alone; census M17)");
    }

    /**
     * `tables` with `rows` added: the corpus's CSV form, a block a table ({@code schema}, {@code table}, a header, its
     * rows; blocks between lines of {@code -}), its header naming the columns its rows give -- each written in the
     * table's own order, a column it does not name empty (null). A table or a column the corpus does not have is refused.
     */
    static List<Protocol.PRelationalCsvTable> withRows(List<Protocol.PRelationalCsvTable> tables, String rows) {
        Map<String, List<String[]>> added = new LinkedHashMap<>();
        Map<String, String[]> headers = new LinkedHashMap<>();
        for (String block : rows.strip().split("\n-\n")) {
            String[] lines = block.strip().split("\n");
            String key = lines[0].strip() + "." + lines[1].strip();
            headers.put(key, lines[2].split(",", -1));
            List<String[]> values = added.computeIfAbsent(key, k -> new ArrayList<>());
            for (int i = 3; i < lines.length; i++) {
                values.add(lines[i].split(",", -1));
            }
        }
        List<Protocol.PRelationalCsvTable> out = new ArrayList<>();
        for (Protocol.PRelationalCsvTable t : tables) {
            String key = t.schema() + "." + t.table();
            String[] header = headers.remove(key);
            if (header == null) {
                out.add(t);
                continue;
            }
            String values = java.util.Objects.requireNonNull(t.values());
            List<String> columns = List.of(values.split("\n", 2)[0].split(","));
            StringBuilder csv = new StringBuilder(values.endsWith("\n") ? values : values + "\n");
            for (String[] row : added.get(key)) {
                String[] line = new String[columns.size()];
                java.util.Arrays.fill(line, "");
                for (int i = 0; i < header.length; i++) {
                    int at = columns.indexOf(header[i]);
                    if (at < 0) {
                        throw new IllegalArgumentException(key + " has no column " + header[i]);
                    }
                    line[at] = row[i];
                }
                csv.append(String.join(",", line)).append('\n');
            }
            out.add(new Protocol.PRelationalCsvTable(t.schema(), t.table(), csv.toString(), t.sourceInformation()));
        }
        if (!headers.isEmpty()) {
            throw new IllegalArgumentException("the corpus has no table " + headers.keySet());
        }
        return out;
    }

    /** A desk case's id begins so: the lane holds every one of them to passing, beside the corpus's floor. */
    static final String DESK = "desk / ";

    /** What a runtime's reference twin is named (the platform's test backend, TestBackends.platform()): the runtime's,
     *  suffixed. */
    static final String REFERENCE = "$reference";

    /** The model with `runtime`'s reference twin beside it: its mappings, the corpus's store bound to the test
     *  backend's session seeded with `tables` as the stress suites seed one (ServiceTestRunner's test runtime). */
    private static ModelContext onReference(ModelContext ctx, String runtime, List<Protocol.PRelationalCsvTable> tables) {
        RuntimeDefinition r = ctx.findRuntime(runtime).orElseThrow();
        StringBuilder seed = new StringBuilder();
        for (Protocol.PRelationalCsvTable t : tables) {
            if (seed.length() > 0) {
                seed.append("\n-\n");
            }
            seed.append(t.schema()).append('\n').append(t.table()).append('\n')
                    .append(java.util.Objects.requireNonNull(t.values()));
        }
        String name = runtime + REFERENCE;
        ConnectionDefinition conn = new ConnectionDefinition(name + "$conn", STORE,
                com.legend.testbackend.TestBackends.platform().type(),
                ConnectionSpecification.carryingTestData(seed.toString()), new AuthenticationSpec.TestAuth());
        RuntimeDefinition twin = new RuntimeDefinition(name, r.mappings(), Map.of(STORE, List.of(conn.qualifiedName())),
                List.of(), List.of(), new LinkedHashMap<>(r.connectionIds()));
        return ((com.legend.compiler.element.PureModelContext) ctx).withExecutionOverlay(twin, conn);
    }

    /** The Deephaven server a twin is bound to, written as the model writes a connection (the desk's
     *  environments.pure), so the database it names is the connection's own. */
    private static final ConnectionDefinition SERVER = Compiler.compileModel("""
            ###Relational
            Database %s ( )
            ###Connection
            RelationalDatabaseConnection twin::Server
            {
              store: %s;
              type: Deephaven;
              specification: Deephaven { host: 'localhost'; port: 10000; useTls: true; };
              auth: PreSharedKey { keyVaultReference: 'deephaven.psk'; };
            }
            """.formatted(STORE, STORE)).findConnection("twin::Server").orElseThrow();

    /** What a runtime's Deephaven twin is named: the runtime's, suffixed. */
    static final String DEEPHAVEN = "$deephaven";

    /** The model with `runtime`'s Deephaven twin beside it: its mappings, the corpus's store bound to a Deephaven
     *  server's connection (where the plan is sent is the sender's: no address of the plan's own). */
    private static ModelContext onDeephaven(ModelContext ctx, String runtime) {
        RuntimeDefinition r = ctx.findRuntime(runtime).orElseThrow();
        String name = runtime + DEEPHAVEN;
        ConnectionDefinition conn = new ConnectionDefinition(name + "$conn", STORE, SERVER.databaseType(),
                SERVER.specification(), SERVER.authentication());
        Map<String, String> ids = new LinkedHashMap<>(r.connectionIds());
        RuntimeDefinition twin = new RuntimeDefinition(name, r.mappings(), Map.of(STORE, List.of(conn.qualifiedName())),
                List.of(), List.of(), ids);
        return ((com.legend.compiler.element.PureModelContext) ctx).withExecutionOverlay(twin, conn);
    }

    /** The service's runtime, when its test reads the corpus's store with the corpus's own data; else why not. */
    private static String runtimeOf(ModelContext ctx, ServiceDefinition svc, Protocol.PServiceTestSuite suite) {
        if (svc.runtimeRef() == null) {
            throw new Without(svc.multiExecution() != null ? "a multi-execution service" : "no runtime");
        }
        RuntimeDefinition runtime = ctx.findRuntime(svc.runtimeRef()).orElseThrow(
                () -> new Without("runtime " + svc.runtimeRef() + " not in the model"));
        if (!runtime.connectionBindings().keySet().equals(java.util.Set.of(STORE))) {
            throw new Without("a runtime over another store than " + STORE);
        }
        Protocol.PServiceTestSuite.PSuiteData data = suite.testData();
        if (data == null || data.serviceTestData() != null && !data.serviceTestData().isEmpty()) {
            throw new Without("test data of its own");
        }
        for (Protocol.PServiceTestSuite.PSuiteConnData cd : data.connectionsTestData()) {
            if (!(cd.data() instanceof Protocol.PDataReference ref) || !ref.dataElement().path().equals(DATA)) {
                throw new Without("test data of its own");
            }
        }
        return runtime.qualifiedName();
    }

    private static List<ValueSpecification> body(ValueSpecification fb) {
        return fb instanceof LambdaFunction lf && lf.parameters().isEmpty() ? lf.body() : List.of(fb);
    }

    /** Test data (`tables`) as the server's tables: each its declared columns' Deephaven kinds (a column the store
     *  does not declare is text) and its rows, each cell its text or null, read as the stress suites read them. */
    private static List<Object> tables(ModelContext ctx, List<Protocol.PRelationalCsvTable> tables) {
        List<Object> out = new ArrayList<>();
        for (Protocol.PRelationalCsvTable t : tables) {
            String block = t.schema() + "\n" + t.table() + "\n" + java.util.Objects.requireNonNull(t.values());
            var def = ctx.findTableDefinition(STORE, "default".equals(t.schema()) ? t.table() : t.schema() + "." + t.table());
            Map<String, String> kinds = new LinkedHashMap<>();
            def.ifPresent(d -> d.columns().forEach(col -> kinds.put(col.name(), kind(col.dataType()))));
            // its rows as the stress suites read them; a table of a header alone (a union leg with no rows) has none
            com.legend.setup.RowLoad load = null;
            for (CsvSeed.Step step : CsvSeed.steps(block, STORE, ctx, com.legend.database.Databases.dialect(
                    com.legend.database.Databases.PLATFORM))) {
                if (step instanceof CsvSeed.Step.Rows rows) {
                    load = rows.load();
                }
            }
            List<String> names = load != null ? load.columns()
                    : java.util.Arrays.stream(t.values().split("\n", 2)[0].split(",")).map(String::strip).toList();
            Map<String, Object> table = new LinkedHashMap<>();
            table.put("table", t.table());
            List<Object> columns = new ArrayList<>();
            for (String name : names) {
                columns.add(Map.of("name", name, "kind", kinds.getOrDefault(name, "String")));
            }
            // the declared columns the CSV leaves out: every one, null
            def.ifPresent(d -> d.columns().stream().filter(col -> !names.contains(col.name()))
                    .forEach(col -> columns.add(Map.of("name", col.name(), "kind", kind(col.dataType())))));
            table.put("columns", columns);
            table.put("rows", load != null ? load.rows() : List.of());
            out.add(table);
        }
        return out;
    }

    /** A declared column's Deephaven kind: the column type its values are held in (the Deephaven dialect's DDL). */
    private static String kind(RelationalDataType t) {
        return switch (t) {
            // a whole number a long and a float a double, whatever the store declares: the dialect's one mapping (D14,
            // ruled 2026-12-11, "simplify to long and double": lite makes no narrower column, and a server's table is
            // checked against it, DeephavenBatch.javaTypeOf). Until then (DH16, 2026-10-29) each as declared.
            case RelationalDataType.BigInt b -> "long";
            case RelationalDataType.SmallInt s -> "long";
            case RelationalDataType.TinyInt s -> "long";
            case RelationalDataType.Integer_ i -> "long";
            case RelationalDataType.Float_ f -> "double";
            case RelationalDataType.Double_ d -> "double";
            case RelationalDataType.Real r -> "double";
            case RelationalDataType.Bit b -> "Boolean";
            case RelationalDataType.Decimal d -> "BigDecimal";
            case RelationalDataType.Numeric n -> "BigDecimal";
            case RelationalDataType.Timestamp ts -> "Instant";
            case RelationalDataType.TimestampNs ts -> "Instant";
            case RelationalDataType.Date_ d -> "LocalDate";
            case RelationalDataType.Time tm -> "LocalTime";
            case RelationalDataType.Varchar v -> "String";
            case RelationalDataType.Char_ c -> "String";
            case RelationalDataType.Binary b -> "String";
            case RelationalDataType.Varbinary v -> "String";
            case RelationalDataType.Distinct d -> "String";
            case RelationalDataType.Other o -> "String";
            case RelationalDataType.SemiStructured s -> "String";
            case RelationalDataType.Array a -> "String";
            case RelationalDataType.Object_ o -> "String";
        };
    }

    // ---- JUDGE ------------------------------------------------------------------------------------------------------

    /**
     * Each answer judged: its rows, each value as a JDBC result's is serialized ({@code ServiceTestRunner}'s cells: a
     * timestamp the engine's nine subsecond digits, a date its day), against each expectation. Writes the pass and fail
     * ledgers and prints the counts, failures by reason. Answers 0; the lane holds the counts to its floor.
     */
    static int judge(Path casesPath, Path resultsPath, Path out) throws Exception {
        Files.createDirectories(out);
        Map<String, Json.Obj> cases = new LinkedHashMap<>();
        for (Json.Node n : ((Json.Arr) Json.parse(Files.readString(casesPath))).items()) {
            Json.Obj c = (Json.Obj) n;
            cases.put(((Json.Str) c.get("id")).value(), c);
        }
        Map<String, Json.Obj> answers = new LinkedHashMap<>();
        try (BufferedReader r = Files.newBufferedReader(resultsPath)) {
            for (String line; (line = r.readLine()) != null; ) {
                if (!line.isBlank()) {
                    Json.Obj a = Json.parseObject(line);
                    answers.put(((Json.Str) a.get("id")).value(), a);
                }
            }
        }
        List<String> pass = new ArrayList<>();
        List<String> fail = new ArrayList<>();
        List<String> without = new ArrayList<>();
        List<String> known = new ArrayList<>();
        Map<String, Integer> buckets = new TreeMap<>();
        for (var e : cases.entrySet()) {
            String id = e.getKey();
            Json.Obj c = e.getValue();
            if (c.getOr("without", null) instanceof Json.Str why) {
                without.add(id + " :: " + why.value());
                continue;
            }
            Json.Obj answer = answers.get(id);
            String verdict;
            if (answer == null) {
                verdict = "unanswered: the lane sent it no plan or read no rows";
            } else if (answer.getOr("error", null) instanceof Json.Str err) {
                verdict = "the server: " + err.value();
            } else {
                Object actual = rows((Json.Arr) answer.get("columns"), (int) ((Json.Num) answer.get("rowCount")).longValue());
                verdict = null;
                for (Json.Node x : ((Json.Arr) c.get("expected")).items()) {
                    Object expected = com.legend.sql.Json.parse(((Json.Str) x).value());
                    String diff = com.legend.compat.EqualToJson.diff(expected, actual);
                    String column = EMA_COLUMNS.get(id);
                    if (diff != null && column != null && lastDigits(expected, actual, column) == null) {
                        known.add(id + " :: " + diff);
                        diff = null;
                    }
                    if (diff != null) {
                        verdict = "matchesOracle: " + diff;
                        break;
                    }
                }
            }
            if (verdict == null) {
                pass.add(id);
            } else {
                fail.add(id + " :: " + verdict);
                buckets.merge(bucket(verdict), 1, Integer::sum);
            }
        }
        Files.write(out.resolve("deephaven-pass.txt"), pass);
        Files.write(out.resolve("deephaven-fail.txt"), fail);
        Files.write(out.resolve("deephaven-without.txt"), without);
        System.out.printf("[deephaven] pass=%d fail=%d without a plan=%d of %d tests%n", pass.size(), fail.size(),
                without.size(), cases.size());
        buckets.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .forEach(b -> System.out.printf("[deephaven] FAIL %5d  %s%n", b.getValue(), b.getKey()));
        known.forEach(k -> System.out.printf("[deephaven] passed, an EMA's last digits apart (plan D16): %s%n",
                k.substring(0, Math.min(k.length(), 300))));
        Files.writeString(out.resolve("deephaven-counts.json"), Json.toCompact(Map.of("pass", pass.size(),
                "fail", fail.size(), "without", without.size(), "tests", cases.size(), "known", known.size())));
        return 0;
    }

    /**
     * THE EMA'S LAST DIGITS (plan D16, ruled 2026-12-11, the user: "Register row is good if small deviation"; register
     * row ema-moving-average): a desk screen's column that Deephaven's tick-decayed EMA computes can differ from DuckDB's
     * fold in its last digits. Such a screen passes when every other column is equal, as everywhere, and each of the
     * column's values is within {@link #LAST_DIGITS} of DuckDB's, relatively: the deviation the user accepted, held
     * small (measured on 42.7: one unit in the last place; the simulated bound, 2.6e-15). Named screen by screen.
     */
    static final Map<String, String> EMA_COLUMNS = Map.of(DESK + "|market::screens::stock(0.1)", "ema");

    /** The relative difference an EMA's value may have on Deephaven (D16): about forty times the bound measured. */
    static final double LAST_DIGITS = 1e-13;

    /** Null when {@code actual}'s rows are {@code expected}'s, every column equal but {@code column}, whose values are
     *  within {@link #LAST_DIGITS} of each other; else how they differ. */
    static @com.legend.base.Nullable String lastDigits(Object expected, Object actual, String column) {
        if (!(expected instanceof List<?> e) || !(actual instanceof List<?> a) || e.size() != a.size()) {
            return "the rows differ in number";
        }
        List<Map<String, Object>> rest = new ArrayList<>();
        for (Object r : a) {
            rest.add(without((Map<?, ?>) r, column));
        }
        for (Object r : e) {
            Map<?, ?> row = (Map<?, ?>) r;
            Map<String, Object> others = without(row, column);
            int at = -1;
            for (int i = 0; i < rest.size() && at < 0; i++) {
                if (rest.get(i) != null && com.legend.compat.EqualToJson.diff(others, rest.get(i)) == null) {
                    at = i;
                }
            }
            if (at < 0) {
                return "no row equals " + others + " beside its " + column;
            }
            rest.set(at, null);
            Object x = row.get(column);
            Object y = ((Map<?, ?>) a.get(at)).get(column);
            if (x == null || y == null) {
                if (x != y) {
                    return column + " " + x + " against " + y;
                }
                continue;
            }
            double ex = ((Number) x).doubleValue();
            double got = ((Number) y).doubleValue();
            if (!(Math.abs(got - ex) <= LAST_DIGITS * Math.abs(ex))) {
                return column + " " + ex + " against " + got + ", more than its last digits apart";
            }
        }
        return null;
    }

    private static Map<String, Object> without(Map<?, ?> row, String column) {
        Map<String, Object> out = new LinkedHashMap<>();
        row.forEach((k, v) -> {
            if (!column.equals(k)) {
                out.put((String) k, v);
            }
        });
        return out;
    }

    /** An answer's rows as a tabular result serializes them: a list of rows, each a column's name to its value. */
    private static List<Object> rows(Json.Arr columns, int count) {
        List<Object> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (Json.Node n : columns.items()) {
                Json.Obj col = (Json.Obj) n;
                Json.Node v = ((Json.Arr) col.get("values")).items().get(i);
                row.put(((Json.Str) col.get("name")).value(), cell(v, ((Json.Str) col.get("type")).value()));
            }
            out.add(row);
        }
        return out;
    }

    /** A value read from Deephaven (the tab's exact text for a temporal or a decimal, a bigint's digits) as a JDBC
     *  result's is serialized, by its column's Pure type. */
    static @com.legend.base.Nullable Object cell(Json.Node v, String type) {
        if (v instanceof Json.Null) {
            return null;
        }
        String text = switch (v) {
            case Json.Str s -> s.value();
            case Json.Num x -> x.isInteger() ? Long.toString(x.longValue())
                    : x.decimalValue() != null ? x.decimalValue().toPlainString()
                    : x.token() != null ? x.token() : Double.toString(x.doubleValue());
            case Json.Bool b -> String.valueOf(b.value());
            default -> v.toString();
        };
        return switch (type) {
            // an Integer is a 64-bit long; a value outside it (Deephaven's null marker read back as a number, found on
            // 43.1, 2026-12-11: VN_Ceiling's absent value came back as -9223372036854776000) is kept as it reads, so
            // the judge counts it as a wrong answer instead of the judge ending (it ended the run there)
            case "Integer" -> {
                BigDecimal d = new BigDecimal(text);
                yield d.compareTo(BigDecimal.valueOf(Long.MIN_VALUE)) >= 0 && d.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) <= 0
                        && d.stripTrailingZeros().scale() <= 0 ? (Object) d.longValueExact() : text;
            }
            case "Float" -> Double.parseDouble(text);
            // a Number is whatever number the row holds, a Decimal's every digit among them (VG_MaxAmount's max of a
            // DECIMAL(38, 18), 12345678.123456789012345678): read as a double it lost them, and the judge failed an
            // exact answer (2026-12-11)
            case "Number" -> text.matches("-?(NaN|Infinity)") ? (Object) Double.parseDouble(text) : new BigDecimal(text);
            case "Decimal" -> new BigDecimal(text);
            case "Boolean" -> Boolean.parseBoolean(text);
            case "StrictDate" -> engineJson(PureDateLiteral.fromLocalDate(java.time.LocalDate.parse(text.substring(0, 10))));
            case "DateTime" -> engineJson(PureDateLiteral.fromDatabaseTimestamp(instant(text)));
            // a Date is a day or a date-time: the value's own form says which, as a DATE column's JDBC answer (a
            // LocalDate) is a StrictDate on the reference
            case "Date" -> text.length() == 10
                    ? engineJson(PureDateLiteral.fromLocalDate(java.time.LocalDate.parse(text)))
                    : engineJson(PureDateLiteral.fromDatabaseTimestamp(instant(text)));
            default -> text;
        };
    }

    /** legend-engine's JSON of a date, as the stress suites' expectations hold it: the edge's own rule
     *  ({@code com.legend.edge.Presenter.engineJson}, package-private there), written again here for the judge's input
     *  side -- a day its literal body, a time-bearing value its nine fraction digits and {@code +0000}. */
    private static String engineJson(PureDateLiteral d) {
        return d.precision().atLeast(PureDateLiteral.Precision.HOUR) ? d.toNineDigits() + "+0000" : d.toNineDigits();
    }

    /** A timestamp's text as the tab reads it ({@code 2024-06-03 09:30:00[.nnn]}, or ISO with a {@code Z}) as UTC. */
    private static java.time.LocalDateTime instant(String text) {
        String t = text.replace(' ', 'T');
        if (t.endsWith("Z")) {
            return java.time.LocalDateTime.ofInstant(java.time.Instant.parse(t), java.time.ZoneOffset.UTC);
        }
        return java.time.LocalDateTime.parse(t);
    }

    // ---- reasons ----------------------------------------------------------------------------------------------------

    /** A test this run does not take, and why. */
    private static final class Without extends RuntimeException {
        Without(String why) {
            super(why);
        }
    }

    private static String reason(Throwable e) {
        String m = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        return m.length() > 300 ? m.substring(0, 300) : m;
    }

    /** A reason with its particulars masked: its digits, its quoted names -- so failures of one kind count together. */
    static String bucket(String reason) {
        // a row as the judge writes it ({col=value, ...}, cut short with "..."), and the values a difference names
        String r = reason.replaceAll("\\{[^}]*?(\\}|\\.\\.\\.)", "{…}")
                .replaceAll("expected [^,()]*, got [^,()]*", "expected …, got …")
                .replaceAll("'[^']*'", "'…'").replaceAll("\"[^\"]*\"", "\"…\"").replaceAll("\\d+", "N");
        return r.length() > 140 ? r.substring(0, 140) : r;
    }
}
