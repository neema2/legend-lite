// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;
import com.legend.parser.PmcdParser;
import com.legend.parser.SpecParser;
import com.legend.plan.QueryPlan;
import com.legend.protocol.ModelComposer;
import com.legend.protocol.ProtocolReader;
import com.legend.protocol.PureComposer;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.server.LiteV1Api;
import com.legend.server.LiteV1Api.Answer;
import com.legend.server.LiteV1Api.Models;
import com.legend.server.LiteV1Api.Runner;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.legend.edge.ExecuteInputs.boundParameters;
import static com.legend.edge.EngineEnvelope.error;
import static com.legend.edge.HostAnswers.facts;
import static com.legend.server.LiteV1Api.request;
import static com.legend.edge.ExecuteInputs.runtimeOf;

/**
 * legend-engine's {@code pure/v1} API, served EXACTLY, at the edge (phase D's D1.0b, the orchestrator's ruling of
 * 2026-11-12: "move pure/v1's upstream routes, TestDataRoutes and the server's composition root to the edge"):
 * upstream's paths, request and answer shapes, and its texts -- each call planned through the edge's dialects
 * ({@link PureText#PURE_V1}: its values' texts are upstream's, and its meaning legend-engine's) and run by the {@link Runner} its host
 * hands it ({@link EdgeServer}'s, the edge's dialects too). Until 2026-11-12 these routes were
 * {@code server.LiteV1Api}'s, beside lite's own; lite's own routes ({@code /api/lite/v1}, the hosts' plan halves) stay
 * the product's there (G5: the edge depends on the product, never the reverse). Each call is a pure function of its
 * request, so it is tested without HTTP.
 *
 * <ul>
 *   <li>E1 {@code grammar/grammarToJson/lambda}: Pure text to lambda JSON ({@link SpecParser#lambdaJson}, through the parse door {@code door.Parse.lambdaJson},
 *       byte-exact).</li>
 *   <li>E2 {@code grammar/grammarToJson/model}: model text to PMCD JSON
 *       ({@link PmcdParser#parseDocument(String, boolean)}, byte-exact, through the parse door {@code door.Parse.documentJson}).</li>
 *   <li>E4 {@code grammar/jsonToGrammar/lambda} (and {@code /batch}): lambda JSON to Pure
 *       text ({@link PureComposer}, byte parity with upstream's printer).</li>
 *   <li>{@code grammar/jsonToGrammar/model}: model JSON to Pure text ({@link ModelComposer}, byte parity with
 *       upstream's printer in both styles).</li>
 *   <li>C1 {@code compilation/compile}, E6 {@code compilation/lambdaReturnType}, E5
 *       {@code compilation/lambdaRelationType} ({@link UpstreamRelationType}).</li>
 *   <li>E8 {@code execution/execute}: the query run on its runtime's connection, answered in the engine's TDS JSON;
 *       a value in its relational JSON of a {@code dataTypeBuilder}, a folded one bare, and a print at the end of the
 *       query lifted and printed in Java at the edge (step 8's part B, items 8 and 9, 2026-11-30); in upstream's
 *       Arrow format ({@code ARROW_IPC}), a relation alone.</li>
 *   <li>E9 {@code execution/generatePlan}: the relational TDS execution plan.</li>
 *   <li>the test-data generation routes ({@link TestDataRoutes}).</li>
 * </ul>
 */
public final class PureV1Routes {

    /** A route's answer, a refusal of the text in upstream's words ({@link PureMessages#compile}: D1.6, W7). */
    static Answer answer(int status, @com.legend.base.Nullable String errorType, java.util.function.Supplier<String> call) {
        return EngineEnvelope.answer(status, errorType, call, PureMessages::compile,
                PureMessages::typeName, PureMessages::uncaught);
    }


    private PureV1Routes() {
    }

    /** The path prefix these routes answer under. */
    public static final String PREFIX = "/api/pure/v1/";

    /** {@code path}'s answer for {@code body}; execute's run is {@code runner}'s; a model given as text compiled by
     *  {@code models}. A path that is none of upstream's is answered 404, as upstream answers it. The five routes that
     *  run a query answer legend-engine's meaning ({@link #asLegendEngine}). */
    public static Answer route(String path, @com.legend.base.Nullable String rawQuery, String body, Runner runner,
            Models models) {
        boolean sourceInformation = rawQuery == null || !rawQuery.contains("returnSourceInformation=false");
        return switch (path) {
            case "/api/pure/v1/grammar/grammarToJson/lambda" -> grammarToJsonLambda(body, sourceInformation);
            case "/api/pure/v1/grammar/grammarToJson/model" -> grammarToJsonModel(body, sourceInformation);
            case "/api/pure/v1/grammar/jsonToGrammar/lambda" ->
                    jsonToGrammarLambda(body, queryParam(rawQuery, "renderStyle"));
            case "/api/pure/v1/grammar/jsonToGrammar/lambda/batch" ->
                    jsonToGrammarLambdaBatch(body, queryParam(rawQuery, "renderStyle"));
            case "/api/pure/v1/grammar/jsonToGrammar/model" -> jsonToGrammarModel(body, queryParam(rawQuery, "renderStyle"));
            case "/api/pure/v1/compilation/lambdaRelationType" -> lambdaRelationType(body, models);
            case "/api/pure/v1/compilation/compile" -> compile(body);
            case "/api/pure/v1/compilation/lambdaReturnType" -> lambdaReturnType(body, models);
            case "/api/pure/v1/execution/generatePlan" -> generatePlan(body, models);
            case "/api/pure/v1/execution/execute" -> "ARROW_IPC".equals(queryParam(rawQuery, "serializationFormat"))
                    ? executeArrow(body, runner, models) : execute(body, runner, models);
            case "/api/pure/v1/execution/testDataGeneration/generateSeedData" ->
                    TestDataRoutes.seedData(body, runner, models);
            case "/api/pure/v1/execution/testDataGeneration/generateTestData_WithSeed" ->
                    TestDataRoutes.withSeed(body, runner, models);
            case "/api/pure/v1/execution/testDataGeneration/generateTestData_WithDefaultSeed" ->
                    TestDataRoutes.withDefaultSeed(body, runner, models);
            case "/api/pure/v1/testData/generation/DONOTUSE_generateTestData" -> TestDataRoutes.census(body, models);
            default -> error(404, null, "no such legend-engine API in legend-lite: " + path);
        };
    }

    /** {@link #route(String, String, String, Runner, Models)}, a model given as text compiled per call. */
    public static Answer route(String path, @com.legend.base.Nullable String rawQuery, String body, Runner runner) {
        return route(path, rawQuery, body, runner, Models.COMPILED);
    }

    /** One query parameter's (decoded) value, or null. */
    private static @com.legend.base.Nullable String queryParam(@com.legend.base.Nullable String rawQuery, String name) {
        if (rawQuery == null) {
            return null;
        }
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            String k = eq < 0 ? pair : pair.substring(0, eq);
            if (k.equals(name)) {
                return eq < 0 ? "" : java.net.URLDecoder.decode(pair.substring(eq + 1), java.nio.charset.StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    /** E1: a lambda's text to its protocol JSON. Text without a leading {@code |} is
     *  wrapped in a parameterless lambda spanning the whole text, as the engine does. */
    public static Answer grammarToJsonLambda(String text, boolean returnSourceInformation) {
        // through the parse door, which asks the run's wall (C5-J item 1, 2026-11-15; main's change, carried to the edge
        // where phase D moved the route)
        return answer(400, "PARSER", () -> EngineGrammar.lambdaJson(text, returnSourceInformation));
    }

    /** E2: a model's text to its PMCD JSON. */
    public static Answer grammarToJsonModel(String text, boolean returnSourceInformation) {
        // through the parse door (C5-J item 1, 2026-11-15)
        return answer(400, "PARSER", () -> EngineGrammar.documentJson(text, returnSourceInformation));
    }

    /**
     * E4 {@code grammar/jsonToGrammar/lambda}: a lambda's protocol JSON to its Pure text, as
     * upstream prints it ({@link PureComposer}; byte parity pinned by ComposerParityTest).
     * {@code text/plain}; {@code renderStyle} is {@code PRETTY} (upstream's default) or
     * {@code STANDARD}.
     */
    public static Answer jsonToGrammarLambda(String body, @com.legend.base.Nullable String renderStyle) {
        Answer a = answer(500, null, () -> PureComposer.lambda(body, style(renderStyle)));
        return a.status() == 200 ? new Answer(200, a.json(), "text/plain") : a;
    }

    /**
     * {@code grammar/jsonToGrammar/model}: a model's protocol JSON ({@code PureModelContextData},
     * {@code {"_type":"data","elements":[...]}}, with or without its section index) as Pure text, as legend-engine
     * prints it ({@link ModelComposer}; byte parity in both styles pinned by ModelComposerParityTest).
     * {@code text/plain}; {@code renderStyle} as for a lambda. Recorded difference: the engine also takes a model
     * context of another kind (a pointer it loads from an SDLC, a text it parses); lite reads
     * {@code PureModelContextData} only and refuses another {@code _type} by name. An element kind lite cannot print
     * is refused by name, never printed approximately.
     */
    public static Answer jsonToGrammarModel(String body, @com.legend.base.Nullable String renderStyle) {
        // the model's JSON read at the protocol's depth limit, then printed (legend-engine's jsonToGrammar/model; the
        // text-input overload left the product, the edge audit's J40 delete, 2026-11-18)
        Answer a = answer(500, null, () -> ModelComposer.model(com.legend.protocol.ModelReader.read(
                com.legend.json.Json.parse(body, new com.legend.json.Json.Config(4096))), style(renderStyle)));
        return a.status() == 200 ? new Answer(200, a.json(), "text/plain") : a;
    }

    /** E4 {@code grammar/jsonToGrammar/lambda/batch}: {@code {key: lambda}} to {@code {key: text}}. */
    public static Answer jsonToGrammarLambdaBatch(String body, @com.legend.base.Nullable String renderStyle) {
        return answer(500, null, () -> {
            PureComposer.Style style = style(renderStyle);
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<String, Json.Node> e : request(body).fields().entrySet()) {
                if (!(e.getValue() instanceof Json.Obj lambda)) {
                    throw new IllegalArgumentException("the batch entry '" + e.getKey() + "' is not a lambda");
                }
                out.put(e.getKey(), PureComposer.lambda(lambda, style));
            }
            return Json.toCompact(out);
        });
    }

    /**
     * C1 {@code compilation/compile}: a model context compiled whole -- its elements, then every
     * body in it (functions, derived properties, service queries) -- as legend-engine compiles
     * a model before answering ({@code Compiler.compileErrors}, which {@link #compileEveryError} answers whole).
     * {@code {"message":"OK","defects":[]}}, or the first failure in the engine's error shape, 400 (measured,
     * 4.145.0, 2026-09-30). Recorded differences: lite reports no {@code defects} (the engine's are warnings, e.g. a
     * service without a title), and its refusal carries the element in the message, not a
     * {@code sourceInformation}.
     */
    public static Answer compile(String body) {
        List<String> errors = new ArrayList<>();
        Answer a = answer(400, "COMPILATION", () -> {
            errors.addAll(ModelInput.of(request(body)).compileErrors(PureMessages::compile));
            return "{\"message\":\"OK\",\"defects\":[]}";
        });
        // a body's message names its element ("in function '...'")
        return errors.isEmpty() ? a : error(400, "COMPILATION", errors.get(0));
    }

    /**
     * E6 {@code compilation/lambdaReturnType}: {@code {model, lambda}} to {@code {"returnType":
     * path}} -- the result's type as legend-engine names it (measured, 4.145.0, 2026-09-30): a
     * relation is {@code meta::pure::metamodel::relation::Relation}, a class or enumeration its
     * path, a primitive its name; a failure is 400 COMPILATION.
     */
    public static Answer lambdaReturnType(String body) {
        return lambdaReturnType(body, Models.COMPILED);
    }

    /** {@link #lambdaReturnType(String)}, a model given as text compiled by {@code models}. */
    public static Answer lambdaReturnType(String body, Models models) {
        return answer(400, "COMPILATION", () -> {
            Json.Obj request = request(body);
            ModelInput model = ModelInput.of(request.getObj("model"));
            LambdaFunction lambda = ProtocolReader.lambda(request.getObj("lambda"));
            com.legend.compiler.element.type.Type t = model.with(models,
                    ctx -> EngineComparisons.query(ctx, lambda).resultType().type());
            String path = com.legend.compiler.element.type.Type.schemaView(t) != null
                    ? "meta::pure::metamodel::relation::Relation"
                    : com.legend.plan.PureSpelling.typePath(t);
            return Json.toCompact(Map.of("returnType", path));
        });
    }

    /**
     * The {@code renderStyle} query parameter, PRETTY unless asked. Recorded differences: legend-engine's
     * {@code PRETTY_HTML}, which lite does not print, is refused in the engine's error shape, 500; and a value that is no
     * style at all is refused so too, where the engine's JAX-RS answers 404 before its resource runs (found by leg 4's
     * audit, 2026-10-09).
     */
    private static PureComposer.Style style(@com.legend.base.Nullable String renderStyle) {
        if (renderStyle == null || renderStyle.isEmpty() || "PRETTY".equals(renderStyle)) {
            return PureComposer.Style.PRETTY;
        }
        if ("STANDARD".equals(renderStyle)) {
            return PureComposer.Style.STANDARD;
        }
        throw new IllegalArgumentException("renderStyle '" + renderStyle
                + "' is not served by legend-lite (PRETTY or STANDARD)");
    }

    /** E5: {@code {model, lambda}} to the query's {@code RelationType}. */
    public static Answer lambdaRelationType(String body) {
        return lambdaRelationType(body, Models.COMPILED);
    }

    /** {@link #lambdaRelationType(String)}, a model given as text compiled by {@code models}. */
    public static Answer lambdaRelationType(String body, Models models) {
        return answer(400, "COMPILATION", () -> {
            Json.Obj request = request(body);
            ModelInput model = ModelInput.of(request.getObj("model"));
            LambdaFunction lambda = ProtocolReader.lambda(request.getObj("lambda"));
            return model.with(models, ctx -> Json.toCompact(UpstreamRelationType.of(
                    EngineComparisons.query(ctx, lambda).resultType())));
        });
    }

    /** E9: an {@code ExecuteInput} to the relational TDS {@code SingleExecutionPlan}. */
    public static Answer generatePlan(String body) {
        return generatePlan(body, Models.COMPILED);
    }

    /** {@link #generatePlan(String)}, a model given as text compiled by {@code models}. */
    public static Answer generatePlan(String body, Models models) {
        // the engine answers generatePlan's and execute's compile errors 500 (measured)
        return answer(500, "COMPILATION", () -> {
            Json.Obj request = request(body);
            ModelInput input = ModelInput.of(request.getObj("model"));
            LambdaFunction lambda = ProtocolReader.lambda(request.getObj("function"));
            // compiled and typed once: the target it names and its plan come off the one typed query
            java.util.Optional<String> planned = input.with(models, ctx -> {
                com.legend.TypedQuery typed = EngineComparisons.query(ctx, lambda);
                // a storeless query (no runtime named, none bound): planned below, on the storeless runtime, as
                // execute runs it (one request, one program; the user's ruling of 2026-11-30 on the storeless case)
                return ExecuteInputs.runtimeOrNone(request, typed) == null && ExecuteInputs.readsNoStore(typed)
                        ? java.util.Optional.<String>empty() : java.util.Optional.of(planned(request, input, typed, null));
            });
            if (planned.isPresent()) {
                return planned.get();
            }
            ModelInput storeless = ExecuteInputs.storeless(input);
            return storeless.with(models, ctx -> planned(request, storeless, EngineComparisons.query(ctx, lambda),
                    ExecuteInputs.STORELESS_RUNTIME));
        });
    }

    /** Why generatePlan answers no plan for a graph fetch: legend-engine's plan of one (its graph fetch nodes) is not
     *  written by lite; execute answers the objects. legend-engine refuses the net's one such request too, its table
     *  declaring no primary key (register S461). */
    static final String GRAPH_FETCH_PLAN = "generatePlan: a graph fetch: legend-engine's plan of one is not written by"
            + " lite (execute answers its objects)";

    /** generatePlan's answer for {@code typed} over {@code model}: legend-engine's plan of the program execute runs, on
     *  {@code runtime} where the door chose it (a storeless query's), else on the request's or the query's own. */
    private static String planned(Json.Obj request, ModelInput model, com.legend.TypedQuery typed,
            @com.legend.base.Nullable String runtime) {
        // one request, one program (the independent audit of step 8's part B, items 8 and 9, 2026-11-30): a
        // print at the end of the query is lifted here as execute lifts it, and the plan is the relation's,
        // the program execute runs -- the print is the door's, in Java at the edge, and no plan node (S448);
        // a relation's print the door does not lift is refused by name, as execute refuses it
        refuseAnUnliftedPrint(typed);
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed);
        if (lifted != null && runtime != null) {
            // a storeless print: refused as execute refuses it
            throw new com.legend.error.NotImplementedException(EngineAnswers.STORELESS_PRINT);
        }
        com.legend.TypedQuery query = lifted != null ? lifted.relation() : typed;
        String on = runtime != null ? runtime : runtimeOf(request, query);
        if (runtime != null) {
            // a storeless query's shapes legend-engine's answer of is unasked: refused as execute refuses them
            String refused = EngineAnswers.storelessRefusal(query.executionPlan(on, java.util.Set.of(), PureText.PURE_V1));
            if (refused != null) {
                throw new com.legend.error.NotImplementedException(refused);
            }
        }
        // a value the program wrote and folds (a String or Boolean literal, a model's DDL text): upstream's own
        // constant node (M5, the user's ruling); a diagnostic's (print) stays refused below, as upstream refuses
        // it (S128); a value the database computes (|1+1) is a statement, below
        if (query.executionPlan(on, java.util.Set.of(), PureText.PURE_V1).root() instanceof com.legend.executionplan.ExecutionPlan.Constant constant
                && !answersADiagnostic(query)) {
            return Json.toCompact(constantPlan(constant));
        }
        com.legend.Compiler.Target target = query.target();
        QueryPlan plan = query.plan(on, PureText.PURE_V1);
        if (plan.plan().answerShape() == com.legend.executionplan.ExecutionPlan.TdsResult.Shape.OBJECTS) {
            // a graph fetch: refused by name (step 8's burn-down G13, 2026-12-01; until then an internal error, "not
            // reached: the plan states 0 columns for 1"), its objects answered by execute
            throw new com.legend.error.NotImplementedException(GRAPH_FETCH_PLAN);
        }
        // upstream's plan and nothing beside it (M5, the user's ruling of 2026-11-11: "yes, take out of
        // compatibility plan"): legend-engine's SingleExecutionPlan reader fails on an unknown field, and
        // lite's own plan -- what runs a data: payload, a file: path, a pivot's keys -- reaches a lite host by
        // lite's own routes (the planner's text plan's `plan`, arrowPlan's and jsonPlan's `plan`, the planner
        // protocol's executionPlan)
        return Json.toCompact(executionPlan(plan, connectionOf(EngineGrammar.records(model), on, target.store()),
                HostAnswers.enumerationPropertyReads(query.expression())));
    }

    /**
     * E8: an {@code ExecuteInput} run on its runtime's connection by {@code runner} -- established first, as
     * legend-engine does on acquisition -- answered in the engine's TDS result shape, its JSON result for a graph
     * fetch, or, for a value, its relational result of a {@code dataTypeBuilder} (a value the program wrote and lite
     * folds, bare; step 8's part B, item 8, 2026-11-30). A print at the end of the query is taken off by the door, its
     * relation run and its text written in Java at the edge ({@link PrintedRelations}). The database computes every
     * value; the engine's writer spells each typed cell as the engine's tokens ({@link PureV1Writer}).
     */
    public static Answer execute(String body, Runner runner) {
        return execute(body, runner, Models.COMPILED);
    }

    /** {@link #execute(String, Runner)}, a model given as text compiled by {@code models}. */
    public static Answer execute(String body, Runner runner, Models models) {
        return answer(500, "COMPILATION", () -> {
            Json.Obj request = request(body);
            LambdaFunction lambda = ProtocolReader.lambda(
                    boundParameters(request.getObj("function"), request.getArrOr("parameterValues", null)));
            // the model compiled once (leg 8 step 3; a host that holds models answers over the one it holds for the
            // text), and the query typed once, here: the runner plans and runs it -- a storeless query's model a second
            // time, with the storeless runtime the door gives it (below)
            ModelInput input = ModelInput.of(request.getObj("model"));
            java.util.Optional<String> answered = input.with(models, model -> {
                com.legend.TypedQuery query = EngineComparisons.query(model, lambda);
                String runtime = ExecuteInputs.runtimeOrNone(request, query);
                if (runtime == null && !ExecuteInputs.readsNoStore(query)) {
                    // a query that reads a store and names no runtime: refused by name, as before
                    runtime = runtimeOf(request, query);
                }
                // a storeless query (no runtime named, none bound, no store read): answered below, on the storeless
                // runtime
                return runtime == null ? java.util.Optional.<String>empty()
                        : java.util.Optional.of(executed(query, runtime, runner, false));
            });
            if (answered.isPresent()) {
                return answered.get();
            }
            // A STORELESS QUERY (the user's ruling of 2026-11-30 on the storeless case): the door gives the model the storeless
            // runtime -- the in-process DuckDB the connectors declare storeless -- and the query runs on it as on any
            // runtime; its value is answered bare, as legend-engine answers a storeless lambda's ConstantResult
            return ExecuteInputs.storeless(input).with(models, model -> executed(
                    EngineComparisons.query(model, lambda), ExecuteInputs.STORELESS_RUNTIME, runner, true));
        });
    }

    /** {@code query}'s execute answer on {@code runtime}, run by {@code runner}: legend-engine's JSON of it, a value of a
     *  {@code storeless} query bare ({@link EngineAnswers#bare}). */
    private static String executed(com.legend.TypedQuery query, String runtime, Runner runner, boolean storeless) {
        java.io.StringWriter out = new java.io.StringWriter();
        // A PRINT AT THE END OF THE QUERY (step 8's part B, item 8, 2026-11-30; the user: "it's not just hard
        // coded for tests right?"): taken off by the door, as at PCT's legend-engine lane (the print rule's
        // items 1 to 3, and legend-engine's door's own rule, PrintedRelations.lift: a relation's toString with
        // its replaces), the relation run by this route's runner as lite plans it, and the text written in Java
        // at the edge from its typed rows. legend-engine answers such a query otherwise (register S448)
        PrintedRelations.Lifted lifted = PrintedRelations.lift(query);
        refuseAnUnliftedPrint(query);
        try {
            if (lifted != null) {
                if (storeless) {
                    // legend-engine's answer of a storeless print (its own Java's) has not been asked
                    throw new com.legend.error.NotImplementedException(EngineAnswers.STORELESS_PRINT);
                }
                if (lifted.written() != null) {
                    // this door lifts a relation's print alone (lift with no values), never a literal's,
                    // which is the one print the door writes with nothing run
                    throw new IllegalStateException("not reached: legend-engine's door writes no print itself;"
                            + " it lifts a relation's, whose rows are run");
                }
                PrintedRelations.Answered printed = lifted.printed(sink -> runner.run(lifted.relation(), runtime,
                        new com.legend.result.Output.Rows(sink)));
                if (printed.statement() == null || printed.execution() == null) {
                    // the relation was run: the run tells its receiver the plan's statement and its execution
                    // before any column, and the answer's activity reports both
                    throw new IllegalStateException("the lifted print's run told no "
                            + (printed.statement() == null ? "statement" : "execution")
                            + ": its answer's activity reports the statement that ran and its execution");
                }
                // in the frame legend-engine answers that query in, its activity the relation's statement
                PureV1Writer.printed(out, printed.type(), printed.statement(), printed.execution(),
                        printed.value());
            } else {
                runner.run(query, runtime, new com.legend.result.Output.Rows(storeless ? EngineAnswers.bare(out)
                        : EngineAnswers.engine(out, facts(query))));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return out.toString();
    }

    /** {@code query} refused by name where it ends in a relation's print this door does not lift
     *  ({@link PrintedRelations#unliftedPrint}): lite's text of a relation never answers legend-engine's print here. */
    static void refuseAnUnliftedPrint(com.legend.TypedQuery query) {
        String refused = PrintedRelations.unliftedPrint(query);
        if (refused != null) {
            throw new com.legend.error.NotImplementedException(refused);
        }
    }

    /** LEGEND-ENGINE'S MEANING AT THIS DOOR (the user's ruling of 2026-11-20 ~07:55, "Delete the settings, make engine
     *  only mode for engine for everything", claude/compat-program 25ede64f §1): the query the route plans and runs.
     *  A comparison across types is the database's own: the query is typed under legend-engine's comparison setting
     *  ({@link EngineComparisons}; asked where the query is typed, before anything reads it). Every other difference is decided
     *  where the query is planned, in this door's style ({@link PureText#PURE_V1}): the lowering asks legend-engine's
     *  table for each call ({@link EngineTable}), by the planner's stamp of the code legend-engine's own Java runs,
     *  and a call whose answer is not checked on the request's database is refused by name there, before anything is
     *  sent (the edition program's step 2, 2026-11-25: until then a rewrite of the typed query at this door,
     *  PureMeaningRewrite). */
    static com.legend.TypedQuery asLegendEngine(com.legend.TypedQuery query) {
        return EngineComparisons.asTheDatabases(query);
    }

    /** A test-data seed's query, lowered as this door plans every query: legend-engine's meaning, in the door's style
     *  (the seed's query is the one whose meaning chooses the keys), or refused by name. Here, with the door's other
     *  plannings, because the door's style is selected by the pure/v1 routes' module alone. */
    static com.legend.sql.SqlQuery loweredSeed(com.legend.TypedQuery seed, String runtime) {
        return com.legend.planner.ProductStatements.lowerTestDataSeed(asLegendEngine(seed), runtime, PureText.PURE_V1);
    }

    /**
     * E8 in upstream's Arrow format ({@code ?serializationFormat=ARROW_IPC}; the result boundary program's track A,
     * 2026-10-29): the relation's rows as ONE Arrow IPC stream written by lite's own writer
     * ({@code result/ArrowWriter}: the schema from the plan's columns, each batch a record batch, the plan's facts as
     * each field's metadata), its schema carrying the metadata upstream's answer carries ({@code legend.builder},
     * {@code legend.activities}, {@code legend.columns}: {@link #arrowPlan}'s), the stream wrapped as one zstd frame
     * (raw blocks, our own: {@code arrowipc/ZstdFrame}) under upstream's headers (Content-Type application/json,
     * x-legend-response-format FormatNotSet; measured 2026-10-08). A graph fetch under it is refused by name (upstream's
     * answer unprobed; D57 (7)); a store query's value is refused by name (register S460); a query with no store is
     * answered in JSON, bare, as legend-engine answers a constant whatever the format asked (read, item 6 (a)). The columns' Arrow types are the plan's slots', not
     * upstream's JDBC-driven ones (register S125, pending the user's ruling).
     */
    public static Answer executeArrow(String body, Runner runner, Models models) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        // a storeless query, found where the query is typed: its answer is the JSON route's (below)
        java.util.concurrent.atomic.AtomicBoolean storeless = new java.util.concurrent.atomic.AtomicBoolean();
        Answer run = answer(500, "COMPILATION", () -> {
            Json.Obj request = request(body);
            LambdaFunction lambda = ProtocolReader.lambda(
                    boundParameters(request.getObj("function"), request.getArrOr("parameterValues", null)));
            return ModelInput.of(request.getObj("model")).with(models, model -> {
                com.legend.TypedQuery query = EngineComparisons.query(model, lambda);
                if (ExecuteInputs.runtimeOrNone(request, query) == null && ExecuteInputs.readsNoStore(query)) {
                    storeless.set(true);
                    return "";
                }
                String runtime = runtimeOf(request, query);
                try {
                    runner.run(query, runtime, new com.legend.result.Output.Rows(EngineAnswers.arrow(out, facts(query))));
                } catch (java.io.IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
                return "";
            });
        });
        if (run.status() != 200) {
            return run;
        }
        if (storeless.get()) {
            // A QUERY WITH NO STORE under ARROW_IPC (step 8's part B, round 2, item 6 (a), 2026-11-30; until then refused
            // by name): legend-engine's own Java computes such a lambda's ConstantResult, and its ResultManager answers a
            // ConstantResult as its JSON whatever the format asked (READ in the pinned legend-engine sources:
            // ResultManager.manageResultWithCustomErrorCodeImpl, a StreamingResult alone streamed in the format;
            // ManageConstantResult.manageResult, application/json): the JSON route's answer, bare
            return execute(body, runner, models);
        }
        return Answer.bytes(200, com.legend.arrowipc.ZstdFrame.of(out.toByteArray()), "application/json",
                Map.of("x-legend-response-format", "FormatNotSet"));
    }

    /**
     * The plan legend-engine generates for a relational TDS query: a
     * {@code relationalTdsInstantiation} root over one {@code sql} node. Key order is the
     * engine's ({@code _type} first, then alphabetical).
     */
    static Map<String, Object> executionPlan(QueryPlan plan, Map<String, Object> connection,
            java.util.Set<String> propertyReads) {
        List<Map<String, Object>> tdsColumns = new ArrayList<>();
        List<Map<String, Object>> resultColumns = new ArrayList<>();
        List<com.legend.compiler.element.type.Type.Column> typed = com.legend.plan.PureSpelling.relationColumns(plan.rootType());
        for (int i = 0; i < typed.size(); i++) {
            var c = typed.get(i);
            // the engine spells a PASS-THROUGH column's physical type in resultColumns, a computed one's as "": the
            // plan's store fact (docs/PLAN_PATH_PROGRAM_2026_10_17.md §3), by provenance over the lowered query
            // a keyed plan (a pivot whose columns the data names) states no columns: its provenance unknown, each
            // column spelled by the general map, as before (not the computed rule); any other plan states every column
            boolean keyed = plan.plan().root() instanceof com.legend.executionplan.ExecutionPlan.Keyed;
            if (!keyed && i >= plan.columns().size()) {
                throw new IllegalStateException("not reached: the plan states " + plan.columns().size()
                        + " columns for " + typed.size());
            }
            com.legend.sql.SqlDdl.ColumnType store = keyed ? null : plan.columns().get(i).store();
            Map<String, Object> col = new LinkedHashMap<>();
            col.put("enumMapping", Map.of());
            col.put("name", c.name());
            // the builder's relational type is the engine's spelling of the PURE type (measured, 4.145.0: a
            // VARCHAR(32) store column's is VARCHAR(1024)), a computed column's by legend-engine's rule for one
            // (PureV1Writer.builderRelational: a String VARCHAR(8192), an Integer BIGINT; the user's ruling of
            // 2026-11-30 on the computed column's type, register S454 until then); the physical type rides resultColumns below
            // (a computed enumeration's type is its path and it has no relational type, as legend-engine writes it:
            // PureV1Writer.builderRelational, step 8's burn-down R6)
            if (keyed) {
                col.put("relationalType", UpstreamRelationType.relationalSpelling(c.type()));
                col.put("type", UpstreamRelationType.tdsTypePath(c.type()));
            } else {
                PureV1Writer.ColumnType spelled = c.type() instanceof com.legend.compiler.element.type.Type.EnumType
                        ? PureV1Writer.ColumnType.spelledEnumeration(UpstreamRelationType.tdsTypePath(c.type()),
                                UpstreamRelationType.relationalSpelling(c.type()),
                                propertyReads.contains(c.name()) ? null : com.legend.plan.PureSpelling.typePath(c.type()))
                        : PureV1Writer.ColumnType.spelled(UpstreamRelationType.tdsTypePath(c.type()),
                                UpstreamRelationType.relationalSpelling(c.type()));
                String relational = PureV1Writer.builderRelational(spelled, store == null);
                if (relational != null) {
                    col.put("relationalType", relational);
                }
                col.put("type", PureV1Writer.builderType(spelled, store == null));
            }
            tdsColumns.add(col);
            Map<String, Object> rc = new LinkedHashMap<>();
            rc.put("dataType", store == null ? "" : com.legend.executionplan.ColumnFacts.store(store));
            rc.put("label", "\"" + c.name() + "\"");
            resultColumns.add(rc);
        }
        Map<String, Object> anyType = new LinkedHashMap<>();
        anyType.put("_type", "dataType");
        anyType.put("dataType", "meta::pure::metamodel::type::Any");
        Map<String, Object> sql = new LinkedHashMap<>();
        sql.put("_type", "sql");
        sql.put("authDependent", false);
        sql.put("connection", connection);
        sql.put("executionNodes", List.of());
        sql.put("isMutationSQL", false);
        if (plan.plan().root() instanceof com.legend.executionplan.ExecutionPlan.Keyed) {
            // a pivot whose columns the data names: its result columns known only once it runs, as legend-engine marks
            // its own dynamic pivot's node (relationalMappingExecution.pure:236-249, written only when true:
            // SQLExecutionNode.java:34-35); the statement shown is the keyed plan's body lite runs (M5, the user: "yes
            // we should show lite"; register S110)
            sql.put("isResultColumnsDynamic", true);
        }
        sql.put("resultColumns", resultColumns);
        sql.put("resultType", anyType);
        sql.put("sqlComment", "-- \"executionTraceID\" : \"${execID}\"");
        sql.put("sqlQuery", plan.sql());
        Map<String, Object> root = new LinkedHashMap<>();
        if (plan.shape() == com.legend.plan.ResultShape.SCALAR || plan.shape() == com.legend.plan.ResultShape.COLLECTION) {
            // A VALUE's plan (step 8's part B, item 9, 2026-11-30): legend-engine's relational data-type root, as it
            // plans one (ASKED, 4.145.0 on H2 and DuckDB, the pure/v1 net's value requests): its result size range the
            // value's multiplicity (an unbounded upper bound left out, as its mapper leaves out a null), its result type
            // the value's type; around lite's statement, whose column keeps lite's label (register S447)
            com.legend.compiler.element.type.Multiplicity.Bounded m =
                    plan.rootType().multiplicity().requireBounded("a value's plan");
            Map<String, Object> range = new LinkedHashMap<>();
            range.put("lowerBound", m.lower());
            if (m.upper() != null) {
                range.put("upperBound", m.upper());
            }
            Map<String, Object> dataType = new LinkedHashMap<>();
            dataType.put("_type", "dataType");
            dataType.put("dataType", com.legend.plan.PureSpelling.typePath(
                    com.legend.plan.ResultShape.valueInfo(plan.rootType()).type()));
            root.put("_type", "relationalDataTypeInstantiation");
            root.put("authDependent", false);
            root.put("executionNodes", List.of(sql));
            root.put("resultSizeRange", range);
            root.put("resultType", dataType);
        } else {
            Map<String, Object> tds = new LinkedHashMap<>();
            tds.put("_type", "tds");
            tds.put("tdsColumns", tdsColumns);
            root.put("_type", "relationalTdsInstantiation");
            root.put("authDependent", false);
            root.put("executionNodes", List.of(sql));
            root.put("resultType", tds);
        }
        Map<String, Object> serializer = new LinkedHashMap<>();
        serializer.put("name", "pure");
        serializer.put("version", "vX_X_X");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("_type", "simple");
        out.put("authDependent", false);
        out.put("rootExecutionNode", root);
        out.put("serializer", serializer);
        out.put("templateFunctions", PlanSupportFunctions.relationalPlanSupportFunctions(null));
        return out;
    }

    /**
     * A VALUE THE PROGRAM WROTE as generatePlan answers it (M5, the user's ruling of 2026-11-11: "Shouldn't that route to
     * database unless boolean or string constant fold?"): a String or Boolean literal, or a model's DDL text -- folded,
     * nothing sent -- as legend-engine's own {@code ConstantExecutionNode}, written as its protocol writes one (4.145.0):
     * <ul>
     *   <li>the node: {@code _type} {@code constant}, its result type, and its {@code values} by {@code transformAny}
     *       with {@code PureOne} (protocol vX_X_X {@code transfers/executionPlan.pure:70-75});</li>
     *   <li>a value: one value its primitive, any other number a collection of the transfer's multiplicity
     *       ({@code transfers/valueSpecification.pure:276-662});</li>
     *   <li>{@code authDependent} and {@code executionNodes} as {@code ExecutionNode}'s Java writes them, the server
     *       writing every object's fields in alphabetical order with nulls dropped ({@code ObjectMapperFactory});</li>
     *   <li>no template function: a plan's are its nodes' support functions
     *       ({@code executionPlan_generation.pure:217}).</li>
     * </ul>
     * legend-engine's {@code PlanExecutor} runs such a plan ({@code ExecutionNodeExecutor.visit(ConstantExecutionNode)}: a
     * {@code ConstantResult}); legend-engine itself plans such a lambda as a {@code pureExp} node whose Java it generates
     * (register S199).
     */
    static Map<String, Object> constantPlan(com.legend.executionplan.ExecutionPlan.Constant constant) {
        com.legend.executionplan.ExecutionPlan.Column column = constant.columns().get(0);
        List<Object> values = new ArrayList<>();
        for (List<String> row : constant.cells()) {
            values.add(constantValue(column.type(), row.get(0)));
        }
        Object value;
        if (values.size() == 1) {
            value = values.get(0);
        } else {
            Map<String, Object> pureOne = new LinkedHashMap<>();
            pureOne.put("lowerBound", 1);
            pureOne.put("upperBound", 1);
            Map<String, Object> collection = new LinkedHashMap<>();
            collection.put("_type", "collection");
            collection.put("multiplicity", pureOne);
            collection.put("values", values);
            value = collection;
        }
        Map<String, Object> resultType = new LinkedHashMap<>();
        resultType.put("_type", "dataType");
        resultType.put("dataType", column.type());
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("_type", "constant");
        node.put("authDependent", false);
        node.put("executionNodes", List.of());
        node.put("resultType", resultType);
        node.put("values", value);
        Map<String, Object> serializer = new LinkedHashMap<>();
        serializer.put("name", "pure");
        serializer.put("version", "vX_X_X");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("_type", "simple");
        out.put("authDependent", false);
        out.put("rootExecutionNode", node);
        out.put("serializer", serializer);
        out.put("templateFunctions", List.of());
        return out;
    }

    /** One folded value as legend-engine's protocol writes it: a String's {@code CString}, a Boolean's {@code CBoolean}
     *  ({@code transformAny}'s arms); lite folds no other kind, so any other is refused by name, never guessed. */
    private static Map<String, Object> constantValue(String type, @com.legend.base.Nullable String text) {
        if (text == null) {
            throw new IllegalStateException("a folded constant of no value: lite folds a literal or a model's text");
        }
        Map<String, Object> v = new LinkedHashMap<>();
        switch (type) {
            case "String" -> {
                v.put("_type", "string");
                v.put("value", text);
            }
            case "Boolean" -> {
                v.put("_type", "boolean");
                v.put("value", switch (text) {
                    case "true" -> true;
                    case "false" -> false;
                    default -> throw new IllegalStateException("a Boolean constant's text is true or false: " + text);
                });
            }
            default -> throw new IllegalStateException("a folded constant of type " + type
                    + ": lite folds String and Boolean values alone");
        }
        return v;
    }

    /**
     * The runtime's connection for {@code store}, as a plan carries it: the model's own
     * {@code connectionValue} (lite's byte-exact PMCD) without {@code databaseType} and
     * the source spans, with {@code postProcessors} and an EMPTY {@code element} --
     * legend-engine's plan shape, measured against 4.145.0 on 2026-09-27.
     */
    /** The connection fields a plan does not carry (measured, 4.145.0). */
    private static final java.util.Set<String> NOT_IN_A_PLAN =
            // (classSourceInformation: a model-data connection's class's source span -- the storeless runtime's, the
            // plan of a query with no store, 2026-11-30 -- source information as the others, never a plan's)
            java.util.Set.of("databaseType", "sourceInformation", "elementSourceInformation", "classSourceInformation");

    static Map<String, Object> connectionOf(com.legend.protocol.Protocol.PureModelContextData model, String runtime,
            @com.legend.base.Nullable String store) {
        // the records, as the parser or the model reader made them (leg 8 step 3: never the parser's JSON); the plan's
        // connection written from its record through the emitter
        com.legend.protocol.Protocol.PRuntime rt =
                elementAt(model, runtime, com.legend.protocol.Protocol.PRuntime.class, "runtime");
        String pointer = null;
        List<com.legend.protocol.Protocol.PStoreConnections> connections = rt.connections();
        if (store == null && connections.size() != 1) {
            throw new com.legend.error.NotImplementedException("generatePlan: a class query's "
                    + "store is chosen by its mapping, and a runtime of " + connections.size()
                    + " connections is unprobed");
        }
        for (com.legend.protocol.Protocol.PStoreConnections sc : connections) {
            if (store != null && !store.equals(sc.store().path())) {
                continue;
            }
            for (com.legend.protocol.Protocol.PIdentifiedConnection ic : sc.storeConnections()) {
                if (!(ic.connection() instanceof com.legend.protocol.Protocol.PConnectionPointer cp)) {
                    throw new com.legend.error.NotImplementedException(
                            "generatePlan: an embedded runtime connection is unprobed");
                }
                pointer = cp.connection();
                break;
            }
        }
        if (pointer == null) {
            throw new IllegalArgumentException("runtime " + runtime + " has no connection"
                    + (store == null ? "" : " for " + store));
        }
        com.legend.protocol.Protocol.PConnection connection =
                elementAt(model, pointer, com.legend.protocol.Protocol.PConnection.class, "connection");
        Json.Obj value = Json.parseObject(com.legend.protocol.ProtocolEmitter.emitElement(connection))
                .getObj("connectionValue");
        Map<String, Object> out = new java.util.TreeMap<>();
        for (Map.Entry<String, Json.Node> e : value.fields().entrySet()) {
            if (!NOT_IN_A_PLAN.contains(e.getKey())) {
                out.put(e.getKey(), withoutSourceInformation(e.getValue()));
            }
        }
        out.putIfAbsent("postProcessors", List.of());
        out.put("element", "");
        Map<String, Object> ordered = new LinkedHashMap<>();
        Object type = out.remove("_type");
        ordered.put("_type", type);
        ordered.putAll(out);
        return ordered;
    }

    /** The model's element of {@code kind} at {@code path} (the engine's {@code PackageableElement.getPath},
     *  {@link com.legend.protocol.Protocol#pathOf}), by its record; {@code what} names the kind if there is none. */
    private static <T extends com.legend.protocol.Protocol.Element> T elementAt(
            com.legend.protocol.Protocol.PureModelContextData model, String path, Class<T> kind, String what) {
        for (com.legend.protocol.Protocol.Element e : model.elements()) {
            if (kind.isInstance(e) && path.equals(com.legend.protocol.Protocol.pathOf(e))) {
                return kind.cast(e);
            }
        }
        throw new IllegalArgumentException("the model has no " + what + " " + path);
    }

    private static Object withoutSourceInformation(Json.Node n) {
        return com.legend.protocol.SourceInformation.strip(n);
    }

    /**
     * Whether the query answers a diagnostic's call ({@code print}, {@code println}): a value the program wrote that
     * legend-engine refuses when the lambda is built (register S128), where a String or Boolean literal or a model's DDL
     * text is a value it folds (generatePlan answers upstream's ConstantExecutionNode for those: M5, the user's ruling of
     * 2026-11-11). Read off the last statement's typed root, as the planner's statement road reads it (moved from
     * TypedQuery#answersADiagnostic, J40's only-edge-callers census, 2026-11-18: this route asks it alone).
     */
    private static boolean answersADiagnostic(com.legend.TypedQuery query) {
        java.util.List<com.legend.compiler.spec.typed.TypedSpec> b = query.body();
        com.legend.compiler.spec.typed.TypedSpec root = b.get(b.size() - 1);
        while (root instanceof com.legend.compiler.spec.typed.TypedFrom fr) {
            root = fr.source();
        }
        return root instanceof com.legend.compiler.spec.typed.TypedNativeCall nc
                && com.legend.builtin.NativeFn.Effect.isInertDiagnostic(nc.callee().id());
    }
}
