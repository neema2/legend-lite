// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;
import com.legend.plan.QueryPlan;
import com.legend.protocol.ProtocolReader;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.server.LiteV1Api.Answer;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.legend.edge.ExecuteInputs.boundParameters;
import static com.legend.edge.EngineEnvelope.error;
import static com.legend.server.LiteV1Api.modelText;
import static com.legend.server.LiteV1Api.request;
import static com.legend.edge.ExecuteInputs.runtimeOf;

/**
 * LEGEND-ENGINE'S EXECUTE, ITS PLAN AND ANSWER HALVES FOR A HOST (W8 of docs/records/d-plan-2026-11-16.md, D1.8,
 * 2026-11-16; D-1's host halves, moved from {@code server.LiteV1Api}): the plan half a host's runner runs
 * ({@link #arrowPlan}, {@link #jsonPlan}) and the answer it writes from the host's rows ({@link #arrowAnswer},
 * {@link #jsonAnswer}), in legend-engine's forms -- the compatibility edge's, as {@link PureV1Writer} is. The tab and
 * Python reach them through the boundary ({@code wasm/planner/Boundary}).
 */
public final class HostAnswers {

    /** pure/v1's answer of a host half, its errors in upstream's words and type names (the P2 checkpoint audit's M3 and
     *  A-M2, 2026-11-16: until then lite's, LiteV1Api.answer's default). */
    private static com.legend.server.LiteV1Api.Answer answer(int status, @com.legend.base.Nullable String errorType,
            java.util.function.Supplier<String> call) {
        return EngineEnvelope.answer(status, errorType, call, PureMessages::compile, PureMessages::typeName,
                PureMessages::uncaught);
    }

    private HostAnswers() {
    }

    /**
     * Execute's answer in upstream's Arrow format for a host that ran {@link #jsonPlan}'s {@code run} statement
     * itself (track A, 2026-10-29; the twin of {@link #jsonAnswer}): the plan half's answer and the host's rows (a
     * JSON array of objects, each a column's name and its cell as the host's driver read it), decoded by the plan's
     * columns and written by lite's Arrow writer under the plan's envelope, as one zstd frame. A graph fetch's plan
     * is refused: ARROW_IPC answers relations.
     */
    public static Answer arrowAnswer(String plan, String rows) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        Answer run = answer(500, "COMPILATION", () -> {
            Json.Obj planned;
            try {
                planned = Json.parseObject(plan);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("the plan half's answer does not parse (" + e.getMessage()
                        + "); it begins: " + head(plan), e);
            }
            if (!(planned.has("shape") && planned.get("shape") instanceof Json.Str shape
                    && planned.has("resultColumns") && planned.get("resultColumns") instanceof Json.Arr resultColumns
                    && planned.has("builder") && planned.get("builder") instanceof Json.Obj builder)) {
                throw new IllegalArgumentException("the plan answers no shape, result columns or builder: it is not "
                        + "jsonPlan's");
            }
            if (!shape.value().equals("RELATION")) {
                throw new IllegalArgumentException("ARROW_IPC answers a relation query; a graph fetch and a value are"
                        + " answered in JSON");
            }
            if (!(planned.has("columns") && planned.get("columns") instanceof Json.Arr names
                    && planned.has("activities") && planned.get("activities") instanceof Json.Arr activities
                    && planned.has("sql") && planned.get("sql") instanceof Json.Str sql)) {
                throw new IllegalArgumentException("the plan answers no columns, activities or sql: it is not jsonPlan's");
            }
            List<com.legend.executionplan.ExecutionPlan.Column> columns =
                    com.legend.executionplan.PlanJson.readColumns(Json.toCompact(resultColumns));
            Map<String, String> metadata = new LinkedHashMap<>();
            metadata.put("legend.builder", Json.toCompact(builder));
            metadata.put("legend.activities", Json.toCompact(List.of(PureV1Writer.activity(
                    sql.value(), false, hostExecution(planned)))));
            metadata.put("legend.columns", Json.toCompact(names));
            try {
                com.legend.result.HostRows.stream(rows, columns, new com.legend.result.ArrowWriter(out,
                        // legend-pure's date text, as the server's twin writes it (EngineAnswers.arrow; the P2 checkpoint
                        // audit's A-M3, 2026-11-16: this host route wrote the product's S312 text)
                        cs -> metadata, Presenter.LEGEND_PURE));
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            return "";
        });
        if (run.status() != 200) {
            return run;
        }
        return Answer.bytes(200, com.legend.arrowipc.ZstdFrame.of(out.toByteArray()), "application/json",
                Map.of("x-legend-response-format", "FormatNotSet"));
    }

    /** The refusal of a value's answer (a scalar, a collection) under ARROW_IPC, whose serialization by the engine is
     *  unasked; the default JSON answers it (step 8's part B, item 8, 2026-11-30: until then the JSON refused it too). */
    private static com.legend.error.NotImplementedException arrowUnprobed(com.legend.TypedQuery query) {
        return new com.legend.error.NotImplementedException("execute: a "
                + com.legend.plan.ResultShape.of(query.resultType())
                + " result's ARROW_IPC serialization is unprobed (it is answered in the default JSON)");
    }

    /**
     * A VALUE'S ANSWER as legend-engine's {@code dataTypeBuilder} spells it (step 8's part B, items 8 and 9,
     * 2026-11-30; {@link PureV1Writer.ValueAnswer}): the query's result shape, and its element's type -- the plan root's
     * {@code DataTypeResultType}, a primitive's short name (ASKED of legend-engine 4.145.0 on H2 and DuckDB: the pure/v1
     * net's {@code value} requests, {@code Integer}, {@code String}, {@code Boolean}, {@code Float}, {@code DateTime}) --
     * or, for any other element (a class instance, an enumeration, a structure, a variant), a refusal by name: what
     * legend-engine answers for those has not been asked.
     */
    private static PureV1Writer.ValueAnswer valueAnswer(com.legend.TypedQuery query) {
        com.legend.plan.ResultShape shape = com.legend.plan.ResultShape.of(query.resultType());
        if (shape != com.legend.plan.ResultShape.SCALAR && shape != com.legend.plan.ResultShape.COLLECTION) {
            // a relation's or a graph fetch's facts: no value's answer is written from them
            return new PureV1Writer.ValueAnswer(shape.name(), null, "execute: a " + shape + " result is no value");
        }
        com.legend.compiler.element.type.Type element =
                com.legend.plan.ResultShape.valueInfo(query.resultType()).type();
        // a store-precision Decimal (a DECIMAL(p, s) column's) is spelled Decimal, as the TDS builder spells it
        if (element instanceof com.legend.compiler.element.type.Type.Primitive
                || element instanceof com.legend.compiler.element.type.Type.PrecisionDecimal) {
            String type = com.legend.plan.PureSpelling.typePath(element);
            if (VALUE_TYPES.contains(type)) {
                com.legend.model.MappingDefinition.ClassBinding.PlainColumn plain = plainColumn(query);
                return new PureV1Writer.ValueAnswer(shape.name(), type, null, plain == null ? null : plain.name(),
                        plain != null && plain.quoted());
            }
        }
        return new PureV1Writer.ValueAnswer(shape.name(), null, "execute: a " + shape + " result of "
                + com.legend.plan.PureSpelling.typePath(element) + ": legend-engine's answer of it is unprobed");
    }

    /**
     * The physical column a value reads plainly, as the store declares it, or null (the user's ruling of 2026-11-30 on
     * S447: the plain read's label matched, {@link PureV1Writer#valueLabel}): the query's last statement is
     * {@code <a class's instances>->map(x | $x.p)->from(mapping, runtime)}, a filter or any other step before the map
     * left as it is, and the compiled mapping's one binding of that class stamps {@code p} a plain column (Phase E's
     * {@code ClassBinding.Relational.plainColumns}: one column of the set's main table as it is -- no join, no
     * expression, no enumeration's transform). The plan's store fact confirms it where the answer is written: a value is
     * labelled so only where lite's statement reads that column. Anything else -- a computation, a join, an included or
     * a union's mapping, a relation's map -- is labelled {@code value}.
     */
    private static com.legend.model.MappingDefinition.ClassBinding.@com.legend.base.Nullable PlainColumn plainColumn(
            com.legend.TypedQuery query) {
        List<com.legend.compiler.spec.typed.TypedSpec> body = query.body();
        if (!(body.get(body.size() - 1) instanceof com.legend.compiler.spec.typed.TypedFrom from)
                || from.mapping().isEmpty()
                || !(from.source() instanceof com.legend.compiler.spec.typed.TypedMap map)
                || !(map.source().info().type() instanceof com.legend.compiler.element.type.Type.ClassType cls)
                || !(map.mapper() instanceof com.legend.compiler.spec.typed.TypedLambda lambda)
                || lambda.parameters().size() != 1 || lambda.body().size() != 1
                || !(lambda.body().get(0) instanceof com.legend.compiler.spec.typed.TypedPropertyAccess read)
                || !(read.source() instanceof com.legend.compiler.spec.typed.TypedVariable x)
                || !x.name().equals(lambda.parameters().get(0))) {
            return null;
        }
        // the compiled mapping's one binding of the class (Phase E's stamp of its plain columns: the reach-back razor,
        // docs/LEGACY_MAPPING_REACHBACK_CENSUS.md -- never the parse artifact)
        String mappingPath = from.mapping().get().fullPath();
        com.legend.model.MappingDefinition mapping = query.context().findMapping(mappingPath).orElseThrow(() ->
                new IllegalStateException("not reached: a typed query's mapping " + mappingPath + " is the model's"));
        List<com.legend.model.MappingDefinition.ClassBinding> sets =
                mapping.classBindingsWithIncludes(cls.fqn(), query.context()::findMapping);
        if (sets.size() != 1 || !(sets.get(0) instanceof com.legend.model.MappingDefinition.ClassBinding.Relational set)) {
            return null;
        }
        return set.plainColumns().get(read.property());
    }

    /** The element types a value's answer spells, as the engine's {@code dataTypeBuilder} names them: the primitives
     *  its relational result writes (the TDS builder's, {@code UpstreamRelationType.relationalSpelling}). ASKED as a
     *  value's builder type of legend-engine 4.145.0 (slice R's oracle, the pure/v1 net's {@code value.*} requests):
     *  {@code Integer}, {@code String}, {@code Boolean}, {@code Float}, {@code DateTime}. The rest -- {@code Decimal},
     *  {@code Number}, {@code StrictDate}, {@code Date} -- follow the rule READ in its source: the builder's type is
     *  the plan root's data type ({@code DataTypeBuilder}: {@code node.getDataTypeResultType()},
     *  {@code ExecutionNode.java}:118-121), the primitive's name as its protocol writes it. */
    private static final java.util.Set<String> VALUE_TYPES = java.util.Set.of("Integer", "Float", "Decimal", "Number",
            "String", "Boolean", "StrictDate", "DateTime", "Date");

    /**
     * What the engine's envelope knows of {@code query}, read from it before the run as data
     * ({@link PureV1Writer.Facts}; 2026-11-09, the user's question "why do we have any callbacks?": a
     * writer factory the run called back read the compiled query until then): each column the compiler typed, its
     * builder spelling or the engine's refusal of it; each primitive's, for a dynamic pivot's generated column; the
     * refusal of a value's answer.
     */
    public static PureV1Writer.Facts facts(com.legend.TypedQuery query) {
        Map<String, PureV1Writer.ColumnType> declared = new LinkedHashMap<>();
        java.util.Set<String> read = enumerationPropertyReads(query.body());
        for (var c : com.legend.plan.PureSpelling.relationColumns(query.resultType())) {
            declared.put(c.name(), columnType(c.type(), read.contains(c.name())));
        }
        return new PureV1Writer.Facts(declared, PRIMITIVES,
                com.legend.compiler.element.type.Type.RelationType.PIVOT_SEPARATOR, valueAnswer(query));
    }

    /** Each primitive's builder spelling, by the plan's short name of it (the type a dynamic pivot's generated column
     *  carries): a constant of the platform. */
    private static final Map<String, PureV1Writer.ColumnType> PRIMITIVES = primitives();

    private static Map<String, PureV1Writer.ColumnType> primitives() {
        String prefix = "meta::pure::metamodel::type::";
        Map<String, PureV1Writer.ColumnType> out = new LinkedHashMap<>();
        for (var e : com.legend.compiler.element.type.Type.Primitive.byFqn().entrySet()) {
            if (e.getKey().startsWith(prefix)) {
                out.put(e.getKey().substring(prefix.length()), columnType(e.getValue()));
            }
        }
        return java.util.Collections.unmodifiableMap(out);
    }

    /** The columns of {@code query} a project defines as a read of an enumeration-typed property (a mapped
     *  property's, {@code x|$x.region}): legend-engine's builder types such a column by its property mapping's column,
     *  any other enumeration column it computes by its path ({@link PureV1Writer#builderRelational}; step 8's burn-down
     *  R6, 2026-12-01). Read from the query's typed statements (typed once, the query's own), before the run: lite's statement computes both (a mapped enumeration
     *  is its mapping's decode), so the plan cannot tell them apart. */
    static java.util.Set<String> enumerationPropertyReads(List<com.legend.compiler.spec.typed.TypedSpec> statements) {
        java.util.Set<String> out = new java.util.HashSet<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(statements);
        while (!todo.isEmpty()) {
            com.legend.compiler.spec.typed.TypedSpec s = todo.pop();
            if (s instanceof com.legend.compiler.spec.typed.TypedProject p) {
                for (var c : p.columns()) {
                    List<com.legend.compiler.spec.typed.TypedSpec> body = c.fn().body();
                    if (!body.isEmpty()
                            && body.get(body.size() - 1) instanceof com.legend.compiler.spec.typed.TypedPropertyAccess a
                            && a.info().type() instanceof com.legend.compiler.element.type.Type.EnumType) {
                        out.add(c.name());
                    }
                }
            }
            s.children().forEach(todo::push);
        }
        return out;
    }

    /** {@code type}'s builder spelling, or the engine's refusal of it (it has no relational spelling of the type). */
    private static PureV1Writer.ColumnType columnType(com.legend.compiler.element.type.Type type) {
        return columnType(type, false);
    }

    /** {@code type}'s builder spelling, {@code propertyRead} whether a mapped property's read defines the column. */
    static PureV1Writer.ColumnType columnType(com.legend.compiler.element.type.Type type, boolean propertyRead) {
        String tds = UpstreamRelationType.tdsTypePath(type);
        String relational;
        try {
            relational = UpstreamRelationType.relationalSpelling(type);
        } catch (com.legend.error.NotImplementedException refused) {
            // the refusal kept as the column's data, raised where the column is answered (as the envelope raised it)
            return PureV1Writer.ColumnType.refused(
                    java.util.Objects.requireNonNull(refused.getMessage(), "the refusal names its type"));
        }
        return type instanceof com.legend.compiler.element.type.Type.EnumType
                ? PureV1Writer.ColumnType.spelledEnumeration(tds, relational,
                        propertyRead ? null : com.legend.plan.PureSpelling.typePath(type))
                : PureV1Writer.ColumnType.spelled(tds, relational);
    }

    /** THE EDGE'S TABLE OF LEGEND-PURE'S WORDS of the raise sites {@code statement} declares in {@code plan}, kept
     *  beside the plan it answers (K10b of the edge audit, 2026-11-17: the product plan's sites carry no upstream words):
     *  each site's {@code n} and its {@code words}, worded in Java from the site's record (stage B's B1, 2026-11-20:
     *  {@link PureMessages#worded}; until then a recorder of the planning call kept them), in order; none where the
     *  statement declares none. */
    private static List<Map<String, Object>> siteWordsOf(com.legend.executionplan.ExecutionPlan plan,
            String statement) {
        List<com.legend.executionplan.ExecutionPlan.Site> sites = new java.util.ArrayList<>();
        sitesOf(plan.root(), statement, sites);
        List<Map<String, Object>> out = new java.util.ArrayList<>();
        for (com.legend.executionplan.ExecutionPlan.Site site : sites) {
            Map<String, Object> o = new LinkedHashMap<>();
            o.put("n", site.n());
            o.put("words", PureMessages.worded(site));
            out.add(o);
        }
        return out;
    }

    /** The sites of the first statement of {@code node} whose text is {@code statement}, into {@code into}. */
    private static void sitesOf(com.legend.executionplan.ExecutionPlan.Node node, String statement,
            List<com.legend.executionplan.ExecutionPlan.Site> into) {
        java.util.function.Consumer<com.legend.executionplan.ExecutionPlan.Sql> each = sql -> {
            if (into.isEmpty() && sql.statement().equals(statement)) {
                into.addAll(sql.sites());
            }
        };
        switch (node) {
            case com.legend.executionplan.ExecutionPlan.Sequence s -> s.steps().forEach(st -> sitesOf(st, statement,
                    into));
            case com.legend.executionplan.ExecutionPlan.TdsResult t -> each.accept(t.sql());
            case com.legend.executionplan.ExecutionPlan.Keyed k -> {
                each.accept(k.keys());
                each.accept(k.body());
            }
            case com.legend.executionplan.ExecutionPlan.Update u -> each.accept(u.sql());
            case com.legend.executionplan.ExecutionPlan.Check c -> each.accept(c.sql());
            case com.legend.executionplan.ExecutionPlan.Effect e -> each.accept(e.sql());
            case com.legend.executionplan.ExecutionPlan.Load l -> {
                // a load's statements are no statement a host runs as its text
            }
            case com.legend.executionplan.ExecutionPlan.Constant c -> {
                // rows, no statement
            }
        }
    }

    /**
     * E8 in upstream's Arrow format ({@code ?serializationFormat=ARROW_IPC}), its plan half, for a host that runs
     * the SQL itself (Python's engine, over duckdb-python): the {@code ExecuteInput} read and planned as
     * {@code com.legend.edge.PureV1Routes#execute} plans it, answered {@code {"sql", "metadata"}} -- the SQL to run, and the Arrow schema
     * metadata upstream's answer carries, each value JSON text as upstream writes it (measured against legend-engine
     * 4.145.0, 2026-10-08): {@code legend.builder}, the TDS builder as the JSON answer's; {@code legend.activities},
     * the activities WITHOUT their {@code _type}; {@code legend.columns}, the column names. The host writes the rows
     * as upstream does: an Arrow IPC stream with this metadata, compressed as one zstd frame. {@code models} are the
     * only models the host runs: a request over any other is refused. {@code style}: the plan's, which is pure/v1's
     * ({@code com.legend.edge.PureText.PURE_V1}), handed by the host's door, which the product never names (G5). Any
     * other style is refused: legend-engine's meaning at this door is its style's edition's (the edition program's
     * step 2, 2026-11-26; until then a rewrite of the typed query gave it under any style).
     */
    public static Answer arrowPlan(String body, java.util.Collection<String> models,
            com.legend.database.PlanStyle style) {
        PureText.requirePureV1(style);
        return answer(500, "COMPILATION", () -> {
            Hosted hosted = hosted(body, models);
            QueryPlan plan = hosted.query().plan(hosted.runtime(), style);
            String refused = plan.beyondItsText();
            if (refused != null) {
                throw new com.legend.error.NotImplementedException("a host runs a plan's statement itself, and this"
                        + " query's plan does not run as its text: " + refused + "; legend-lite's server runs it");
            }
            if (plan.shape() != com.legend.plan.ResultShape.TABULAR && plan.shape() != com.legend.plan.ResultShape.GRAPH) {
                throw arrowUnprobed(hosted.query());
            }
            if (plan.shape() == com.legend.plan.ResultShape.GRAPH) {
                // upstream's Arrow answer is a relational result's (RelationalResultToArrowIPCSerializer)
                throw new IllegalArgumentException("ARROW_IPC answers a relation query; a graph fetch and a value are"
                        + " answered in JSON");
            }
            Map<String, Object> metadata = new LinkedHashMap<>();
            metadata.put("legend.builder", Json.toCompact(tdsBuilder(plan,
                    enumerationPropertyReads(hosted.query().body()))));
            // the host's execution: it keeps no trace of its own, so its id is minted with the plan half it runs
            metadata.put("legend.activities", Json.toCompact(List.of(PureV1Writer.activity(
                    plan.sql(), false, java.util.UUID.randomUUID()))));
            metadata.put("legend.columns", Json.toCompact(columnNames(plan)));
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("sql", plan.sql());
            // the raises the text can send, their kinds (PlanJson.raises; phase D's option (D), 2026-11-15; no words since v59)
            out.put("raises", List.copyOf(com.legend.executionplan.PlanJson.raises(plan.plan())));
            // the raise sites its text declares (v56): a token it raises read through them (phase D's Phase 2)
            out.put("sites", com.legend.executionplan.PlanJson.sitesOf(plan.plan(), plan.sql()));
            out.put("siteWords", siteWordsOf(plan.plan(), plan.sql()));
            out.put("metadata", metadata);
            if (!plan.textAlone()) {
                // what runs the text: the execution plan it renders from (B3, 2026-11-11), its target's loads
                out.put("plan", Json.parse(com.legend.executionplan.PlanJson.write(plan.plan())));
            }
            return Json.toCompact(out);
        });
    }

    /**
     * E8's plan half for a host that runs the SQL itself and answers in the engine's JSON (the tab: its DuckDB;
     * Python's engine; docs/ONE_PLATFORM_PROGRAM_2026_10_12.md C1): the {@code ExecuteInput} read, bound and planned
     * as {@code com.legend.edge.PureV1Routes#execute} plans it -- as typed rows -- and answered with what {@link #jsonAnswer} needs to write the
     * answer the server writes from the host's rows: {@code run}, the one statement to run (also {@code sql}); the
     * answer's {@code shape} ({@code RELATION}, {@code VALUE} for a value's elements since step 8's part B, item 8,
     * 2026-11-30, or {@code OBJECTS} for a graph fetch); {@code resultColumns}, the statement's result columns with
     * their type facts, by which the rows decode; and a relation's or a value's envelope (the TDS builder or the
     * {@code dataTypeBuilder}, the activities and the columns' names as the JSON answer writes them), or a graph fetch's
     * builder {@code {"_type": "json"}}. A query that ends in a print the server's door lifts, and a value the program
     * wrote (answered with nothing sent), are refused by name: legend-lite's server answers them. {@code models} are the only models the host runs, as {@link #arrowPlan}'s. A plan
     * the host cannot run as one statement of text -- a pivot whose columns the data names (its keys are read first),
     * a program that writes, a statement that binds values -- is refused by name: legend-lite's server runs it. {@code style}: the plan's, as {@link #arrowPlan}'s.
     */
    public static Answer jsonPlan(String body, java.util.Collection<String> models,
            com.legend.database.PlanStyle style) {
        PureText.requirePureV1(style);
        return answer(500, "COMPILATION", () -> {
            Hosted hosted = hosted(body, models);
            // a relation's print the door does not lift: refused by name, as the server's execute refuses it
            String unlifted = PrintedRelations.unliftedPrint(hosted.query());
            if (unlifted != null) {
                throw new com.legend.error.NotImplementedException(unlifted);
            }
            if (PrintedRelations.lift(hosted.query()) != null) {
                // a print at the end of the query is taken off by the server's door and printed in Java from the
                // relation's rows (PureV1Routes.execute; step 8's part B, item 8, 2026-11-30): a host running the
                // query's own statement would answer another text
                throw new com.legend.error.NotImplementedException("a host runs one statement, and this query ends in"
                        + " a print, which the door prints from the relation's rows; legend-lite's server runs it");
            }
            com.legend.executionplan.ExecutionPlan plan = hosted.query().executionPlan(hosted.runtime(),
                    java.util.Set.of(), style);
            if (!(plan.root() instanceof com.legend.executionplan.ExecutionPlan.TdsResult result)) {
                throw new com.legend.error.NotImplementedException("a host runs one statement, and this query's plan "
                        + "is not one (" + plan.root().getClass().getSimpleName() + ": a pivot whose columns the data "
                        + "names, a program that writes, or a value the program wrote, answered with nothing sent);"
                        + " legend-lite's server runs it");
            }
            // a data: payload is the plan's own value, which the host binds from the plan carried below (the tenets
            // audit's M3, 2026-11-11); any other value -- a parameter, a key's cell, a file's path -- a host does not bind
            long others = result.sql().slots().stream().filter(sl -> !(sl.binding()
                    instanceof com.legend.executionplan.ExecutionPlan.Binding.Payload)).count();
            if (others > 0) {
                throw new com.legend.error.NotImplementedException("a host runs a statement's text, and this one binds "
                        + "values (" + others + "); legend-lite's server runs it");
            }
            if (!result.sql().target().loads().isEmpty()) {
                // the statement reads what its target's loads make (a connection's test data, a project's Data), and a
                // host runs the statement alone until B3 makes the hosts run a
                // plan's loads (the A checkpoint's finding of B3's prep, 2026-11-10: until then the host's database
                // failed on a table no load made, a catalog error, not a refusal by name: §3 rule 5)
                throw new com.legend.error.NotImplementedException("a host runs one statement, and this query's"
                        + " statement reads what its target loads first (" + result.sql().target().loads().size()
                        + " load(s): test data, a project's Data or a data: source), which a host does not run yet;"
                        + " legend-lite's server runs it");
            }
            String statement = result.sql().statement();
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("sql", statement);
            out.put("run", statement);
            // the raises `run` can send, their kinds (PlanJson.raises; phase D's option (D), 2026-11-15; no words since v59)
            out.put("raises", List.copyOf(com.legend.executionplan.PlanJson.raises(plan)));
            // the raise sites `run` declares (v56): a token it raises read through them (phase D's Phase 2)
            out.put("sites", com.legend.executionplan.PlanJson.sitesOf(plan, statement));
            out.put("siteWords", siteWordsOf(plan, statement));
            if (!result.sql().slots().isEmpty()) {
                // what the host binds to `run`'s `?`s: the plan, its payloads its statement's content by digest
                out.put("plan", Json.parse(com.legend.executionplan.PlanJson.write(plan)));
            }
            out.put("shape", result.shape().name());
            out.put("resultColumns", Json.parse(com.legend.executionplan.PlanJson.writeColumns(result.columns())));
            if (result.shape() == com.legend.executionplan.ExecutionPlan.TdsResult.Shape.OBJECTS) {
                out.put("builder", Map.of("_type", "json"));
            } else {
                // a relation's envelope, or a value's (step 8's part B, item 8, 2026-11-30: legend-engine's relational
                // frame of a dataTypeBuilder, as the server's execute writes it)
                PureV1Writer.Envelope e = result.shape() == com.legend.executionplan.ExecutionPlan.TdsResult.Shape.VALUE
                        ? PureV1Writer.valueEnvelope(facts(hosted.query()).value(), statement,
                                PureV1Writer.valueLabel(facts(hosted.query()).value(), result.columns().get(0),
                                        name -> PureText.bareNameLabel(result.sql().target(), name)))
                        : PureV1Writer.envelope(facts(hosted.query()), statement, result.columns());
                // the host's execution: it keeps no trace of its own, so its id is minted with the plan half it runs,
                // and the answer the server writes from its rows (jsonAnswer, arrowAnswer) reports the same id
                java.util.UUID execution = java.util.UUID.randomUUID();
                out.put("execution", execution.toString());
                out.put("builder", Json.parse(e.builder()));
                out.put("activities", Json.parse(e.activities(execution)));
                out.put("columns", e.names());
            }
            return Json.toCompact(out);
        });
    }

    /**
     * E8's answer for a host that ran {@link #jsonPlan}'s {@code run} statement on its own database: {@code plan} that
     * plan's answer, {@code rows} the host's rows (a JSON array of objects, each a result column's name and its cell
     * as the host's driver read it: {@link com.legend.result.HostRows}) -- decoded by the plan's result columns and
     * written by the writer {@code com.legend.edge.PureV1Routes#execute} answers with, so the host's answer is the server's text. The database
     * computed every value; the writer spells them.
     */
    public static Answer jsonAnswer(String plan, String rows) {
        return answer(500, "COMPILATION", () -> {
            // jsonPlan's own answer, handed back: read by kind, never cast (the tab's WebAssembly has no ClassCastException)
            Json.Obj planned;
            try {
                planned = Json.parseObject(plan);
            } catch (IllegalArgumentException e) {
                // the refusal names what it was reading and shows its head: a host's answer text that does not parse
                // is otherwise a line and a column with no text to look at (2026-10-26, the arm and Windows lanes)
                throw new IllegalArgumentException("the plan half's answer does not parse (" + e.getMessage()
                        + "); it begins: " + head(plan), e);
            }
            if (!(planned.has("shape") && planned.get("shape") instanceof Json.Str shape
                    && planned.has("resultColumns") && planned.get("resultColumns") instanceof Json.Arr resultColumns
                    && planned.has("builder") && planned.get("builder") instanceof Json.Obj builder)) {
                throw new IllegalArgumentException("the plan answers no shape, result columns or builder: it is not "
                        + "jsonPlan's");
            }
            List<com.legend.executionplan.ExecutionPlan.Column> columns =
                    com.legend.executionplan.PlanJson.readColumns(Json.toCompact(resultColumns));
            java.io.StringWriter out = new java.io.StringWriter();
            com.legend.result.ResultSink sink;
            switch (shape.value()) {
                case "OBJECTS" -> sink = PureV1Writer.objects(out);
                case "RELATION", "VALUE" -> {
                    if (!(planned.has("columns") && planned.get("columns") instanceof Json.Arr names
                            && planned.has("activities") && planned.get("activities") instanceof Json.Arr activities)) {
                        throw new IllegalArgumentException("the plan answers no columns or activities: it is not "
                                + "jsonPlan's");
                    }
                    List<String> labels = new ArrayList<>();
                    for (Json.Node n : names.items()) {
                        if (!(n instanceof Json.Str name)) {
                            throw new IllegalArgumentException("the plan's columns are not names: it is not jsonPlan's");
                        }
                        labels.add(name.value());
                    }
                    if (!(planned.has("sql") && planned.get("sql") instanceof Json.Str sql)) {
                        throw new IllegalArgumentException("the plan answers no sql: it is not jsonPlan's");
                    }
                    PureV1Writer.Envelope envelope = new PureV1Writer.Envelope(
                            Json.toCompact(builder), sql.value(), labels);
                    // the execution jsonPlan named, its door's id, carried by the plan the host ran; a value's
                    // elements in the same frame (step 8's part B, item 8, 2026-11-30)
                    sink = shape.value().equals("VALUE") ? PureV1Writer.value(out, envelope, hostExecution(planned))
                            : PureV1Writer.relation(out, announced -> envelope, hostExecution(planned));
                }
                default -> throw new IllegalArgumentException("the plan's shape '" + shape.value()
                        + "' is none jsonPlan answers");
            }
            try {
                com.legend.result.HostRows.stream(rows, columns, sink);
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            return out.toString();
        });
    }

    /** The host's execution, as {@link #jsonPlan} minted it and handed it back in its answer: what the answer's activity
     *  reports (C1's second half, 2026-11-12). A plan half without it is refused: it is not jsonPlan's. */
    private static java.util.UUID hostExecution(Json.Obj planned) {
        if (!(planned.has("execution") && planned.get("execution") instanceof Json.Str id)) {
            throw new IllegalArgumentException("the plan answers no execution: it is not jsonPlan's");
        }
        return java.util.UUID.fromString(id.value());
    }

    /** An {@code ExecuteInput} read and its parameters bound, for a host that runs only {@code models}: its query
     *  (typed once) and its runtime. */
    private record Hosted(com.legend.TypedQuery query, String runtime) {
    }

    private static Hosted hosted(String body, java.util.Collection<String> models) {
        Json.Obj request = request(body);
        String model = modelText(request.getObj("model"));
        if (!models.contains(model)) {
            // a host's models change (Python's: a Live frame whose columns changed is written a new model), so
            // the refusal says what to do; a project's model with Data rows (Query's or Studio's, served by Python)
            // the host runs in that project's own database, handing it in as one of `models` (C5)
            throw new IllegalArgumentException("this engine runs queries over the models it serves, and over a "
                    + "project's model with Data rows (in a database of its own); the request's model is neither: if "
                    + "the engine's model changed since it was read (a frame whose columns changed), read it again");
        }
        LambdaFunction lambda = ProtocolReader.lambda(
                boundParameters(request.getObj("function"), request.getArrOr("parameterValues", null)));
        com.legend.compiler.element.ModelContext ctx = com.legend.Compiler.compileModel(model);
        // legend-engine's meaning at this door too, as at pure/v1's execute (B3 step 5a's review, M2, 2026-11-25)
        com.legend.TypedQuery query = EngineComparisons.query(ctx, lambda);
        if (ExecuteInputs.runtimeOrNone(request, query) == null && ExecuteInputs.readsNoStore(query)) {
            // a storeless query runs on the server's storeless runtime, a model the host does not serve
            throw new com.legend.error.NotImplementedException("a host runs the models it serves, and a query with"
                    + " no store runs on legend-lite's server's storeless runtime; legend-lite's server runs it");
        }
        String runtime = runtimeOf(request, query);
        return new Hosted(query, runtime);
    }

    /** The TDS builder (moved from server.LiteV1Api, the P2 checkpoint audit's S5, 2026-11-16: legend-engine's
     *  {@code tdsBuilder}, the edge's alone): each column's name, Pure type and relational spelling. */
    private static Map<String, Object> tdsBuilder(QueryPlan plan, java.util.Set<String> propertyReads) {
        List<Map<String, Object>> columns = new ArrayList<>();
        List<com.legend.compiler.element.type.Type.Column> typed =
                com.legend.plan.PureSpelling.relationColumns(plan.rootType());
        for (int i = 0; i < typed.size(); i++) {
            // a computed column (no store fact) by legend-engine's rule for one (PureV1Writer.builderRelational)
            if (i >= plan.columns().size()) {
                // the Arrow half plans a statement that answers its columns (a keyed plan is refused above)
                throw new IllegalStateException("not reached: the plan states " + plan.columns().size()
                        + " columns for " + typed.size());
            }
            columns.add(builderColumn(typed.get(i).name(), typed.get(i).type(), plan.columns().get(i).store() == null,
                    propertyReads.contains(typed.get(i).name())));
        }
        Map<String, Object> builder = new LinkedHashMap<>();
        builder.put("_type", "tdsBuilder");
        builder.put("columns", columns);
        return builder;
    }

    /** One column of the TDS builder: its name, its Pure type as the builder writes it, its relational spelling. */
    private static Map<String, Object> builderColumn(String name, com.legend.compiler.element.type.Type type,
            boolean computed, boolean propertyRead) {
        Map<String, Object> col = new LinkedHashMap<>();
        col.put("name", name);
        PureV1Writer.ColumnType spelled = columnType(type, propertyRead);
        if (spelled.refusal() != null) {
            throw new com.legend.error.NotImplementedException(spelled.refusal());
        }
        PureV1Writer.putBuilderTypes(col, spelled, computed);
        return col;
    }

    /** The answer's column names, in order. */
    private static List<String> columnNames(QueryPlan plan) {
        List<String> names = new ArrayList<>();
        for (var c : com.legend.plan.PureSpelling.relationColumns(plan.rootType())) {
            names.add(c.name());
        }
        return names;
    }

    /** The first 200 characters of {@code text}, for a refusal that shows what it read. */
    private static String head(String text) {
        return text.length() <= 200 ? text : text.substring(0, 200) + "...";
    }
}
