package com.legend.server;

import com.legend.json.Json;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * legend-lite's {@code pure/v1} answers against legend-engine 4.145.0's OWN answers to the
 * same requests, committed under {@code upstream-api/}
 * (docs/UPSTREAM_ENDPOINTS_DESIGN_2026_09_27.md, U3).
 *
 * <p>E1 is byte-exact. E5 and E9 are compared as whole JSON trees after the RECORDED
 * differences are applied to the engine's side, each named once, below; anything else that
 * differs fails. The SQL text is not compared (two compilers spell SQL two ways): both
 * queries run on H2 over the model's own setup data and must return the same rows.
 */
class PureV1ApiTest {

    /** The shipped pure/v1 runner ({@code edge.EdgeServer.runner}: the product's door planned in legend-engine's
     *  style), every file readable. Until step 6B's slice 7 these tests handed the route the server's OTHER runner
     *  ({@code ConnectionResolver.RUNNER}, lite's own style): a query the route types under legend-engine's
     *  comparison setting, planned in lite's style, which is refused now ({@code planner.PlanEnv.refuseAnothersSetting}). */
    private static final LiteV1Api.Runner SHIPPED = com.legend.edge.EdgeServer.runner(null);

    /** A runner for a route that must not run anything. */
    private static final LiteV1Api.Runner NO_RUN = (query, runtime, output) -> {
        throw new AssertionError("nothing is run here");
    };

    /** Lite's own route, run nothing: {@code /api/lite/v1/<operation>} (lite's API v1 spec §2). */
    private static LiteV1Api.Answer lite(String operation, String body) {
        return LiteV1Api.route(operation.startsWith("/") ? operation : LiteV1Planning.API + operation, body,
                (query, runtime, values, output) -> {
                    throw new AssertionError("nothing is run here");
                }, LiteV1Api.Models.COMPILED);
    }

    /** E8 through the server's driver, as {@code LegendHttpServer} runs it. */
    private static LiteV1Api.Answer execute(String body) {
        return com.legend.edge.PureV1Routes.execute(body, SHIPPED);
    }

    /**
     * RECORDED DIFFERENCE 1, the type vocabulary: legend-engine types a relation's
     * columns with precise primitives; legend-lite's typer has none (the untangle's
     * compiler work). The engine's names map to lite's; a Varchar's size goes with it.
     */
    private static final Map<String, String> VOCABULARY = Map.of(
            "meta::pure::precisePrimitives::Varchar", "String",
            "meta::pure::precisePrimitives::Int", "Integer",
            "meta::pure::precisePrimitives::BigInt", "Integer",
            "meta::pure::precisePrimitives::Double", "Float",
            "meta::pure::precisePrimitives::Numeric", "Decimal",
            "meta::pure::precisePrimitives::Timestamp", "DateTime");

    private final String model = resource("upstream-api/trades-h2.pure");
    private final String query = resource("upstream-api/e1-groupby-sort.pure");
    private final String lambda = resource("upstream-api/e1-groupby-sort.json");

    PureV1ApiTest() throws IOException {
    }

    @Test
    void e1_grammarToJsonLambda_isByteExact() {
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.grammarToJsonLambda(query, true);
        assertEquals(200, a.status(), a.json());
        assertEquals(Json.toCompact(Json.parse(lambda)), Json.toCompact(Json.parse(a.json())));
    }

    @Test
    void e1_textThatIsNotALambda_isWrappedAsTheEngineWrapsIt() throws IOException {
        // the wrapper spans the TOKENS: a trailing comment and blank line do not extend it
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.grammarToJsonLambda(
                rawResource("upstream-api/e1-unprefixed-trailing-comment.pure"), true);
        assertEquals(200, a.status(), a.json());
        assertEquals(Json.toCompact(Json.parse(resource("upstream-api/e1-unprefixed-trailing-comment.json"))),
                Json.toCompact(Json.parse(a.json())));
    }

    @Test
    void e1_withoutSourceInformation_carriesNone() {
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.grammarToJsonLambda(query, false);
        assertFalse(a.json().contains("sourceInformation"), a.json());
    }

    @Test
    void e1_aParseErrorIsTheEnginesErrorShape() {
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.grammarToJsonLambda("1 +", true);
        assertEquals(400, a.status());
        Json.Obj o = Json.parseObject(a.json());
        assertEquals("error", o.getString("status"));
        assertEquals("PARSER", o.getString("errorType"));
    }

    @Test
    void aMalformedRequestIsAnswered500WithNoErrorType_asTheEngineAnswersIt() {
        // measured, 4.145.0: {"function": 1} -> 500, {code, message: "InvalidTypeIdException: ...",
        // status, trace}, no errorType
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.generatePlan("{\"function\": 1}");
        assertEquals(500, a.status(), a.json());
        Json.Obj o = Json.parseObject(a.json());
        assertEquals("error", o.getString("status"));
        assertFalse(o.has("errorType"), a.json());
    }

    @Test
    void generatePlansCompileErrorIs500_lambdaRelationTypesIs400_asTheEngineAnswersThem() {
        String bad = com.legend.edge.PureV1Routes.grammarToJsonLambda(
                "|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[nope])->from(trades::h2::RT)", true).json();
        LiteV1Api.Answer plan = com.legend.edge.PureV1Routes.generatePlan("{\"clientVersion\":\"vX_X_X\",\"function\":" + bad
                + ",\"model\":" + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        assertEquals(500, plan.status(), plan.json());
        assertEquals("COMPILATION", Json.parseObject(plan.json()).getString("errorType"));
        LiteV1Api.Answer type = com.legend.edge.PureV1Routes.lambdaRelationType("{\"model\":" + textModel() + ",\"lambda\":" + bad + "}");
        assertEquals(400, type.status(), type.json());
        assertEquals("COMPILATION", Json.parseObject(type.json()).getString("errorType"));
    }

    /** The server's product door refuses an {@code executeInDb}'s read by name (2026-11-13, the user's ruling (a) on the
     *  orchestrator's item 5: a statement's own SQL text is the test road's; QueryDoorTest pins every planning door):
     *  generatePlan answers the refusal, never a plan carrying the text. */
    @Test
    void generatePlanRefusesAnExecuteInDbsReadByName() {
        String raw = com.legend.edge.PureV1Routes.grammarToJsonLambda("{|let c = ^meta::external::store::relational::runtime"
                + "::TestDatabaseConnection(type=meta::relational::runtime::DatabaseType.H2);\n"
                + "meta::relational::metamodel::execute::executeInDb('select 7 as A', $c).columnNames;}", false).json();
        LiteV1Api.Answer plan = com.legend.edge.PureV1Routes.generatePlan("{\"clientVersion\":\"vX_X_X\",\"function\":" + raw
                + ",\"model\":" + textModel() + ",\"runtime\":{\"runtime\":\"trades::h2::RT\"},"
                + "\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        assertTrue(plan.status() != 200, plan.json());
        assertTrue(plan.json().contains("an executeInDb\\u0027s SQL in a query") || plan.json().contains(
                "an executeInDb's SQL in a query"), plan.json());
    }

    @Test
    void e5_lambdaRelationType_isTheEnginesAnswer() throws IOException {
        String request = "{\"model\":" + textModel() + ",\"lambda\":" + lambda + "}";
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.lambdaRelationType(request);
        assertEquals(200, a.status(), a.json());
        Object engine = inLitesVocabulary(Json.parse(resource("upstream-api/e5-groupby-sort.json")));
        assertEquals(Json.toCompact(engine), Json.toCompact(Json.parse(a.json())));
    }

    @Test
    void e9_generatePlan_isTheEnginesPlan_andItsSqlGivesTheEnginesRows() throws Exception {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.generatePlan(request);
        assertEquals(200, a.status(), a.json());
        Json.Obj lite = Json.parseObject(a.json());
        Json.Obj engine = Json.parseObject(resource("upstream-api/e9-groupby-sort.json"));

        // the SQL: the same rows, on H2, over the model's own setup data
        Json.Obj liteSql = sqlNode(lite);
        Json.Obj engineSql = sqlNode(engine);
        List<String> setup = engineSql.getObj("connection").getObj("datasourceSpecification")
                .getStringArray("testDataSetupSqls");
        assertEquals(rows(setup, engineSql.getString("sqlQuery")),
                rows(setup, liteSql.getString("sqlQuery")));

        // everything else: the whole plan, the recorded differences applied
        assertEquals(Json.toCompact(comparable(engine)), Json.toCompact(comparable(lite)));
    }

    /**
     * M5, constants (the user's ruling of 2026-11-11: "Shouldn't that route to database unless boolean or string constant
     * fold?"): a folded value -- a String or a Boolean literal -- answers legend-engine's own ConstantExecutionNode,
     * written as its protocol writes one (4.145.0: transfers/executionPlan.pure:70-75, transformAny, ObjectMapperFactory's
     * alphabetical fields, no template function); a value the database computes answers a statement; print stays refused,
     * as legend-engine refuses it (S128). Register S199.
     */
    @Test
    void m5_aFoldedConstantIsTheEnginesConstantNode_aComputedOneASqlPlan_printRefused() {
        java.util.function.Function<String, LiteV1Api.Answer> generate = text -> com.legend.edge.PureV1Routes.generatePlan(
                "{\"clientVersion\":\"vX_X_X\",\"function\":" + com.legend.edge.PureV1Routes.grammarToJsonLambda(text, false).json()
                + ",\"model\":" + textModel() + ",\"runtime\":{\"runtime\":\"trades::h2::RT\"},"
                + "\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        LiteV1Api.Answer hello = generate.apply("|'hello'");
        assertEquals(200, hello.status(), hello.json());
        assertEquals("{\"_type\":\"simple\",\"authDependent\":false,\"rootExecutionNode\":{\"_type\":\"constant\","
                + "\"authDependent\":false,\"executionNodes\":[],\"resultType\":{\"_type\":\"dataType\",\"dataType\":"
                + "\"String\"},\"values\":{\"_type\":\"string\",\"value\":\"hello\"}},\"serializer\":{\"name\":\"pure\","
                + "\"version\":\"vX_X_X\"},\"templateFunctions\":[]}", hello.json());
        LiteV1Api.Answer yes = generate.apply("|true");
        assertEquals(200, yes.status(), yes.json());
        Json.Obj root = Json.parseObject(yes.json()).getObj("rootExecutionNode");
        assertEquals("constant", root.getString("_type"));
        assertEquals("{\"_type\":\"boolean\",\"value\":true}", Json.toCompact(root.getObj("values")));
        assertEquals("Boolean", root.getObj("resultType").getString("dataType"));
        // a value the database computes: lite's statement, the engine's own plan shape around it
        LiteV1Api.Answer sum = generate.apply("|1+1");
        assertEquals(200, sum.status(), sum.json());
        assertEquals("sql", sqlNode(Json.parseObject(sum.json())).getString("_type"), sum.json());
        // print: refused, as the engine refuses it
        LiteV1Api.Answer printed = generate.apply("|print('x', 1)");
        assertEquals(500, printed.status(), printed.json());
    }

    /**
     * A VALUE ON EXECUTE (step 8's part B, items 8 and 9, 2026-11-30; each form ASKED of legend-engine 4.145.0 on H2 and
     * DuckDB by slice R's oracle, the pure/v1 net's {@code value.*} and {@code print.*} requests): a value the database
     * answers in legend-engine's relational frame of a {@code dataTypeBuilder}, byte for byte its default serializer's
     * layout, its one column labelled as lite's statement labels it (register S447); a value the program wrote and lite
     * folds, bare, as legend-engine writes the {@code ConstantResult} its executor answers for lite's constant plan
     * (S449); a print at the end of the query lifted by the door, its relation run and its text written in Java at the
     * edge -- legend-pure's text of the table, in the frame legend-engine answers that query in (S448), the print bound
     * to its runtime inside or outside alike; a storeless value run on the storeless runtime and answered bare, as
     * legend-engine answers it (the user's ruling of 2026-11-30); a mapped property's plain read labelled as legend-engine's
     * SQL leaves its column (S447, the computed label recorded).
     */
    @Test
    void e8_execute_aValue_isTheEnginesDataTypeResult_aWrittenOneBare_aFinalPrintLifted() {
        java.util.function.Function<String, LiteV1Api.Answer> run = text -> execute("{\"clientVersion\":\"vX_X_X\","
                + "\"function\":" + com.legend.edge.PureV1Routes.grammarToJsonLambda(text, false).json() + ",\"model\":"
                + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        String trades = "#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#";
        LiteV1Api.Answer count = run.apply("|" + trades + "->size()->from(trades::h2::RT)");
        assertEquals(200, count.status(), count.json());
        assertTrue(count.json().startsWith("{\"builder\": {\"_type\":\"dataTypeBuilder\",\"type\":\"Integer\"},"
                + " \"activities\": [{\"_type\":\"relational\",\"comment\":"), count.json());
        assertTrue(count.json().endsWith(", \"result\" : {\"columns\" : [\"value\"], \"rows\" : [{\"values\": [128]}]}}"),
                count.json());
        // a collection's elements, one a row; none, no row
        LiteV1Api.Answer regions = run.apply("|" + trades + "->limit(2)->map(r|$r.region)->from(trades::h2::RT)");
        assertEquals(200, regions.status(), regions.json());
        assertEquals("{\"columns\":[\"value\"],\"rows\":[{\"values\":[\"AMER\"]},{\"values\":[\"AMER\"]}]}",
                Json.toCompact(Json.parseObject(regions.json()).getObj("result")));
        assertEquals("{\"_type\":\"dataTypeBuilder\",\"type\":\"String\"}",
                Json.toCompact(Json.parseObject(regions.json()).getObj("builder")));
        // a value the program wrote: folded, nothing sent, bare
        assertEquals("\"abc\"", run.apply("|'abc'->from(trades::h2::RT)").json());
        assertEquals("true", run.apply("|true->from(trades::h2::RT)").json());
        // a print at the end: legend-pure's text of the relation, written in Java at the edge from its rows; the tail's
        // replace applied there too
        String table = "#TDS\n   year,region\n   2023,AMER\n   2023,AMER\n#";
        for (String print : List.of(trades + "->select(~[year, region])->limit(2)->from(trades::h2::RT)->toString()",
                trades + "->select(~[year, region])->limit(2)->toString()->from(trades::h2::RT)")) {
            LiteV1Api.Answer printed = run.apply("|" + print);
            assertEquals(200, printed.status(), printed.json());
            Json.Obj answer = Json.parseObject(printed.json());
            assertEquals("{\"_type\":\"dataTypeBuilder\",\"type\":\"String\"}", Json.toCompact(answer.getObj("builder")));
            assertEquals("{\"columns\":[\"value\"],\"rows\":[{\"values\":[" + Json.toCompact(table) + "]}]}",
                    Json.toCompact(answer.getObj("result")), print);
            // the activity reports the statement that ran: the relation's, which prints nothing
            assertFalse(activitySql(answer).contains("CAST"), activitySql(answer));
        }
        LiteV1Api.Answer replaced = run.apply("|" + trades + "->select(~[year, region])->limit(2)->from(trades::h2::RT)"
                + "->toString()->replace('A', 'B')");
        assertEquals(200, replaced.status(), replaced.json());
        assertTrue(replaced.json().contains(Json.toCompact(table.replace('A', 'B'))), replaced.json());
        // one request, one program: generatePlan of a lifted print plans the relation, the statement execute ran
        String printQuery = "|" + trades + "->select(~[year, region])->limit(2)->from(trades::h2::RT)->toString()";
        LiteV1Api.Answer printPlan = com.legend.edge.PureV1Routes.generatePlan("{\"clientVersion\":\"vX_X_X\","
                + "\"function\":" + com.legend.edge.PureV1Routes.grammarToJsonLambda(printQuery, false).json()
                + ",\"model\":" + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        assertEquals(200, printPlan.status(), printPlan.json());
        Json.Obj printRoot = Json.parseObject(printPlan.json()).getObj("rootExecutionNode");
        assertEquals("relationalTdsInstantiation", printRoot.getString("_type"), printPlan.json());
        assertEquals(activitySql(Json.parseObject(run.apply(printQuery).json())),
                sqlNode(Json.parseObject(printPlan.json())).getString("sqlQuery"));
        // a relation's print the door does not lift: refused by name, never lite's own text of the relation
        for (String unlifted : List.of(trades + "->select(~[year, region])->limit(2)->from(trades::h2::RT)->toString(true)",
                trades + "->select(~[year, region])->limit(2)->toString()->from(trades::h2::RT)->replace('A', 'B')",
                trades + "->select(~[year, region])->limit(2)->from(trades::h2::RT)->toString()->length()")) {
            LiteV1Api.Answer refused = run.apply("|" + unlifted);
            assertEquals(500, refused.status(), refused.json());
            assertTrue(refused.json().contains("a relation's print that legend-engine's door does not lift"),
                    unlifted + ": " + refused.json());
        }
        // a storeless value (the user's ruling of 2026-11-30 on the storeless case, register S451 until then): run on the storeless runtime, the in-process
        // DuckDB the connectors declare storeless, and answered bare, as legend-engine answers its ConstantResult
        assertEquals("2", run.apply("|1 + 1").json());
        assertEquals("\"abc\"", run.apply("|'abc'").json());
        assertEquals("[1,2,3]", run.apply("|[1, 2, 3]").json());
        // generatePlan answers the plan execute runs: a statement on the storeless runtime's connection
        String storelessPlan = com.legend.edge.PureV1Routes.generatePlan("{\"clientVersion\":\"vX_X_X\",\"function\":"
                + com.legend.edge.PureV1Routes.grammarToJsonLambda("|1 + 1", false).json() + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}").json();
        assertEquals("sql", sqlNode(Json.parseObject(storelessPlan)).getString("_type"), storelessPlan);
        // a value that is a mapped property's plain read: labelled as legend-engine's SQL leaves the column, H2's
        // upper case (the user's ruling of 2026-11-30 on S447); a computed one keeps lite's `value`
        String classes = "|trades::h2::Trade.all()->filter(t|$t.notional < 3.0)";
        String mapping = "->from(trades::h2::TradeMapping, trades::h2::RT)";
        LiteV1Api.Answer plain = run.apply(classes + "->map(t|$t.region)" + mapping);
        assertEquals(200, plain.status(), plain.json());
        assertEquals(List.of("REGION"), Json.parseObject(plain.json()).getObj("result").getStringArray("columns"));
        LiteV1Api.Answer computed = run.apply(classes + "->map(t|$t.year->toOne() + 1)" + mapping);
        assertEquals(200, computed.status(), computed.json());
        assertEquals(List.of("value"), Json.parseObject(computed.json()).getObj("result").getStringArray("columns"));
    }

    /**
     * A STORELESS QUERY ON THE PLATFORM'S ENGINE (the review of the rulings' build, 2026-11-30, S1-S3): a query that
     * names no runtime and reads no store runs on the storeless runtime -- model data alone, so the platform's own
     * in-process engine, filled with nothing and keyed by the stores alone -- never the project's database its Data
     * elements fill (a Data element no store declares refuses that one, not this); a query that reads a store and names
     * no runtime keeps the refusal by name; a storeless relation is refused alike by execute and generatePlan; the model
     * given as records (PureModelContextData) is given the storeless runtime's records.
     */
    @Test
    void e8_execute_aStorelessQuery_runsOnThePlatformsEngine_whateverTheModelsData() {
        String withData = model + """

                ###Data
                Data trades::h2::Orphan
                {
                  Relational
                  #{
                    NOWHERE.NOTHING:
                      'ID\\n1\\n';
                  }#
                }
                """;
        java.util.function.BiFunction<String, String, LiteV1Api.Answer> on = (code, text) -> execute(
                "{\"clientVersion\":\"vX_X_X\",\"function\":" + com.legend.edge.PureV1Routes.grammarToJsonLambda(text,
                        false).json() + ",\"model\":" + Json.toCompact(Map.of("_type", "text", "code", code))
                        + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        assertEquals("2", on.apply(withData, "|1 + 1").json());
        // a query that reads a store and names no runtime: the refusal by name, not the storeless runtime's
        LiteV1Api.Answer stored = on.apply(model, "|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->size()");
        assertEquals(500, stored.status(), stored.json());
        assertTrue(stored.json().contains("no runtime") && !stored.json().contains("storeless"), stored.json());
        // a storeless relation: refused by name, by execute and by generatePlan alike
        String relation = com.legend.edge.PureV1Routes.grammarToJsonLambda("|#TDS{\nid\n1\n}#", false).json();
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + relation + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        for (LiteV1Api.Answer refused : List.of(execute(request), com.legend.edge.PureV1Routes.generatePlan(request))) {
            assertEquals(500, refused.status(), refused.json());
            assertTrue(refused.json().contains("a query with no store answering a RELATION"), refused.json());
        }
        // the model as records: given the storeless runtime's records
        String records = com.legend.edge.PureV1Routes.grammarToJsonModel(model, false).json();
        assertEquals("2", execute("{\"clientVersion\":\"vX_X_X\",\"function\":" + com.legend.edge.PureV1Routes
                .grammarToJsonLambda("|1 + 1", false).json() + ",\"model\":" + records
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}").json());
    }

    /** A QUOTED COLUMN'S PLAIN READ (the review of the rulings' build, 2026-11-30, S5): labelled as the store writes it,
     *  never folded (legend-engine's SQL selects it quoted, and the database reports it as written); a bare one as H2
     *  folds it. */
    @Test
    void e8_execute_aQuotedColumnsPlainRead_isLabelledAsWritten() {
        String quoted = """
                ###Relational
                Database q::DB ( Table T ( ID INTEGER PRIMARY KEY, "First Name" VARCHAR(20), lower VARCHAR(20) ) )
                ###Pure
                Class q::P { first: String[0..1]; low: String[0..1]; }
                ###Mapping
                Mapping q::M ( q::P: Relational { ~mainTable [q::DB]T first: [q::DB]T."First Name", low: [q::DB]T.lower } )
                ###Connection
                RelationalDatabaseConnection q::C
                {
                  store: q::DB;
                  type: H2;
                  specification: LocalH2 { testDataSetupSqls: ['DROP TABLE IF EXISTS T', 'CREATE TABLE T (ID INT PRIMARY KEY, "First Name" VARCHAR(20), lower VARCHAR(20))', 'INSERT INTO T VALUES (1, \\'Ada\\', \\'x\\')']; };
                  auth: DefaultH2;
                }
                ###Runtime
                Runtime q::RT { mappings: [q::M]; connections: [q::DB: [c: q::C]]; }
                """;
        java.util.function.Function<String, LiteV1Api.Answer> run = text -> execute("{\"clientVersion\":\"vX_X_X\","
                + "\"function\":" + com.legend.edge.PureV1Routes.grammarToJsonLambda(text, false).json() + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", quoted)) + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        LiteV1Api.Answer first = run.apply("|q::P.all()->map(p|$p.first)->from(q::M, q::RT)");
        assertEquals(200, first.status(), first.json());
        assertEquals(List.of("First Name"), Json.parseObject(first.json()).getObj("result").getStringArray("columns"));
        LiteV1Api.Answer low = run.apply("|q::P.all()->map(p|$p.low)->from(q::M, q::RT)");
        assertEquals(200, low.status(), low.json());
        assertEquals(List.of("LOWER"), Json.parseObject(low.json()).getObj("result").getStringArray("columns"));
    }

    @Test
    void e8_execute_isTheEnginesResult_rowForRow() throws Exception {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = execute(request);
        assertEquals(200, a.status(), a.json());
        String engineText = resource("upstream-api/e8-groupby-sort.json");

        // the layout: the engine's streaming serializer's separators, byte for byte
        assertEquals(layout(engineText), layout(a.json()));

        Json.Obj lite = Json.parseObject(a.json());
        Json.Obj engine = Json.parseObject(engineText);
        assertEquals(Json.toCompact(inLitesVocabulary(engine.getObj("builder"))),
                Json.toCompact(lite.getObj("builder")));
        assertEquals(engine.getObj("result").getStringArray("columns"),
                lite.getObj("result").getStringArray("columns"));
        assertEquals(values(engine), values(lite));

        // the activity's SQL: the rows it answers on H2, as the plan's
        List<String> setup = sqlNode(Json.parseObject(resource("upstream-api/e9-groupby-sort.json")))
                .getObj("connection").getObj("datasourceSpecification")
                .getStringArray("testDataSetupSqls");
        assertEquals(rows(setup, activitySql(engine)), rows(setup, activitySql(lite)));
    }

    /**
     * The engine's TEXT on {@code pure/v1} execute (docs/OUTPUT_LAYER_DESIGN_2026_10_10.md §4 decision 2, §5 step 5;
     * the plan path program's step 2, 2026-10-18): a Float as Java prints a double, a DateTime with nine fraction
     * digits and {@code +0000}, a StrictDate its day -- measured against legend-engine 4.145.0
     * ({@code docs/execution-plan-boundary-2026-10-05/probes/engine-reference/results.txt} §2, the {@code lit-*}
     * cases) and, for the Float's layout beyond them, Java's own {@code Double.toString}. The VALUES stay Pure's: a
     * Decimal keeps its scale where the engine answers {@code 2.5} and {@code 5.0000000000000000} (register S104), and
     * {@code 3 * 1.1} is the double {@code 3.3000000000000003}, the engine's (S20 retired S105, 2026-11-17).
     */
    @Test
    void e8_execute_writesTheEnginesText_overPuresValues() {
        Map<String, String> cases = new LinkedHashMap<>();
        cases.put("1.5e15", "1.5E15");
        cases.put("2.5e-7", "2.5E-7");
        cases.put("1.1", "1.1");
        cases.put("2 * 1.5", "3.0");
        cases.put("12345678.5", Double.toString(12345678.5));
        cases.put("1234567.0", Double.toString(1234567.0));
        cases.put("1.0e7", Double.toString(1.0e7));
        cases.put("0.001", Double.toString(0.001));
        cases.put("1.0e-4", Double.toString(1.0e-4));
        cases.put("100.0", Double.toString(100.0));
        cases.put("-2.5e-7", Double.toString(-2.5e-7));
        cases.put("0.0", "0.0");
        // legend-engine's pure/v1 and compiled legend-pure answer the double (register S20, built 2026-11-17,
        // retires S105)
        cases.put("3 * 1.1", "3.3000000000000003");
        cases.put("%2024-01-02T10:30:00", "\"2024-01-02T10:30:00.000000000+0000\"");
        cases.put("%2024-01-02T10:30:00.123456789", "\"2024-01-02T10:30:00.123456789+0000\"");
        cases.put("%2024-01-02", "\"2024-01-02\"");
        cases.put("2.50D", "2.50");                                   // S104: the engine's 2.5
        cases.put("2 * 2.50D", "5.00");                               // S104: the engine's 5.0000000000000000
        cases.put("7", "7");
        cases.put("'a'", "\"a\"");
        cases.put("true", "true");
        List<String> wrong = new ArrayList<>();
        for (Map.Entry<String, String> c : cases.entrySet()) {
            String function = com.legend.edge.PureV1Routes.grammarToJsonLambda("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->extend(~v: r|"
                    + c.getKey() + ")->select(~[v])->limit(1)->from(trades::h2::RT)", false).json();
            LiteV1Api.Answer a = execute("{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":"
                    + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
            assertEquals(200, a.status(), c.getKey() + ": " + a.json());
            java.util.regex.Matcher m = java.util.regex.Pattern.compile("\\{\"values\": \\[(.*?)\\]\\}").matcher(a.json());
            String token = m.find() ? m.group(1) : "<no row: " + a.json() + ">";
            if (!token.equals(c.getValue())) {
                wrong.add(c.getKey() + " writes " + token + ", the engine's text is " + c.getValue());
            }
        }
        assertTrue(wrong.isEmpty(), String.join("\n", wrong));
    }

    /**
     * Leg 8 step 3: a model given as a {@code PureModelContextData} -- the JSON upstream Studio, an SDLC or Depot sends
     * -- is answered as its text is, on every route that takes a model: read into the records and compiled from them,
     * never printed and parsed again.
     */
    @Test
    void aModelGivenAsJson_isAnsweredAsItsTextIs_onEveryRoute() {
        LiteV1Api.Answer json = com.legend.edge.PureV1Routes.grammarToJsonModel(model, false);
        assertEquals(200, json.status(), json.json());
        String data = json.json();
        assertTrue(data.startsWith("{\"_type\":\"data\""), data.substring(0, Math.min(80, data.length())));
        for (String context : List.of(textModel(), data)) {
            assertEquals("{\"message\":\"OK\",\"defects\":[]}", com.legend.edge.PureV1Routes.compile(context).json());
        }
        // lite's own model/check takes the model as its text (lite's API v1 spec §1-§2, 2026-11-17)
        assertEquals("{\"errors\":[]}", LiteV1Planning.modelCheck(model));
        String execute = "{\"clientVersion\":\"vX_X_X\",\"function\":%s,\"model\":%s,"
                + "\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        String typeOf = "{\"model\":%s,\"lambda\":%s}";
        java.util.function.Function<String, List<String>> answers = context -> List.of(
                com.legend.edge.PureV1Routes.lambdaRelationType(typeOf.formatted(context, lambda)).json(),
                com.legend.edge.PureV1Routes.lambdaReturnType(typeOf.formatted(context, lambda)).json(),
                com.legend.edge.PureV1Routes.generatePlan(execute.formatted(lambda, context)).json(),
                // an execution's trace id is its own (a random UUID each run)
                execute(execute.formatted(lambda, context)).json()
                        .replaceAll("executionTraceID\\\\\" : \\\\\"[0-9a-f-]+", "executionTraceID"));
        List<String> fromText = answers.apply(textModel());
        assertEquals(fromText, answers.apply(data));
        // and a model that does not compile is refused alike, its message the same
        String broken = model + "\n###Pure\nClass trades::h2::Desk\n{\n  name: Strin[1];\n}\n";
        LiteV1Api.Answer brokenText = com.legend.edge.PureV1Routes.compile(Json.toCompact(Map.of("_type", "text", "code", broken)));
        assertEquals(400, brokenText.status(), brokenText.json());
        // its JSON with source information, as the text's error says where the element starts
        assertEquals(brokenText.json(), com.legend.edge.PureV1Routes.compile(com.legend.edge.PureV1Routes.grammarToJsonModel(broken, true).json()).json());
    }

    @Test
    void aModelContextOfAnotherKind_isRefusedByName() {
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.compile("{\"_type\":\"pointer\",\"sdlcInfo\":{}}");
        assertNotEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("PureModelContextData"), a.json());
    }

    /** {@code parameterValues}: a lambda's parameters bound to the request's values (Query app G1). */
    @Test
    void e8_execute_bindsParameterValues_scalarAndList() {
        String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda("{region:String[1], minQty:Integer[1], books:String[*]|"
                + "#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#"
                + "->filter(r|(($r.region == $region) && ($r.qty > $minQty)) && $r.book->in($books))"
                + "->select(~[region, book, qty])->from(trades::h2::RT)}", false).json();
        LiteV1Api.Answer a = execute("{\"function\":" + lam + ",\"model\":" + textModel()
                + ",\"parameterValues\":["
                + "{\"name\":\"region\",\"value\":{\"_type\":\"string\",\"value\":\"EMEA\"}},"
                + "{\"name\":\"minQty\",\"value\":{\"_type\":\"integer\",\"value\":5}},"
                + "{\"name\":\"books\",\"value\":{\"_type\":\"collection\",\"multiplicity\":{\"lowerBound\":1,\"upperBound\":1},"
                + "\"values\":[{\"_type\":\"string\",\"value\":\"Alpha\"}]}}]}");
        assertEquals(200, a.status(), a.json());
        List<Json.Node> rows = Json.parseObject(a.json()).getObj("result").getArr("rows").items();
        assertFalse(rows.isEmpty(), a.json());
        for (Json.Node r : rows) {
            List<Json.Node> v = ((Json.Obj) r).getArr("values").items();
            assertEquals("EMEA", ((Json.Str) v.get(0)).value());
            assertEquals("Alpha", ((Json.Str) v.get(1)).value());
            assertTrue(((Json.Num) v.get(2)).longValue() > 5, a.json());
        }
    }

    /**
     * A braced #TDS literal -- legend-engine's own form -- through grammarToJson and execute: the JSON's tdsString is
     * the text inside the braces, and execute reads that table, never a brace as a row (the Python / DataCube line's
     * report, 2026-10-13: a column "{" with rows id, 1, 2, "}"; with two columns, an IndexOutOfBoundsException).
     */
    @Test
    void e8_execute_aBracedTdsLiteral_readsTheTableInsideItsBraces() {
        String one = com.legend.edge.PureV1Routes.grammarToJsonLambda(
                "|#TDS{\nid\n1\n2\n}#->extend(~[h: x|1])->from(trades::h2::RT)", false).json();
        assertTrue(one.contains("\"tdsString\":\"\\nid\\n1\\n2\\n\""), one);
        assertEquals("{\"columns\":[\"id\",\"h\"],\"rows\":[{\"values\":[1,1]},{\"values\":[2,1]}]}",
                resultOf(execute("{\"function\":" + one + ",\"model\":" + textModel() + "}")));

        String two = com.legend.edge.PureV1Routes.grammarToJsonLambda(
                "|#TDS{\nid, name\n1, a\n}#->extend(~[h: x|1])->from(trades::h2::RT)", false).json();
        assertEquals("{\"columns\":[\"id\",\"name\",\"h\"],\"rows\":[{\"values\":[1,\"a\",1]}]}",
                resultOf(execute("{\"function\":" + two + ",\"model\":" + textModel() + "}")));
    }

    /**
     * PARK-34 (closed 2026-10-28): an execute over a Variant column answers legend-engine's builder -- the Variant's
     * path, its relationalType {@code SEMISTRUCTURED} -- and each Variant cell as the engine writes it, a string
     * holding the value's JSON; against the engine's own answers (4.145.0, {@code upstream-api/e8-variant-*.json}; the
     * probe's model and provenance in {@code variant-probe.pure}). RECORDED DIFFERENCE 3: a number inside the JSON
     * keeps the database's digits, where the engine re-spells it through its JSON library ({@code 2.50} as {@code 2.5};
     * docs/SEMANTICS_REGISTER.md S115).
     */
    @Test
    void e8_execute_aVariantColumn_isTheEnginesBuilder_itsCellsStringsOfJson() throws IOException {
        // the engine's computed Variant, a toVariant() of an integer column, asked of the model here
        Json.Obj engine = Json.parseObject(resource("upstream-api/e8-variant-computed.json"));
        String answer = executed("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->extend(~[ID: r|$r.qty, V: r|$r.qty"
                + "->toVariant()])->select(~[ID, V])->limit(4)->from(trades::h2::RT)");
        Json.Obj lite = Json.parseObject(answer);
        assertEquals(Json.toCompact(inLitesVocabulary(engine.getObj("builder"))), Json.toCompact(lite.getObj("builder")));
        assertEquals(layout(resource("upstream-api/e8-variant-computed.json")), layout(answer));
        // each row's Variant is a string holding its integer's JSON, on both sides
        for (Json.Obj side : List.of(engine, lite)) {
            for (Json.Node r : side.getObj("result").getArr("rows").items()) {
                List<Json.Node> row = ((Json.Obj) r).getArr("values").items();
                assertEquals(Json.str(Json.toCompact(row.get(0))), row.get(1), Json.toCompact(r));
            }
        }

        // the engine's stored Variant column's cells: an object, a list and a string, each a string of its JSON
        List<Json.Node> stored = new ArrayList<>();
        for (Json.Node r : Json.parseObject(resource("upstream-api/e8-variant-column.json")).getObj("result")
                .getArr("rows").items()) {
            stored.add(((Json.Obj) r).getArr("values").items().get(1));
        }
        assertEquals(List.of(Json.str("{\"a\":1,\"b\":[true,null,\"x\"],\"c\":2.5}"), Json.str("[1,2.5,\"s\"]"),
                Json.str("\"text\""), Json.nil()), stored);
        // and a JSON null, a value, is the string "null" where SQL's NULL is null
        List<Json.Node> nulls = new ArrayList<>();
        for (Json.Node r : Json.parseObject(resource("upstream-api/e8-variant-null.json")).getObj("result")
                .getArr("rows").items()) {
            nulls.add(((Json.Obj) r).getArr("values").items().get(1));
        }
        assertEquals(List.of(Json.nil(), Json.str("null")), nulls);
        // lite's: a text's, a list's and a decimal's Variant, each a string of its JSON as the engine's are
        Json.Obj values = Json.parseObject(executed("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->limit(1)->extend(~["
                + "S: r|'text'->toVariant(), L: r|[1, 2]->toVariant(), D: r|2.50D->toVariant()])->select(~[S, L, D])"
                + "->from(trades::h2::RT)"));
        List<Json.Node> row = ((Json.Obj) values.getObj("result").getArr("rows").items().get(0)).getArr("values").items();
        // recorded difference 3: the decimal keeps its digits, where the engine's library writes 2.5 (its 2.50 above)
        assertEquals(List.of(stored.get(2), Json.str("[1,2]"), Json.str("2.50")), row);
    }

    /** An execute of a lambda's grammar over the model, its answer's text; the answer must be a 200. */
    private String executed(String grammar) {
        String function = com.legend.edge.PureV1Routes.grammarToJsonLambda(grammar, false).json();
        LiteV1Api.Answer a = execute("{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":"
                + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
        assertEquals(200, a.status(), a.json());
        return a.json();
    }

    /** An execute's {@code result}, compact; its answer must be a 200. */
    private static String resultOf(LiteV1Api.Answer a) {
        assertEquals(200, a.status(), a.json());
        return Json.toCompact(Json.parseObject(a.json()).getObj("result"));
    }

    /** A TDS row's cell offset outside the row (TdsDesugars, a compile kind since W7): the product refuses the text
     *  (a 400, in legend-pure's sentence since the one catalog, stage B's BE, 2026-11-21); the edge answers as before
     *  W7, legend-pure's uncaught {@code IllegalStateException} and its sentence, a 500 (the P2 checkpoint audit's
     *  A-S2, 2026-11-16). */
    @Test
    void aRowsCellOffsetOutsideTheRow_isTheProductsRefusal_andTheEdgesUncaughtIllegalState() {
        java.util.function.Supplier<String> offset = () -> {
            throw new com.legend.error.TypeInferenceException(com.legend.error.CompileKind.ELEMENT_AT_OFFSET,
                    List.of("3", "2"));
        };
        LiteV1Api.Answer product = LiteV1Api.answer(offset);
        assertEquals(400, product.status(), product.json());
        assertEquals("compile", Json.parseObject(product.json()).getString("kind"), product.json());
        assertTrue(Json.parseObject(product.json()).getString("message").contains(
                "The system is trying to get an element at offset 3 where the collection is of size 2"), product.json());
        LiteV1Api.Answer edge = com.legend.edge.EngineEnvelope.answer(400, "COMPILATION", offset,
                com.legend.edge.PureMessages::compile,
                com.legend.edge.PureMessages::typeName, com.legend.edge.PureMessages::uncaught);
        assertEquals(500, edge.status(), edge.json());
        assertTrue(Json.parseObject(edge.json()).getString("message").startsWith("IllegalStateException: ")
                && Json.parseObject(edge.json()).getString("message").endsWith(
                        "The system is trying to get an element at offset 3 where the collection is of size 2"),
                edge.json());
    }

    @Test
    void e8_execute_aParameterWithNoValue_isRefused_aStrayValueIgnored_asTheEngineAnswers() {
        String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda("{region:String[1]|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#"
                + "->filter(r|$r.region == $region)->from(trades::h2::RT)}", false).json();
        LiteV1Api.Answer missing = execute("{\"function\":" + lam + ",\"model\":" + textModel() + "}");
        assertEquals(500, missing.status(), missing.json());
        assertTrue(Json.parseObject(missing.json()).getString("message").contains("Missing external parameter(s): region:String[1]"),
                missing.json());
        LiteV1Api.Answer stray = execute("{\"function\":" + lam + ",\"model\":" + textModel()
                + ",\"parameterValues\":[{\"name\":\"region\",\"value\":{\"_type\":\"string\",\"value\":\"EMEA\"}},"
                + "{\"name\":\"nope\",\"value\":{\"_type\":\"integer\",\"value\":1}}]}");
        // measured, 4.145.0: a value for no parameter of the lambda is ignored
        assertEquals(200, stray.status(), stray.json());
    }

    /**
     * E8 in upstream's Arrow format, its plan half ({@code arrowPlan}): the schema metadata is the engine's answer
     * to the same request (recorded with its bytes, {@code e8-arrow-groupby-sort.json}), recorded difference 1
     * applied to the builder; the activity's fields are the engine's (no {@code _type}); the SQL gives the engine's
     * rows on H2.
     */
    @Test
    void e8_arrowPlan_isTheEnginesMetadata_andItsSqlGivesTheEnginesRows() throws Exception {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = com.legend.edge.HostAnswers.arrowPlan(request, List.of(model), com.legend.edge.PureText.PURE_V1);
        assertEquals(200, a.status(), a.json());
        Json.Obj lite = Json.parseObject(a.json());
        Json.Obj liteMeta = lite.getObj("metadata");
        Json.Obj engineMeta = Json.parseObject(resource("upstream-api/e8-arrow-groupby-sort.json")).getObj("metadata");
        assertEquals(new ArrayList<>(engineMeta.fields().keySet()), new ArrayList<>(liteMeta.fields().keySet()));
        assertEquals(Json.toCompact(inLitesVocabulary(Json.parse(engineMeta.getString("legend.builder")))),
                liteMeta.getString("legend.builder"));
        assertEquals(engineMeta.getString("legend.columns"), liteMeta.getString("legend.columns"));
        Json.Obj engineActivity = (Json.Obj) ((Json.Arr) Json.parse(engineMeta.getString("legend.activities"))).items().get(0);
        Json.Obj liteActivity = (Json.Obj) ((Json.Arr) Json.parse(liteMeta.getString("legend.activities"))).items().get(0);
        assertEquals(new ArrayList<>(engineActivity.fields().keySet()), new ArrayList<>(liteActivity.fields().keySet()));
        assertEquals(lite.getString("sql"), liteActivity.getString("sql"));
        List<String> setup = sqlNode(Json.parseObject(resource("upstream-api/e9-groupby-sort.json")))
                .getObj("connection").getObj("datasourceSpecification")
                .getStringArray("testDataSetupSqls");
        assertEquals(rows(setup, engineActivity.getString("sql")), rows(setup, lite.getString("sql")));

        // the JSON answer's builder is the same, from the same writer
        assertEquals(Json.toCompact(Json.parseObject(execute(request).json()).getObj("builder")),
                liteMeta.getString("legend.builder"));
    }

    /**
     * E8 in upstream's Arrow format, served (track A, 2026-10-29): one zstd frame (raw blocks, read back here by the
     * frame's own layout) around an Arrow IPC stream that begins with a schema message carrying the engine's metadata
     * ({@code arrowPlan}'s keys, the same builder as the JSON answer's) and ends with the end marker; upstream's
     * headers. The values are {@code ArrowWriterTest}'s (pyarrow reads them); a graph fetch is answered in JSON, as
     * {@code arrowPlan} refuses it.
     */
    @Test
    void e8_executeArrow_isOneZstdFrameAroundAnArrowStreamWithTheEnginesMetadata() throws Exception {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.route("/api/pure/v1/execution/execute", "serializationFormat=ARROW_IPC",
                request, SHIPPED);
        assertEquals(200, a.status(), a.json());
        assertEquals("application/json", a.contentType());
        assertEquals("FormatNotSet", a.headers().get("x-legend-response-format"));
        byte[] frame = a.bytes();
        assertTrue(frame != null && frame.length > 14, "a binary answer");
        assertEquals(0x28, frame[0] & 0xFF);
        assertEquals(0xB5, frame[1] & 0xFF);
        assertEquals(0x2F, frame[2] & 0xFF);
        assertEquals(0xFD, frame[3] & 0xFF);
        byte[] stream = rawBlocks(frame);
        // the stream: the continuation marker first, the end marker last
        assertEquals(-1, stream[0]);
        assertEquals(-1, stream[3]);
        assertEquals(0, stream[stream.length - 1]);
        assertEquals(-1, stream[stream.length - 8]);
        String text = new String(stream, java.nio.charset.StandardCharsets.ISO_8859_1);
        Json.Obj engineMeta = Json.parseObject(resource("upstream-api/e8-arrow-groupby-sort.json")).getObj("metadata");
        for (String key : List.of("legend.builder", "legend.activities", "legend.columns")) {
            assertTrue(text.contains(key), key);
        }
        // the builder is the JSON answer's, byte for byte, and the columns are the engine's
        assertTrue(text.contains(Json.toCompact(Json.parseObject(execute(request).json()).getObj("builder"))),
                "the schema carries the JSON answer's builder");
        assertTrue(text.contains(engineMeta.getString("legend.columns")), "the engine's column names");
        // the plan's facts ride as each field's metadata
        assertTrue(text.contains("legend.type") && text.contains("legend.slot"), "the field metadata");

        String trading = resource("upstream-api/query-app/trading.pure");
        String fetch = com.legend.edge.PureV1Routes.grammarToJsonLambda("|demo::trading::Trade.all()->graphFetch(#{demo::trading::Trade{tradeId}}#)"
                + "->serialize(#{demo::trading::Trade{tradeId}}#)->from(demo::trading::TradingMapping, demo::trading::H2Runtime)", false).json();
        LiteV1Api.Answer graph = com.legend.edge.PureV1Routes.executeArrow("{\"function\":" + fetch + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", trading)) + "}", SHIPPED,
                LiteV1Api.Models.COMPILED);
        assertEquals(500, graph.status(), graph.json());
        assertTrue(Json.parseObject(graph.json()).getString("message").contains("graph fetch"), graph.json());
    }

    /** A query with no store under ARROW_IPC (step 8's part B, round 2, item 6 (a), 2026-11-30): legend-engine's own
     *  Java answers such a lambda's ConstantResult, and its ResultManager answers a constant as its JSON whatever the
     *  format asked (read in the pinned sources), so the Arrow route answers the JSON route's answer, bare; until then
     *  it was refused by name. A store query's value under ARROW_IPC is still refused by name (register S460). */
    @Test
    void e8_executeArrow_aQueryWithNoStore_isAnsweredAsTheJsonRouteAnswersIt() {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":"
                + com.legend.edge.PureV1Routes.grammarToJsonLambda("|1 + 1", false).json() + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.route("/api/pure/v1/execution/execute",
                "serializationFormat=ARROW_IPC", request, SHIPPED);
        assertEquals(200, a.status(), a.json());
        assertEquals("2", a.json());
        assertEquals("application/json", a.contentType());
        assertEquals(execute(request).json(), a.json(), "the JSON route's answer");
    }

    /** The content of a zstd frame of raw blocks (RFC 8878: the magic, the frame header with an 8-byte content size
     *  and a window descriptor, then blocks of a 3-byte header each), as the writer lays it out. */
    private static byte[] rawBlocks(byte[] frame) {
        int at = 4 + 1 + 1 + 8;
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        while (true) {
            int header = (frame[at] & 0xFF) | ((frame[at + 1] & 0xFF) << 8) | ((frame[at + 2] & 0xFF) << 16);
            boolean last = (header & 1) == 1;
            int type = (header >>> 1) & 3;
            int size = header >>> 3;
            assertEquals(0, type, "a raw block");
            out.write(frame, at + 3, size);
            at += 3 + size;
            if (last) {
                break;
            }
        }
        return out.toByteArray();
    }

    /** The Arrow plan half runs only the models its host serves; a graph fetch has no Arrow answer. */
    @Test
    void e8_arrowPlan_refusesAModelItsHostDoesNotServe_andAGraphFetch() throws IOException {
        String request = "{\"function\":" + lambda + ",\"model\":" + textModel() + "}";
        LiteV1Api.Answer other = com.legend.edge.HostAnswers.arrowPlan(request, List.of(model + "\n"), com.legend.edge.PureText.PURE_V1);
        assertEquals(500, other.status(), other.json());
        assertTrue(Json.parseObject(other.json()).getString("message").contains("the models it serves"), other.json());

        String trading = resource("upstream-api/query-app/trading.pure");
        String fetch = com.legend.edge.PureV1Routes.grammarToJsonLambda("|demo::trading::Trade.all()->graphFetch(#{demo::trading::Trade{tradeId}}#)"
                + "->serialize(#{demo::trading::Trade{tradeId}}#)->from(demo::trading::TradingMapping, demo::trading::H2Runtime)", false).json();
        LiteV1Api.Answer graph = com.legend.edge.HostAnswers.arrowPlan("{\"function\":" + fetch + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", trading)) + "}", List.of(trading), com.legend.edge.PureText.PURE_V1);
        assertEquals(500, graph.status(), graph.json());
        assertTrue(Json.parseObject(graph.json()).getString("message").contains("graph fetch"), graph.json());
    }

    /**
     * E8 for a host that runs the SQL on its own database ({@code jsonPlan} then {@code jsonAnswer}, the tab's:
     * docs/ONE_PLATFORM_PROGRAM_2026_10_12.md C1; typed rows since 2026-10-27, the result boundary program's phase 3):
     * the plan's {@code run} is the typed statement the server runs, and the host's rows, handed back as it read them,
     * are decoded by the plan's result columns and written by the server's own writer: the server's answer text, byte
     * for byte (the trace id each answer's own). A graph fetch's plan runs its own statement, which the Arrow half
     * refuses.
     */
    @Test
    void e8_jsonPlanThenJsonAnswer_isTheServersAnswerText_andAGraphFetchIsPlanned() throws Exception {
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + textModel()
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        // a host runs one statement and none of its target's loads (until B3): a connection's test data is refused by
        // name, never left for the host's database to fail on (the A checkpoint's finding of B3's prep, 2026-11-10)
        LiteV1Api.Answer loading = com.legend.edge.HostAnswers.jsonPlan(request, List.of(model), com.legend.edge.PureText.PURE_V1);
        assertEquals(500, loading.status(), loading.json());
        assertTrue(loading.json().contains("reads what its target loads first"), loading.json());
        // the host's own model holds its data itself (the tab's tables, Python's frames): the same model with no test
        // data, whose statement is the server's
        String hosted = withoutTestData(model);
        String hostedRequest = "{\"clientVersion\":\"vX_X_X\",\"function\":" + lambda
                + ",\"model\":" + Json.toCompact(Map.of("_type", "text", "code", hosted))
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        LiteV1Api.Answer a = com.legend.edge.HostAnswers.jsonPlan(hostedRequest, List.of(hosted), com.legend.edge.PureText.PURE_V1);
        assertEquals(200, a.status(), a.json());
        Json.Obj plan = Json.parseObject(a.json());
        // 2026-11-12 (C1's second half): the host's execution's id, minted with the plan half it runs ("execution")
        assertEquals(List.of("sql", "run", "raises", "sites", "siteWords", "shape", "resultColumns", "execution", "builder", "activities", "columns"),
                new ArrayList<>(plan.fields().keySet()));
        assertEquals("RELATION", plan.getString("shape"));
        Json.Obj activity = (Json.Obj) plan.getArr("activities").items().get(0);
        assertEquals(plan.getString("sql"), activity.getString("sql"));
        assertEquals("-- \"executionTraceID\" : \"" + plan.getString("execution") + "\"", activity.getString("comment"),
                "the plan half's activity names the host's execution");
        // the run statement on the same database the server's runner reads: its rows, as a host's driver reads them,
        // written by the server's writer, are the server's text
        List<String> setup = sqlNode(Json.parseObject(resource("upstream-api/e9-groupby-sort.json")))
                .getObj("connection").getObj("datasourceSpecification")
                .getStringArray("testDataSetupSqls");
        String hostRows = hostRows(setup, plan.getString("run"));
        LiteV1Api.Answer answered = com.legend.edge.HostAnswers.jsonAnswer(a.json(), hostRows);
        assertEquals(200, answered.status(), answered.json());
        assertTrue(answered.json().contains(plan.getString("execution")),
                "the answer written from the host's rows reports the same execution: " + answered.json());
        java.util.function.UnaryOperator<String> traced = t -> t.replaceAll("executionTraceID\\\\\" : \\\\\"[0-9a-f-]{36}", "ID");
        assertEquals(traced.apply(execute(request).json()), traced.apply(answered.json()));
        // its host's models only, as the Arrow half
        assertEquals(500, com.legend.edge.HostAnswers.jsonPlan(hostedRequest, List.of(hosted + "\n"), com.legend.edge.PureText.PURE_V1).status());
        // a plan that is not jsonPlan's: refused, never cast
        assertEquals(500, com.legend.edge.HostAnswers.jsonAnswer("{\"builder\":5}", "[]").status());
        // a value's answer (one value, or a list of them; step 8's part B, item 8, 2026-11-30): the Arrow half refuses
        // it by name, what legend-engine answers there unasked; the JSON half plans the statement the host runs, and
        // its answer written from the host's rows is the server's text, legend-engine's relational frame of a
        // dataTypeBuilder
        for (String value : List.of("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->size()->from(trades::h2::RT)",
                "|[1, 2]->from(trades::h2::RT)")) {
            String function = com.legend.edge.PureV1Routes.grammarToJsonLambda(value, false).json();
            LiteV1Api.Answer arrow = com.legend.edge.HostAnswers.arrowPlan("{\"function\":" + function + ",\"model\":"
                    + textModel() + "}", List.of(model), com.legend.edge.PureText.PURE_V1);
            assertEquals(500, arrow.status(), arrow.json());
            assertTrue(arrow.json().contains("ARROW_IPC serialization is unprobed"), value + ": " + arrow.json());
            LiteV1Api.Answer valuePlan = com.legend.edge.HostAnswers.jsonPlan("{\"function\":" + function
                    + ",\"model\":" + Json.toCompact(Map.of("_type", "text", "code", hosted)) + "}", List.of(hosted),
                    com.legend.edge.PureText.PURE_V1);
            assertEquals(200, valuePlan.status(), valuePlan.json());
            Json.Obj planned = Json.parseObject(valuePlan.json());
            assertEquals("VALUE", planned.getString("shape"), valuePlan.json());
            assertEquals("{\"_type\":\"dataTypeBuilder\",\"type\":\"Integer\"}", Json.toCompact(planned.getObj("builder")));
            assertEquals(List.of("value"), planned.getStringArray("columns"));
            LiteV1Api.Answer valueAnswer = com.legend.edge.HostAnswers.jsonAnswer(valuePlan.json(),
                    hostRows(setup, planned.getString("run")));
            assertEquals(200, valueAnswer.status(), valueAnswer.json());
            LiteV1Api.Answer served = execute("{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":"
                    + textModel() + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}");
            assertEquals(200, served.status(), served.json());
            assertEquals(Json.toCompact(Json.parseObject(served.json()).getObj("result")),
                    Json.toCompact(Json.parseObject(valueAnswer.json()).getObj("result")), value);
            assertEquals(layout(served.json()), layout(valueAnswer.json()), value);
        }

        String trading = withoutTestData(resource("upstream-api/query-app/trading.pure"));
        String fetch = com.legend.edge.PureV1Routes.grammarToJsonLambda("|demo::trading::Trade.all()->graphFetch(#{demo::trading::Trade{tradeId}}#)"
                + "->serialize(#{demo::trading::Trade{tradeId}}#)->from(demo::trading::TradingMapping, demo::trading::H2Runtime)", false).json();
        LiteV1Api.Answer graph = com.legend.edge.HostAnswers.jsonPlan("{\"function\":" + fetch + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", trading)) + "}", List.of(trading), com.legend.edge.PureText.PURE_V1);
        assertEquals(200, graph.status(), graph.json());
        Json.Obj graphPlan = Json.parseObject(graph.json());
        assertEquals(List.of("sql", "run", "raises", "sites", "siteWords", "shape", "resultColumns", "builder"),
                new ArrayList<>(graphPlan.fields().keySet()));
        assertEquals("OBJECTS", graphPlan.getString("shape"));
        assertEquals("{\"_type\":\"json\"}", Json.toCompact(graphPlan.getObj("builder")));
        assertEquals(graphPlan.getString("sql"), graphPlan.getString("run"));
        // one object is written bare, as execute writes it: the host's row holds the object's JSON, as its database
        // built it
        String objects = ((Json.Obj) graphPlan.getArr("resultColumns").items().get(0)).getString("name");
        assertEquals("{\"builder\":{\"_type\":\"json\"},\"values\":{\"tradeId\":1}}",
                com.legend.edge.HostAnswers.jsonAnswer(graph.json(), Json.toCompact(List.of(Map.of(objects, "{\"tradeId\":1}"))))
                        .json());
    }

    /**
     * A host's models (LiteV1Api.Models): a model given as text is compiled by the host's hook -- a held model's, where
     * the host holds that text -- and answered exactly as when compiled for the request, on every route that compiles one.
     */
    @Test
    void route_compilesATextModelByTheHostsModels() {
        com.legend.HeldModels held = new com.legend.HeldModels();
        int handle = held.hold(model);
        try {
            int[] uses = new int[1];
            LiteV1Api.Models models = new LiteV1Api.Models() {
                @Override
                public <T> T with(String t, java.util.function.Function<com.legend.compiler.element.ModelContext, T> use) {
                    uses[0]++;
                    return held.withText(t, use);
                }
            };
            String typed = "{\"model\":" + textModel() + ",\"lambda\":" + lambda + "}";
            String plan = "{\"function\":" + lambda + ",\"model\":" + textModel() + "}";
            assertEquals(com.legend.edge.PureV1Routes.lambdaRelationType(typed),
                    com.legend.edge.PureV1Routes.route("/api/pure/v1/compilation/lambdaRelationType", null, typed, NO_RUN, models));
            assertEquals(com.legend.edge.PureV1Routes.lambdaReturnType(typed),
                    com.legend.edge.PureV1Routes.route("/api/pure/v1/compilation/lambdaReturnType", null, typed, NO_RUN, models));
            assertEquals(com.legend.edge.PureV1Routes.generatePlan(plan),
                    com.legend.edge.PureV1Routes.route("/api/pure/v1/execution/generatePlan", null, plan, NO_RUN, models));
            assertEquals(3, uses[0], "each route compiled its model through the host's hook");
        } finally {
            held.release(handle);
        }
    }

    /** route: each path answers as its endpoint does; any other is 404 in the engine's shape; execute runs through the runner. */
    @Test
    void route_answersEachPathAsItsEndpoint() {
        assertEquals(com.legend.edge.PureV1Routes.grammarToJsonLambda(query, false),
                com.legend.edge.PureV1Routes.route("/api/pure/v1/grammar/grammarToJson/lambda", "returnSourceInformation=false", query, NO_RUN));
        assertEquals(com.legend.edge.PureV1Routes.grammarToJsonLambda(query, true),
                com.legend.edge.PureV1Routes.route("/api/pure/v1/grammar/grammarToJson/lambda", null, query, NO_RUN));
        assertEquals(com.legend.edge.PureV1Routes.jsonToGrammarLambda(lambda, "STANDARD"),
                com.legend.edge.PureV1Routes.route("/api/pure/v1/grammar/jsonToGrammar/lambda", "renderStyle=STANDARD", lambda, NO_RUN));
        String typed = "{\"model\":" + textModel() + ",\"lambda\":" + lambda + "}";
        assertEquals(com.legend.edge.PureV1Routes.lambdaRelationType(typed),
                com.legend.edge.PureV1Routes.route("/api/pure/v1/compilation/lambdaRelationType", null, typed, NO_RUN));

        LiteV1Api.Answer missing = com.legend.edge.PureV1Routes.route("/api/pure/v1/nope", null, "", NO_RUN);
        assertEquals(404, missing.status());
        assertEquals("{\"code\":-1,\"message\":\"no such legend-engine API in legend-lite: /api/pure/v1/nope\",\"status\":\"error\"}",
                missing.json());
        // lite's own routes refuse a path that names no operation in lite's one shape, kind request (lite's API v1 spec
        // §3, 2026-11-17; until then the engine's envelope)
        LiteV1Api.Answer nope = lite("/api/lite/v1/nope", "");
        assertEquals(400, nope.status(), nope.json());
        assertEquals("{\"kind\":\"request\",\"message\":\"no such legend-lite API: /api/lite/v1/nope\"}", nope.json());
        // the product names no legend-engine path: one of its, unknown to lite's own routes, is answered in lite's words
        // (B7, the orchestrator's ruling (3) of 2026-11-17; until then "no such legend-engine API in legend-lite")
        assertEquals("{\"kind\":\"request\",\"message\":\"no such legend-lite API: /api/pure/v1/nope\"}",
                lite("/api/pure/v1/nope", "").json());

        String[] ran = new String[1];
        LiteV1Api.Answer refused = com.legend.edge.PureV1Routes.route("/api/pure/v1/execution/execute", null,
                "{\"function\":" + lambda + ",\"model\":" + textModel() + "}", (q, runtime, output) -> {
                    // the host's door is handed the compiled query and its runtime: the door plans and runs it (slice 5)
                    ran[0] = runtime;
                    throw new IllegalArgumentException("not here");
                });
        assertEquals("trades::h2::RT", ran[0]);
        assertEquals(500, refused.status(), refused.json());
        assertEquals("IllegalArgumentException: not here", Json.parseObject(refused.json()).getString("message"));
    }

    /** A host's own refusal (its database refusing, say) is a database's refusal in the engine's shape. */
    @Test
    void refused_isTheEnginesErrorShape() {
        LiteV1Api.Answer a = com.legend.edge.EngineEnvelope.refused("ConversionException: no");
        assertEquals(500, a.status());
        assertEquals("{\"code\":-1,\"message\":\"ConversionException: no\",\"status\":\"error\"}", a.json());
    }

    /**
     * G2: a graph fetch through execute is the engine's JSON result -- its recorded answers for
     * the Query app's demo model, compared as JSON trees: one object bare, none as [], checked
     * results with their defects, nesting across to-one and to-many, derived properties.
     */
    @Test
    void e8_execute_graphFetch_isTheEnginesJsonResult() throws IOException {
        String trading = resource("upstream-api/query-app/trading.pure");
        String modelContext = Json.toCompact(Map.of("_type", "text", "code", trading));
        Json.Arr cases = (Json.Arr) Json.parse(resource("upstream-api/query-app/graph-fetch-execute.json"));
        for (Json.Node n : cases.items()) {
            Json.Obj c = (Json.Obj) n;
            String q = c.getString("query");
            String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda(q, false).json();
            LiteV1Api.Answer a = execute("{\"function\":" + lam + ",\"model\":" + modelContext + "}");
            assertEquals(200, a.status(), q + " -> " + a.json());
            assertEquals(Json.toCompact(c.get("engine")), Json.toCompact(Json.parse(a.json())), q);
        }
    }

    /** A program that writes executes from its plan (docs/WRITES_DESIGN_2026_10_18.md §8, leg 7): its staged rows are
     *  its answer, in the engine's TDS shape, and the write runs on a database of its own -- the in-memory database the
     *  runner shares by the target is never changed, so the next read answers as the test data has it (decision A). */
    @Test
    void e8_execute_aProgramThatWrites_runsFromItsPlan() {
        String code = """
                ###Relational
                Database w::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(20)) )
                ###Connection
                RelationalDatabaseConnection w::Conn {
                  store: w::DB;
                  type: H2;
                  specification: LocalH2 { testDataSetupCSV: 'default\\nT\\nID,NAME\\n1,a\\n2,b\\n'; };
                  auth: DefaultH2;
                }
                ###Runtime
                Runtime w::RT { mappings: [ ]; connections: [ w::DB: [ c: w::Conn ] ]; }
                """;
        String modelContext = Json.toCompact(Map.of("_type", "text", "code", code));
        String write = com.legend.edge.PureV1Routes.grammarToJsonLambda("{|let s = #>{w::DB.T}#->filter(r|$r.ID == 1)"
                + "->meta::legend::lite::stage(); #>{w::DB.T}#->delete(r|$r.ID == 1); $s->select(~[NAME])"
                + "->from(w::RT);}", false).json();
        LiteV1Api.Answer a = execute("{\"function\":" + write + ",\"model\":" + modelContext + "}");
        assertEquals(200, a.status(), a.json());
        Json.Arr rows = Json.parseObject(a.json()).getObj("result").getArr("rows");
        assertEquals(1, rows.items().size(), a.json());
        assertEquals("a", ((Json.Str) ((Json.Obj) rows.items().get(0)).getArr("values").items().get(0)).value());
        String read = com.legend.edge.PureV1Routes.grammarToJsonLambda("|#>{w::DB.T}#->select(~[NAME])->sort(~NAME->ascending())"
                + "->from(w::RT)", false).json();
        LiteV1Api.Answer after = execute("{\"function\":" + read + ",\"model\":" + modelContext + "}");
        assertEquals(200, after.status(), after.json());
        assertEquals(2, Json.parseObject(after.json()).getObj("result").getArr("rows").items().size(), after.json());
    }

    /** An enumeration column executes as the engine answers it: typed String in the TDS builder (measured, 4.145.0). */
    @Test
    void e8_execute_anEnumerationColumn_isAStringInTheBuilder() throws IOException {
        String trading = resource("upstream-api/query-app/trading.pure");
        String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda("|demo::trading::Firm.all()->project(~[r:x|$x.region, n:x|$x.legalName])"
                + "->from(demo::trading::TradingMapping, demo::trading::H2Runtime)", false).json();
        LiteV1Api.Answer a = execute("{\"function\":" + lam + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", trading)) + "}");
        assertEquals(200, a.status(), a.json());
        Json.Obj col = (Json.Obj) Json.parseObject(a.json()).getObj("builder").getArr("columns").items().get(0);
        assertEquals("String", col.getString("type"));
        assertEquals("AMER", ((Json.Str) ((Json.Obj) Json.parseObject(a.json()).getObj("result").getArr("rows").items().get(0))
                .getArr("values").items().get(0)).value());
    }

    /** C1: a model compiles whole -- elements and every body -- or answers its first failure, 400. */
    @Test
    void c1_compile_okOrTheFirstFailure_asTheEngineAnswers() {
        LiteV1Api.Answer ok = com.legend.edge.PureV1Routes.compile(textModel());
        assertEquals(200, ok.status(), ok.json());
        assertEquals("OK", Json.parseObject(ok.json()).getString("message"));
        assertTrue(Json.parseObject(ok.json()).getArr("defects").items().isEmpty(), ok.json());

        // a function body that does not type: the engine answers 400 COMPILATION (measured, 4.145.0)
        String bad = model + "\n###Pure\nfunction trades::h2::broken(): Any[*] { #>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[nope]) }\n";
        LiteV1Api.Answer refused = com.legend.edge.PureV1Routes.compile(Json.toCompact(Map.of("_type", "text", "code", bad)));
        assertEquals(400, refused.status(), refused.json());
        Json.Obj o = Json.parseObject(refused.json());
        assertEquals("COMPILATION", o.getString("errorType"));
        assertTrue(o.getString("message").contains("trades::h2::broken"), refused.json());
    }

    /** Lite's own #TS operations are closed: a key neither reads is refused by name, kind request, before anything is
     *  read (the final audit of 9af16fbe58's J4, 2026-11-14; lite's API v1 spec §2-§3, 2026-11-17: ts/item and
     *  ts/statement); the keys each reads are answered as before. */
    @Test
    void liteTsRoutes_refuseAKeyTheyDoNotRead() {
        LiteV1Api.Answer item = lite("ts/item", "{\"text\":\"a = b\",\"sql\":\"select 1\"}");
        // refused as the model routes' closed requests are (ModelChangesRequestsAreClosedTest): by name, never answered
        assertEquals(400, item.status(), item.json());
        assertEquals("request", Json.parseObject(item.json()).getString("kind"), item.json());
        assertTrue(item.json().contains("a ts/item request has no key sql"), item.json());
        LiteV1Api.Answer read = lite("ts/item", "{\"text\":\"a = b\"}");
        assertEquals(200, read.status(), read.json());
        LiteV1Api.Answer shown = lite("ts/statement", "{\"model\":\"\",\"query\":{},\"sql\":\"select 1\"}");
        assertEquals(400, shown.status(), shown.json());
        assertTrue(shown.json().contains("a ts/statement request has no key sql"), shown.json());
    }

    /**
     * legend-lite's own {@code model/check} (leg 6; lite's API v1 spec §2, 2026-11-17): the same whole-model compile,
     * EVERY error answered, 200, each in lite's one shape ({@code {kind, message, where}}) -- both of two bodies that
     * do not type, where legend-engine's route answers the first; an element error alone, since it stops the compile;
     * none when the model compiles. The model travels as its text; anything else is refused by name, kind request.
     */
    @Test
    void liteCompile_answersEveryError_whereTheEnginesRouteAnswersTheFirst() {
        LiteV1Api.Answer ok = lite("model/check", Json.toCompact(Map.of("model", model)));
        assertEquals(200, ok.status(), ok.json());
        assertEquals("{\"errors\":[]}", ok.json());

        String twoText = model + "\n###Pure\n"
                + "function trades::h2::broken(): Any[*] { #>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[nope]) }\n"
                + "function trades::h2::alsoBroken(): Any[*] { #>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[nada]) }\n";
        LiteV1Api.Answer every = lite("model/check", Json.toCompact(Map.of("model", twoText)));
        assertEquals(200, every.status(), every.json());
        List<String> messages = new ArrayList<>();
        for (Json.Node e : Json.parseObject(every.json()).getArr("errors").items()) {
            assertEquals("compile", ((Json.Obj) e).getString("kind"), every.json());
            messages.add(((Json.Obj) e).getString("message"));
        }
        assertEquals(2, messages.size(), every.json());
        assertTrue(messages.get(0).contains("trades::h2::alsoBroken"), every.json());
        assertTrue(messages.get(1).contains("trades::h2::broken"), every.json());
        String two = Json.toCompact(Map.of("_type", "text", "code", twoText));
        LiteV1Api.Answer first = com.legend.edge.PureV1Routes.route("/api/pure/v1/compilation/compile", null, two, NO_RUN);
        assertEquals(400, first.status(), first.json());
        assertEquals(messages.get(0), Json.parseObject(first.json()).getString("message"));

        String elementText = model + "\n###Pure\nClass trades::h2::Desk\n{\n  name: Strin[1];\n}\n";
        LiteV1Api.Answer one = lite("model/check", Json.toCompact(Map.of("model", elementText)));
        assertEquals(200, one.status(), one.json());
        List<Json.Node> errors = Json.parseObject(one.json()).getArr("errors").items();
        assertEquals(1, errors.size(), one.json());
        assertEquals(Json.parseObject(com.legend.edge.PureV1Routes.compile(Json.toCompact(Map.of("_type", "text",
                "code", elementText))).json()).getString("message"), ((Json.Obj) errors.get(0)).getString("message"));

        // a model given as anything but its text (a model context, the engine's form) is refused by name
        LiteV1Api.Answer unread = lite("model/check", "{\"model\":{\"_type\":\"pointer\",\"sdlcInfo\":{}}}");
        assertEquals(400, unread.status(), unread.json());
        assertEquals("{\"kind\":\"request\",\"message\":\"the request's model is not a string\"}", unread.json());
    }

    /**
     * A failure outside a route (the boundary's own operations, which the tab and Python fold) is named as the routes
     * name it, in lite's kinds (lite's API v1 spec §3, 2026-11-17): {@code parse} and {@code compile} when the text is
     * refused, else {@code internal} with the failure's class.
     */
    @Test
    void aFailureOutsideARoute_isNamedAsTheRoutesNameIt() {
        RuntimeException parse = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> com.legend.Compiler.parseQuery("1 +"));
        assertEquals(LiteV1Api.Kind.PARSE, LiteV1Api.refusal(parse).kind());
        assertEquals(parse.getMessage(), LiteV1Api.refusal(parse).message());
        RuntimeException compile = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> com.legend.Compiler.compileModel("Class demo::Desk\n{\n  name: Strin[1];\n}\n"));
        assertEquals(LiteV1Api.Kind.COMPILE, LiteV1Api.refusal(compile).kind());
        assertEquals(new LiteV1Api.Refusal(LiteV1Api.Kind.INTERNAL, "IllegalArgumentException: no", null, null),
                LiteV1Api.refusal(new IllegalArgumentException("no")));
        assertEquals(new LiteV1Api.Refusal(LiteV1Api.Kind.INTERNAL, "NullPointerException: broke", null, null),
                LiteV1Api.refusal(new NullPointerException("broke")));
    }

    /** E6: a lambda's result type, named as the engine names it (measured, 4.145.0). */
    @Test
    void e6_lambdaReturnType_namesTheTypeAsTheEngineDoes() {
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[region])", "meta::pure::metamodel::relation::Relation");
        expected.put("|1 + 2", "Integer");
        expected.put("|'a'", "String");
        expected.put("|%2024-01-01", "StrictDate");
        for (Map.Entry<String, String> e : expected.entrySet()) {
            String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda(e.getKey(), false).json();
            LiteV1Api.Answer a = com.legend.edge.PureV1Routes.lambdaReturnType("{\"model\":" + textModel() + ",\"lambda\":" + lam + "}");
            assertEquals(200, a.status(), a.json());
            assertEquals(e.getValue(), Json.parseObject(a.json()).getString("returnType"), e.getKey());
        }
        String unbound = com.legend.edge.PureV1Routes.grammarToJsonLambda("|$x.nope", false).json();
        LiteV1Api.Answer refused = com.legend.edge.PureV1Routes.lambdaReturnType("{\"model\":" + textModel() + ",\"lambda\":" + unbound + "}");
        assertEquals(400, refused.status(), refused.json());
        assertEquals("COMPILATION", Json.parseObject(refused.json()).getString("errorType"));
    }

    /**
     * A query WITH parameters types as its body, the parameters in scope at their declared types --
     * as the engine answers (and as upstream's Query asks while a query is edited, before any value
     * exists). Before 2026-10-01 lite answered the lambda's own function type
     * ({@code LambdaFunction<{Integer[1] -> Relation<...>[1]}>}) and a one-"column" relation type.
     */
    @Test
    void e5e6_aQueryWithParameters_typesAsItsBody() {
        String select = "#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#->select(~[region])";
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("{n: Integer[1]|$n + 2}", "Integer");
        expected.put("{r: String[1]|" + select + "->filter(x|$x.region == $r)}", "meta::pure::metamodel::relation::Relation");
        for (Map.Entry<String, String> e : expected.entrySet()) {
            String lam = com.legend.edge.PureV1Routes.grammarToJsonLambda(e.getKey(), false).json();
            LiteV1Api.Answer a = com.legend.edge.PureV1Routes.lambdaReturnType("{\"model\":" + textModel() + ",\"lambda\":" + lam + "}");
            assertEquals(200, a.status(), a.json());
            assertEquals(e.getValue(), Json.parseObject(a.json()).getString("returnType"), e.getKey());
        }
        String withParameter = com.legend.edge.PureV1Routes.grammarToJsonLambda("{r: String[1]|" + select + "->filter(x|$x.region == $r)}", false).json();
        String without = com.legend.edge.PureV1Routes.grammarToJsonLambda("|" + select, false).json();
        LiteV1Api.Answer typed = com.legend.edge.PureV1Routes.lambdaRelationType("{\"model\":" + textModel() + ",\"lambda\":" + withParameter + "}");
        assertEquals(200, typed.status(), typed.json());
        assertEquals(com.legend.edge.PureV1Routes.lambdaRelationType("{\"model\":" + textModel() + ",\"lambda\":" + without + "}").json(), typed.json(),
                "the same columns as the query without its parameter");
    }

    // ---------------------------------------------------------------------

    /** The result's text with the per-run trace id, the SQL, the values and the type names
     *  (recorded difference 1, compared below) blanked. */
    private static String layout(String result) {
        return result.replaceAll("\"type\":\"[^\"]*\"", "\"type\":\"\"")
                .replaceAll("executionTraceID\\\\\" : \\\\\"[0-9a-f-]+", "executionTraceID")
                .replaceAll("\"sql\":\"(?:[^\"\\\\]|\\\\.)*\"", "\"sql\":\"\"")
                .replaceAll("\\{\"values\": \\[[^\\]]*\\]\\}", "{\"values\": []}");
    }

    private static String activitySql(Json.Obj result) {
        return ((Json.Obj) result.getArr("activities").items().get(0)).getString("sql");
    }

    /** Each row's values, a number compared by its value (the engine writes 528, H2's JSON 528.0). */
    private static List<List<Object>> values(Json.Obj result) {
        List<List<Object>> out = new ArrayList<>();
        for (Json.Node r : result.getObj("result").getArr("rows").items()) {
            List<Object> row = new ArrayList<>();
            for (Json.Node v : ((Json.Obj) r).getArr("values").items()) {
                row.add(v instanceof Json.Num n ? (Object) Double.valueOf(n.doubleValue()) : Json.toCompact(v));
            }
            out.add(row);
        }
        return out;
    }

    /** {@code model} with no connection's declared test data: a host's model, whose data the host holds itself. */
    /**
     * pure/v1's execute halves for a host plan in pure/v1's style (the D part 1 audit's M2, 2026-11-15; the user's
     * ruling of 2026-11-10: pure/v1 answers Pure's full sentence): a raise in the statement a host runs carries
     * legend-pure's words, never the product's bare kind name, which a host -- with no error layer of its own -- would
     * show as it is. The raise is one legend-engine's SQL does not write plain (a date's absent part): a division by
     * zero is the plain operation at this door since B7 (2026-11-17, "pure/v1 matches engine"), which the hosts' doors
     * have handed since, and which these halves require since the edition program's step 2 (2026-11-26: until then
     * this test handed legend-pure's door's style, which production did not).
     */
    @Test
    void m2_theHostsPureV1HalvesRaiseInPuresWords() {
        String hosted = withoutTestData(model);
        String raising = com.legend.edge.PureV1Routes.grammarToJsonLambda("|#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#"
                + "->extend(~r: x|%2015->monthNumber())->select(~r)->from(trades::h2::RT)", false).json();
        String request = "{\"clientVersion\":\"vX_X_X\",\"function\":" + raising + ",\"model\":"
                + Json.toCompact(Map.of("_type", "text", "code", hosted))
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
        for (LiteV1Api.Answer a : List.of(com.legend.edge.HostAnswers.jsonPlan(request, List.of(hosted), com.legend.edge.PureText.PURE_V1),
                com.legend.edge.HostAnswers.arrowPlan(request, List.of(hosted), com.legend.edge.PureText.PURE_V1))) {
            assertEquals(200, a.status(), a.json());
            Json.Obj answer = Json.parseObject(a.json());
            String sql = answer.getString("sql");
            assertFalse(sql.contains("DATE_PART_ABSENT"), "no bare kind name in pure/v1's statement: " + sql);
            // the statement raises its site's bare token (phase D's Phase 2, raises as SITES, 2026-11-16); the site
            // carries its facts and no words, and legend-pure's words are the edge's table beside the plan, worded
            // from each site's record (stage B's B1, 2026-11-20; a fresh recorder until then, K10b)
            assertTrue(sql.contains("LG#1"), sql);
            Json.Obj site = (Json.Obj) answer.getArr("sites").items().get(0);
            assertFalse(site.has("upstream"), "a plan's site carries no upstream words: " + a.json());
            Json.Obj words = (Json.Obj) answer.getArr("siteWords").items().get(0);
            assertEquals(site.getInt("n"), words.getInt("n"), a.json());
            assertEquals("Cannot get month for 2015", words.getString("words"), a.json());
        }
    }

    /** The hosts' plan halves refuse a style that is not pure/v1's: legend-engine's meaning at this door is that
     *  style's edition's, and a caller that handed another would be answered lite's meaning in silence. */
    @Test
    void theHostsPlanHalvesRefuseAStyleThatIsNotPureV1s() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> com.legend.edge.HostAnswers.jsonPlan("{}", List.of(), com.legend.edge.PureText.UPSTREAM));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> com.legend.edge.HostAnswers.arrowPlan("{}", List.of(), com.legend.database.PlanStyle.PRODUCT));
    }

    private static String withoutTestData(String model) {
        String stripped = model.replaceAll("testDataSetupSqls\\s*:\\s*\\[[\\s\\S]*?\\];", "");
        // (the model's comment names the field; a declaration is the name and a colon)
        assertTrue(!stripped.equals(model) && !stripped.matches("(?s).*testDataSetup\\w*\\s*:.*"),
                "the model's test data stripped");
        return stripped;
    }

    private String textModel() {
        return Json.toCompact(Map.of("_type", "text", "code", model));
    }

    private static Json.Obj sqlNode(Json.Obj plan) {
        return (Json.Obj) plan.getObj("rootExecutionNode").getArr("executionNodes").items().get(0);
    }

    /** A plan with its SQL text blanked and the recorded differences applied. */
    private static Object comparable(Json.Obj plan) {
        return rewrite(plan, null);
    }

    private static Object inLitesVocabulary(Json.Node n) {
        return rewrite(n, null);
    }

    /**
     * The recorded differences, applied structurally: the vocabulary (difference 1);
     * the SQL text (compared by rows). Recorded difference 2 -- a plan's {@code resultColumns} without a physical
     * type -- closed 2026-10-17: the plan carries the store's declared type (docs/PLAN_PATH_PROGRAM_2026_10_17.md
     * §3), compared verbatim.
     */
    private static Object rewrite(Json.Node n, String key) {
        if (n instanceof Json.Obj o) {
            Map<String, Object> out = new LinkedHashMap<>();
            // a Varchar's size rides its generic type's typeVariableValues; lite's String
            // has none (a Numeric's precision and scale stay: lite's Decimal carries them)
            boolean sizedVarchar = o.getObjOr("rawType", null) instanceof Json.Obj raw
                    && "meta::pure::precisePrimitives::Varchar".equals(raw.getStringOr("fullPath", ""));
            for (Map.Entry<String, Json.Node> e : o.fields().entrySet()) {
                String k = e.getKey();
                Json.Node v = e.getValue();
                if (k.equals("sqlQuery")) {
                    out.put(k, "<compared by rows>");
                } else if ((k.equals("fullPath") || k.equals("type")) && v instanceof Json.Str s
                        && VOCABULARY.containsKey(s.value())) {
                    out.put(k, VOCABULARY.get(s.value()));
                } else if (k.equals("typeVariableValues") && sizedVarchar) {
                    out.put(k, List.of());
                } else {
                    out.put(k, rewrite(v, k));
                }
            }
            return out;
        }
        if (n instanceof Json.Arr a) {
            List<Object> out = new ArrayList<>();
            for (Json.Node x : a.items()) {
                out.add(rewrite(x, key));
            }
            return out;
        }
        return n;
    }

    /** {@code sql}'s rows on the referee's database over {@code setup}, as a host hands them back to the plan half
     *  ({@code LiteV1Api.jsonAnswer}): a JSON array of objects, each cell as the driver read it -- an integer's
     *  digits, a double's shortest digits, a decimal and a date as their text, a text, a boolean, null. */
    private static String hostRows(List<String> setup, String sql) throws SQLException {
        try (Connection c = com.legend.testbackend.RefereeBackend.instance().open();
                Statement st = c.createStatement()) {
            for (String s : setup) {
                st.execute(s);
            }
            StringBuilder out = new StringBuilder("[");
            try (ResultSet rs = st.executeQuery(sql)) {
                var md = rs.getMetaData();
                while (rs.next()) {
                    out.append(out.length() == 1 ? "{" : ",{");
                    for (int i = 1; i <= md.getColumnCount(); i++) {
                        Object v = rs.getObject(i);
                        String token = switch (v) {
                            case null -> "null";
                            case java.math.BigDecimal d -> Json.toCompact(d.toPlainString());
                            case Double d -> Double.toString(d);
                            case Float f -> Float.toString(f);
                            case Number n -> n.toString();
                            case Boolean b -> b.toString();
                            default -> Json.toCompact(v.toString());
                        };
                        out.append(i == 1 ? "" : ",").append(Json.toCompact(md.getColumnLabel(i))).append(':')
                                .append(token);
                    }
                    out.append('}');
                }
            }
            return out.append(']').toString();
        }
    }

    private static List<List<Object>> rows(List<String> setup, String sql) throws SQLException {
        // legend-engine's text, replayed on the referee's database with its session settings (the engine's own: its
        // NON_KEYWORDS list, MODE=LEGACY): the setup data names a `year` column, reserved in a bare session
        try (Connection c = com.legend.testbackend.RefereeBackend.instance().open();
                Statement st = c.createStatement()) {
            for (String s : setup) {
                st.execute(s);
            }
            List<List<Object>> out = new ArrayList<>();
            try (ResultSet rs = st.executeQuery(sql)) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    List<Object> row = new ArrayList<>();
                    for (int i = 1; i <= n; i++) {
                        Object v = rs.getObject(i);
                        row.add(v instanceof Number num ? num.doubleValue() : v);
                    }
                    out.add(row);
                }
            }
            return out;
        }
    }

    private static String resource(String name) throws IOException {
        return rawResource(name).strip();
    }

    private static String rawResource(String name) throws IOException {
        try (InputStream in = PureV1ApiTest.class.getClassLoader().getResourceAsStream(name)) {
            if (in == null) {
                throw new IOException("missing test resource " + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    // ---- E4: jsonToGrammar/lambda (byte parity with upstream's printer: ComposerParityTest) ----

    @Test
    void e4_jsonToGrammarLambda_printsWhatE1Parsed_plainText_prettyByDefault() {
        String json = com.legend.edge.PureV1Routes.grammarToJsonLambda(query, false).json();
        LiteV1Api.Answer standard = com.legend.edge.PureV1Routes.jsonToGrammarLambda(json, "STANDARD");
        assertEquals(200, standard.status(), standard.json());
        assertEquals("text/plain", standard.contentType());
        // the print parses back to the same lambda
        assertEquals(Json.toCompact(Json.parse(json)),
                Json.toCompact(Json.parse(com.legend.edge.PureV1Routes.grammarToJsonLambda(standard.json(), false).json())));
        LiteV1Api.Answer pretty = com.legend.edge.PureV1Routes.jsonToGrammarLambda(json, null);
        assertEquals(com.legend.edge.PureV1Routes.jsonToGrammarLambda(json, "PRETTY").json(), pretty.json(), "PRETTY is the default");
        assertTrue(pretty.json().contains("\n"), pretty.json());
    }

    // ---- jsonToGrammar/model (byte parity with upstream's printer, both styles: ModelComposerParityTest) ----

    private static final Json.Config DEEP = new Json.Config(4096);

    /** A model whose function body prints differently in the two styles. */
    private static final String STYLED_MODEL = """
            Class demo::Person
            {
              name: String[1];
            }

            function demo::adults(people: demo::Person[*]): String[*]
            {
              $people->filter(p|$p.name->startsWith('A'))->map(p|$p.name)
            }
            """;

    @Test
    void jsonToGrammarModel_printsWhatE2Parsed_inEitherStyle_plainText_prettyByDefault() {
        String json = com.legend.edge.PureV1Routes.grammarToJsonModel(STYLED_MODEL, false).json();
        LiteV1Api.Answer standard = com.legend.edge.PureV1Routes.jsonToGrammarModel(json, "STANDARD");
        LiteV1Api.Answer pretty = com.legend.edge.PureV1Routes.jsonToGrammarModel(json, null);
        assertEquals(200, standard.status(), standard.json());
        assertEquals(200, pretty.status(), pretty.json());
        assertEquals("text/plain", standard.contentType());
        assertEquals(com.legend.edge.PureV1Routes.jsonToGrammarModel(json, "PRETTY").json(), pretty.json(), "PRETTY is the default");
        assertFalse(standard.json().equals(pretty.json()), "the function body prints across lines in PRETTY");
        // each print parses back to the same model
        for (LiteV1Api.Answer printed : List.of(standard, pretty)) {
            assertEquals(Json.toCompact(Json.parse(json, DEEP)),
                    Json.toCompact(Json.parse(com.legend.edge.PureV1Routes.grammarToJsonModel(printed.json(), false).json(), DEEP)));
        }
        assertEquals(pretty, com.legend.edge.PureV1Routes.route("/api/pure/v1/grammar/jsonToGrammar/model", null, json, NO_RUN));
    }

    @Test
    void jsonToGrammarModel_refusesAModelContextItDoesNotRead_byName() {
        LiteV1Api.Answer text = com.legend.edge.PureV1Routes.jsonToGrammarModel("{\"_type\":\"text\",\"code\":\"Class a::B{}\"}", "PRETTY");
        assertEquals(500, text.status(), text.json());
        assertTrue(Json.parseObject(text.json()).getString("message").contains("text"), text.json());
    }

    @Test
    void e4_batch_answersEachKey_andAnUnservedStyleIsRefused() {
        String a = com.legend.edge.PureV1Routes.grammarToJsonLambda("|1 + 2", false).json();
        String b = com.legend.edge.PureV1Routes.grammarToJsonLambda("x: String[1]|$x->toUpper()", false).json();
        LiteV1Api.Answer batch = com.legend.edge.PureV1Routes.jsonToGrammarLambdaBatch("{\"a\":" + a + ",\"b\":" + b + "}", "STANDARD");
        assertEquals(200, batch.status(), batch.json());
        assertEquals("{\"a\":\"|1 + 2\",\"b\":\"x: String[1]|$x->toUpper()\"}", batch.json());
        LiteV1Api.Answer html = com.legend.edge.PureV1Routes.jsonToGrammarLambda(a, "PRETTY_HTML");
        assertEquals(500, html.status());
        assertTrue(html.json().contains("PRETTY_HTML"), html.json());
    }

    @Test
    void aQueryDeeperThanAConfigFile_isReadAndPrinted() {
        // 80 chained calls nest ~160 JSON levels: past the 64 a configuration file is held to
        String text = "|'a'" + "->toUpper()".repeat(80);
        String json = com.legend.edge.PureV1Routes.grammarToJsonLambda(text, false).json();
        LiteV1Api.Answer printed = com.legend.edge.PureV1Routes.jsonToGrammarLambda(json, "STANDARD");
        assertEquals(200, printed.status(), printed.json());
        assertEquals(Json.toCompact(Json.parse(json, new Json.Config(4096))), Json.toCompact(Json.parse(
                com.legend.edge.PureV1Routes.grammarToJsonLambda(printed.json(), false).json(), new Json.Config(4096))));
    }

    @Test
    void olderProtocolShapes_areBroughtCurrent_asUpstreamReadsThem() {
        // a Result variable with no type argument is Result<Any|1..*>; ^Pair(...) is pair(...),
        // named by its full path as upstream's converter names it (so upstream prints it so too)
        String old = """
                {"_type":"lambda","parameters":[{"_type":"var","name":"res","multiplicity":{"lowerBound":1,"upperBound":1},
                  "genericType":{"rawType":{"_type":"packageableType","fullPath":"meta::pure::mapping::Result"},"typeArguments":[],"multiplicityArguments":[],"typeVariableValues":[]}}],
                 "body":[{"_type":"func","function":"new","parameters":[
                   {"_type":"packageableElementPtr","fullPath":"meta::pure::functions::collection::Pair"},
                   {"_type":"string","value":""},
                   {"_type":"collection","values":[
                     {"_type":"keyExpression","key":{"_type":"string","value":"first"},"expression":{"_type":"integer","value":1}},
                     {"_type":"keyExpression","key":{"_type":"string","value":"second"},"expression":{"_type":"string","value":"a"}}]}]}]}
                """;
        LiteV1Api.Answer a = com.legend.edge.PureV1Routes.jsonToGrammarLambda(old, "STANDARD");
        assertEquals(200, a.status(), a.json());
        assertEquals("res: meta::pure::mapping::Result<meta::pure::metamodel::type::Any|1..*>[1]"
                + "|1->meta::pure::functions::collection::pair('a')", a.json());
    }
}
