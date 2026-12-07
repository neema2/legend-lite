// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;
import com.legend.server.LiteV1Api;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LEGEND-ENGINE'S MEANING THROUGH EACH ROUTE THAT RUNS A QUERY, RUN (the user's ruling of 2026-11-20 ~07:55, "Delete the
 * settings, make engine only mode for engine for everything", claude/compat-program 25ede64f §1: the door always answers
 * legend-engine's meaning, with no setting). Each request is planned and run by the edge's own runner on the
 * connection's declared test data (H2): the answer is legend-engine's (the database's own SUBSTRING and position over
 * the arguments as given, or over legend-engine's corrected positions for {@code substr}). On a database where
 * legend-engine's answer is not yet checked, the request is refused by name while it is planned, before anything is
 * sent; a statement that is not store-bound keeps legend-pure's meaning, as legend-engine computes it on the host.
 * Where each call is placed is {@code EngineTablePlacementTest}'s; since the edition program's step 2 (2026-11-25) the
 * lowering's table decides it ({@link EngineTable}), and the query the runner is handed is the query as written.
 */
class PureMeaningEngineTest {

    /** {@link EngineTablePlacementTest#MODEL} with four rows declared on its H2 connection: 'abcdef' (SQL's
     *  {@code substring(1, 3)} is 'abc', Pure's 'bc'), 'xoxo' (SQL's {@code indexOf('o')} is 2, Pure's 1), 'abc' and
     *  'ab' (past the end of (1, 3) and (0, 3)). */
    static final String MODEL = EngineTablePlacementTest.MODEL.replace("specification: LocalH2 { };",
            "specification: LocalH2 { testDataSetupCSV: 'default\\nPERSON\\nID,NAME,CODE\\n1,abcdef,a\\n2,xoxo,b\\n3,abc,c\\n4,ab,d\\n'; };");

    private static final LiteV1Api.Runner EDGE = EdgeServer.runner(null);

    /** The edge's runner, counting the queries it is handed. */
    private static final class Recording implements LiteV1Api.Runner {
        final java.util.List<com.legend.TypedQuery> handed = new java.util.ArrayList<>();

        @Override
        public void run(com.legend.TypedQuery query, String runtime, com.legend.result.Output output)
                throws java.io.IOException {
            handed.add(query);
            EDGE.run(query, runtime, output);
        }
    }

    /** A runner that plans as the edge's does ({@link EdgeServer#runner}: planned in the door's style, then run) and
     *  must never get as far as running: a refusal is raised while the request is planned, before anything is sent. */
    private static final LiteV1Api.Runner PLANS_AND_NEVER_RUNS = (query, runtime, output) -> {
        query.withConnectionData(PureText.ENGINE_CONNECTION_DATA).executionPlan(runtime, java.util.Set.of());
        throw new AssertionError("a refused request is never run");
    };

    private static final String QUERY = "|" + EngineTablePlacementTest.TABLE + "->sort(~ID->ascending())"
            + "->extend(~[a: r|$r.NAME->toOne()->substring(1, 3), b: r|$r.NAME->toOne()->indexOf('o')])"
            + "->select(~[a, b])->from(t::RT)";

    private static String body(String lambdaText) {
        return body(MODEL, lambdaText);
    }

    private static String body(String modelText, String lambdaText) {
        String function = PureV1Routes.grammarToJsonLambda(lambdaText, true).json();
        Map<String, Object> model = new java.util.LinkedHashMap<>();
        model.put("_type", "text");
        model.put("code", modelText);
        return "{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":" + Json.toCompact(model)
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
    }

    private static LiteV1Api.Answer route(String path, String rawQuery, String body) {
        return PureV1Routes.route(path, rawQuery, body, EDGE, LiteV1Api.Models.COMPILED);
    }

    private static LiteV1Api.Answer execute(String query, Recording run) {
        return PureV1Routes.route("/api/pure/v1/execution/execute", null, body(query), run, LiteV1Api.Models.COMPILED);
    }

    /** The model on a database where a start of 0 differs (its plan read, never run here). */
    private static final String ZERO_START = EngineTablePlacementTest.MODEL.replace(
            "type: H2; specification: LocalH2 { }; auth: DefaultH2;", "type: DuckDB; specification: DuckDB { }; auth: Test;");

    /** Lite's own plan of {@code query} as written, legend-pure's meaning, in legend-pure's door's style: what this
     *  door's plan is not. */
    private static String puresPlan(String model, String query) {
        return com.legend.Compiler.query(com.legend.Compiler.compileModel(model), query)
                .inEdition(com.legend.compiler.spec.edition.Edition.PURE)
                .withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT").sql().toLowerCase(java.util.Locale.ROOT);
    }

    @Test
    void executeAnswersLegendEnginesMeaning() {
        Recording run = new Recording();
        LiteV1Api.Answer a = execute(QUERY, run);
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("[\"abc\",0]") && a.json().contains("[\"xox\",2]"), a.json());
        assertEquals(1, run.handed.size());
    }

    @Test
    void executeAsArrowAnswersLegendEnginesMeaning() {
        Recording run = new Recording();
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", "serializationFormat=ARROW_IPC",
                body(QUERY), run, LiteV1Api.Models.COMPILED);
        assertEquals(200, a.status(), a.json());
        assertEquals("FormatNotSet", a.headers().get("x-legend-response-format"));
        assertEquals(1, run.handed.size());
    }

    /** generatePlan plans legend-engine's meaning: its SQL is not lite's own plan of the query as written. */
    @Test
    void generatePlanPlansLegendEnginesMeaning() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/generatePlan", null, body(QUERY));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("rootExecutionNode"), a.json());
        String sql = planSql(MODEL, QUERY).toLowerCase(java.util.Locale.ROOT);
        assertTrue(sql.contains("substr(\"t0\".name, 1, 3)") && sql.contains("locate('o', \"t0\".name)"), sql);
        assertFalse(puresPlan(MODEL, QUERY).contains("substr(\"t0\".name, 1, 3)"));
    }

    /** A graph fetch's qualified property: legend-engine computes it in the database (asked of legend-engine 4.145.0,
     *  E-M1: {@code deskPart()}, a {@code substring}, answers SQL's 'Cre' on H2 and DuckDB). The lowering asks the table
     *  for a graph tree's properties as for any call, so it answers the database's meaning: for 'abcdef',
     *  {@code substring(1, 2)} is 'ab' (legend-pure's 'b') and {@code indexOf('c')} is 3 (legend-pure's 2). Until the
     *  edition program's step 2 the door refused this by name (its rewrite could not reach a graph tree's properties). */
    @Test
    void aGraphFetchsQualifiedProperty_legendEnginesAnswer() {
        String graph = "|t::Person.all()->filter(p|$p.name == 'abcdef')->graphFetch(#{t::Person{name,initials,firstC}}#)"
                + "->serialize(#{t::Person{name,initials,firstC}}#)->from(t::M, t::RT)";
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null, body(graph));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("\"initials()\":\"ab\"") && a.json().contains("\"firstC()\":3"), a.json());
    }

    // ---- the class shapes lite serves (the compat owner's ~22:37, the reviewer's a9e827e2e): each asserts
    // legend-engine's probed answer (docs/records/compat-homework/a3-engine-probes/, legend-engine 4.145.0), run on H2;
    // on the second database the plan's SQL, the database's own call over the arguments as given.

    private static final String ONE = "t::Person.all()->filter(p|$p.name == 'abcdef')";

    /** cls.project.sub3: legend-engine's SQL is substring(desk, 1, 3), 'Cre'; here 'abc' (legend-pure's 'bc'). */
    @Test
    void aClassProjectsSubstring_legendEnginesAnswer() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null,
                body("|" + ONE + "->project([p|$p.name->substring(1, 3)], ['d'])->from(t::M, t::RT)"));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("[\"abc\"]"), a.json());
    }

    /** cls.filter.sub3: legend-engine filters in SQL with substring(desk, 1, 3) = 'Cre'; here 'abcdef' and 'abc'. */
    @Test
    void aClassFiltersSubstring_legendEnginesRows() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null,
                body("|t::Person.all()->filter(p|$p.name->substring(1, 3) == 'abc')->sortBy(p|$p.name)"
                        + "->project([p|$p.name], ['n'])->from(t::M, t::RT)"));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("[\"abc\"]") && a.json().contains("[\"abcdef\"]")
                && !a.json().contains("[\"ab\"]"), a.json());
    }

    /** cls.toOne.idx and deskAt(): legend-engine's position is 1-based, 3 for 'Credit'; here 3 for 'abcdef' (legend-pure's
     *  2). */
    @Test
    void aClassProjectsIndexOf_legendEnginesAnswer() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null,
                body("|" + ONE + "->project([p|$p.name->indexOf('c')], ['i'])->from(t::M, t::RT)"));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("[3]"), a.json());
    }

    /** On the second database (cls.toOne.sub0: legend-engine's substring(desk, 0, 2) is 'C' there) the plan holds its own
     *  substr over the arguments as given, which lite's own plan of the query as written does not (legend-pure's
     *  meaning). The 2-argument indexOf is the database's position function. */
    @Test
    void theClassShapesPlanTheDatabasesOwnCalls_whereAStartOfZeroDiffers() {
        String sub0 = "|" + ONE + "->project([p|$p.name->substring(0, 2)], ['d'])->from(t::M, t::RT)";
        String engine = planSql(ZERO_START, sub0).toLowerCase(java.util.Locale.ROOT);
        assertTrue(engine.matches("(?s).*substr\\([^,]*name, 0, 2\\).*"), engine);
        assertFalse(puresPlan(ZERO_START, sub0).matches("(?s).*substr\\([^,]*name, 0, 2\\).*"));
        String idx = planSql(ZERO_START, "|" + ONE + "->project([p|$p.name->indexOf('c')], ['i'])->from(t::M, t::RT)")
                .toLowerCase(java.util.Locale.ROOT);
        assertTrue(idx.contains("strpos(") || idx.contains("instr(") || idx.contains("position("), idx);
    }

    private static String planSql(String model, String query) {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/generatePlan", null, body(model, query));
        assertEquals(200, a.status(), a.json());
        return Json.parseObject(a.json()).getObj("rootExecutionNode").getArr("executionNodes").items().stream()
                .map(n -> ((Json.Obj) n).getString("sqlQuery")).findFirst().orElseThrow();
    }

    // ---- the three test-data routes: the seed's query is the one whose meaning chooses the keys ------------------

    /** Under SQL's meaning {@code 'abcdef'->substring(1, 3)} is 'abc', so the row with ID 3 is the seed (under Pure's it
     *  is 'bc', and no row is). On a literal: the test-data scan reads a function applied to a class's property as a
     *  property hop ("scalar 'name' in MID position"), a gap of its own (ScanRelations' OPERATORS end a chain; substring
     *  is not one). */
    private static final String SEEDED = "|t::Person.all()->filter(p|$p.name == 'abcdef'->substring(1, 3))"
            + "->project([p|$p.name], ['n'])";

    private static String testDataBody(boolean identifiers) {
        return testDataBody(MODEL, SEEDED, identifiers);
    }

    private static String testDataBody(String modelText, String query, boolean identifiers) {
        String function = PureV1Routes.grammarToJsonLambda(query, true).json();
        Map<String, Object> model = new java.util.LinkedHashMap<>();
        model.put("_type", "text");
        model.put("code", modelText);
        String ids = identifiers
                ? "[{\"table\":{\"_type\":\"table\",\"table\":\"PERSON\",\"schema\":\"default\",\"database\":\"t::DB\"},"
                        + "\"rowIdentifiers\":[{\"columnValuePairs\":[{\"name\":\"ID\",\"value\":1}]}]}]"
                : "[]";
        return "{\"function\":" + function + ",\"mapping\":\"t::M\",\"runtime\":{\"_type\":\"runtimePointer\","
                + "\"runtime\":\"t::RT\"},\"model\":" + Json.toCompact(model) + ",\"tableRowIdentifiers\":" + ids + "}";
    }

    @Test
    void generateSeedDataChoosesLegendEnginesKeys() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/testDataGeneration/generateSeedData", null,
                testDataBody(false));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("\"value\":3"), a.json());
    }

    @Test
    void generateTestDataWithTheDefaultSeedAnswersLegendEnginesRows() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/testDataGeneration/generateTestData_WithDefaultSeed", null,
                testDataBody(false));
        assertEquals(200, a.status(), a.json());
        // the seeded row alone: 'abcdef'->substring(1, 3) is 'abc' in the database's own SUBSTRING
        assertTrue(a.json().contains("3,abc\n") && !a.json().contains("abcdef"), a.json());
    }

    @Test
    void generateTestDataWithASeedAnswersTheIdentifiersRows() {
        // the identifiers are given, so the rows do not depend on the query's calls
        LiteV1Api.Answer a = route("/api/pure/v1/execution/testDataGeneration/generateTestData_WithSeed", null,
                testDataBody(true));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("abcdef"), a.json());
    }

    /** The seed on the second database (the reviewer's E-S2): a 3-argument {@code substring} with a literal
     *  start of 0, which that database's literal-0 exemption never covered. The test asserts the SQL of the seed
     *  statement the route hands its runner, planned there, never run: it holds the database's own
     *  {@code substr('abcdef', 0, 3)} (whose answer is 'ab', as legend-engine's would be). A seed lowered in the
     *  product's style (plant W2') plans lite's own range-checked call instead. */
    @Test
    void theSeedIsLegendEngines_whereAStartOfZeroDiffers() {
        String seeded = "|t::Person.all()->filter(p|$p.name == 'abcdef'->substring(0, 3))->project([p|$p.name], ['n'])";
        java.util.List<String> sql = new java.util.ArrayList<>();
        LiteV1Api.Runner planOnly = (query, runtime, output) -> sql.add(query.withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan(runtime).sql());
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/testDataGeneration/generateSeedData", null,
                testDataBody(ZERO_START, seeded, false), planOnly, LiteV1Api.Models.COMPILED);
        assertEquals(1, sql.size(), a.json());
        assertTrue(sql.get(0).toLowerCase(java.util.Locale.ROOT).contains("substr('abcdef', 0, 3)"), sql.get(0));
    }

    /** A legend-engine model whose function compares two types, reached by the request's query, is admitted on every
     *  route of this door, as legend-engine admits it: lite's own strictness inside bodies is lite's door's alone (the
     *  audit of the edition program's steps 4 and 5, 2026-11-26: the test-data routes typed their query without the
     *  door's comparison setting, so their raw-SQL check, which types the bodies a query reaches, refused this model
     *  under lite's rule). The door types every query through one admission now ({@code EngineComparisons.query};
     *  {@code SystemArchitectureTest.legendEnginesDoorTypesAQueryThroughItsSetting}). */
    @Test
    void aBodyComparingAcrossTypesIsAdmittedOnEveryRoute_litesStrictnessIsLitesDoorsAlone() {
        String loose = MODEL.replace("function t::position(",
                "function t::loose(p: t::Person[1]): Boolean[1] { $p.name == $p.name->length() }\n"
                        + "function t::position(");
        String query = "|t::Person.all()->filter(p|t::loose($p))->project([p|$p.name], ['n'])";
        Map<String, Object> model = new java.util.LinkedHashMap<>();
        model.put("_type", "text");
        model.put("code", loose);
        String census = "{\"query\":" + PureV1Routes.grammarToJsonLambda(query, true).json()
                + ",\"mapping\":\"t::M\",\"model\":" + Json.toCompact(model) + "}";
        Map<String, String> routes = new java.util.LinkedHashMap<>();
        routes.put("/api/pure/v1/execution/execute", body(loose, query + "->from(t::M, t::RT)"));
        routes.put("/api/pure/v1/execution/generatePlan", body(loose, query + "->from(t::M, t::RT)"));
        routes.put("/api/pure/v1/execution/testDataGeneration/generateSeedData", testDataBody(loose, query, false));
        routes.put("/api/pure/v1/testData/generation/DONOTUSE_generateTestData", census);
        LiteV1Api.Runner plansOnly = (q, runtime, output) -> q.withConnectionData(PureText.ENGINE_CONNECTION_DATA).executionPlan(runtime, java.util.Set.of());
        routes.forEach((path, request) -> {
            LiteV1Api.Answer a = PureV1Routes.route(path, null, request, plansOnly, LiteV1Api.Models.COMPILED);
            assertFalse(String.valueOf(a.json()).contains("compares"), path + ": " + a.json());
        });
        // the same model at lite's own compile check: the comparison is its mistake there
        assertTrue(com.legend.Compiler.compileErrors(loose).stream()
                .anyMatch(m -> m.contains("== compares String with Integer")),
                com.legend.Compiler.compileErrors(loose).toString());
    }

    // ---- substr, the corrected substring and a literal-0 start (2026-11-20) ----------------------------------------
    // legend-engine sends substr, and substring under CORRECT_SQL_SUBSTRING_INDEXING, as the database's SUBSTRING over
    // start + 1 and end - start with no range check (processSubstr), so in range it agrees with legend-pure and out of
    // range it answers the database's cut-short value ('FX'->substr(1, 3) is 'X' on H2 and DuckDB, asked of
    // legend-engine 4.145.0: docs/records/compat-homework/a3-engine-probes/substr/); its literal-0 substring is the
    // database's call as given. Lite's own raises out of range (S383). Here 'ab' is past the end of (1, 3) and (0, 3).

    private static final String CORRECTED = "->meta::pure::executionPlan::featureFlag::withFeatureFlags("
            + "meta::pure::executionPlan::features::Feature.CORRECT_SQL_SUBSTRING_INDEXING)";

    /** (1, 3) over 'abcdef', 'xoxo', 'abc' and 'ab' in legend-engine's SQL: 'ab' is cut short to 'b'. */
    private static final String PAST_THE_END = "{\"values\": [\"bc\"]},{\"values\": [\"ox\"]},"
            + "{\"values\": [\"bc\"]},{\"values\": [\"b\"]}";

    private static String cut(String call) {
        return "|" + EngineTablePlacementTest.TABLE + "->sort(~ID->ascending())->extend(~a: r|$r.NAME->toOne()->" + call
                + ")->select(~[a])->from(t::RT)";
    }

    /** legend-engine's answer for every row. */
    private static void legendEngines(String query, String rows) {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null, body(query));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains(rows), a.json());
    }

    @Test
    void substrPastTheEnd_legendEnginesCutShortValue() {
        legendEngines(cut("substr(1, 3)"), PAST_THE_END);
    }

    @Test
    void aCorrectedSubstringPastTheEnd_legendEnginesCutShortValue() {
        legendEngines(cut("substring(1, 3)") + CORRECTED, PAST_THE_END);
    }

    /** The reviewer's M-a1: a literal-0 start is legend-engine's too, in both forms; 'ab'->substring(0, 3) is 'ab', legend-engine's
     *  answer ('abcdef'->substring(0, 9) is 'abcdef' in legend-engine's SQL), where lite's own raises. */
    @Test
    void aLiteralZeroStartPastTheEnd_legendEnginesAnswer() {
        legendEngines(cut("substring(0, 3)"), "{\"values\": [\"abc\"]},{\"values\": [\"xox\"]},"
                + "{\"values\": [\"abc\"]},{\"values\": [\"ab\"]}");
        legendEngines(cut("substring(0)"), "{\"values\": [\"abcdef\"]},{\"values\": [\"xoxo\"]},"
                + "{\"values\": [\"abc\"]},{\"values\": [\"ab\"]}");
    }

    /** A computed index is legend-engine's too: the corrected rule's positions are SQL arithmetic the database computes.
     *  substr(1, length + 1) runs one past every row's end: legend-engine's SUBSTRING(NAME, 2, length) answers the text
     *  after its first character. */
    @Test
    void aComputedSubstrIndex_legendEnginesAnswer() {
        legendEngines(cut("substr(1, $r.NAME->toOne()->length() + 1)"),
                "{\"values\": [\"bcdef\"]},{\"values\": [\"oxo\"]},{\"values\": [\"bc\"]},{\"values\": [\"b\"]}");
    }

    /** On the second database, the plan holds its own call over legend-engine's positions ('FX'->substr(1, 3) is
     *  substring('FX', 2, 2) in legend-engine's SQL), written as SQL arithmetic the database computes, with no range
     *  check; lite's own plan of the query as written holds its range check (S383). */
    @Test
    void substrPlansTheDatabasesOwnCallOverLegendEnginesPositions_whereAStartOfZeroDiffers() {
        String engine = planSql(ZERO_START, cut("substr(1, 3)")).toLowerCase(java.util.Locale.ROOT);
        assertTrue(engine.matches("(?s).*substr\\([^,]*name, \\(?1 \\+ 1\\)?, \\(?3 - 1\\)?\\).*")
                && !engine.contains("case"), engine);
        assertTrue(puresPlan(ZERO_START, cut("substr(1, 3)")).contains("case"));
    }

    // ---- round: a half goes away from zero (register S422; the edition program's step 5, 2026-11-26) ----------------

    /** {@code round} inside a query sent to the database is the database's own ROUND: 0.5, 1.5, 2.5 and 3.5 are 1, 2,
     *  3 and 4 (legend-engine's own manifests record 16.5 as 17 and -16.5 as -17 on H2 and DuckDB), where Pure's
     *  half to even answers 0, 2, 2 and 4. With a scale, the same: 0.25, 1.25, 2.25, 3.25 at one place. */
    @Test
    void roundOfAHalfGoesAwayFromZero_legendEnginesAnswer() {
        legendEngines("|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|($r.ID->toOne() - 0.5)->round())"
                + "->select(~[a])->from(t::RT)",
                "{\"values\": [1]},{\"values\": [2]},{\"values\": [3]},{\"values\": [4]}");
        legendEngines("|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|(0.5 - $r.ID->toOne())->round())"
                + "->select(~[a])->from(t::RT)",
                "{\"values\": [-1]},{\"values\": [-2]},{\"values\": [-3]},{\"values\": [-4]}");
        // at a scale: 0.125 and 0.375 are exact doubles halfway between two hundredths; 0.125 is 0.13 (Pure's 0.12)
        legendEngines("|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|($r.ID->toOne() / 8)->round(2))"
                + "->select(~[a])->from(t::RT)",
                "{\"values\": [0.13]},{\"values\": [0.25]},{\"values\": [0.38]},{\"values\": [0.5]}");
    }

    // ---- toDecimal: the database's own DECIMAL with no precision written (register S423) ---------------------------

    /** {@code toDecimal} inside a query sent to the database is the database's bare DECIMAL, which holds no fraction
     *  digit on this database: 1.8, 2.8, 3.8 and 4.8 are 2, 3, 4 and 5 (legend-engine's manifest for it records
     *  {@code toDecimal(3.8)} as 4), where Pure's answer keeps the digits. */
    @Test
    void toDecimalIsTheDatabasesBareDecimal_legendEnginesAnswer() {
        legendEngines("|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|($r.ID->toOne() + 0.8)->toDecimal())"
                + "->select(~[a])->from(t::RT)",
                "{\"values\": [2]},{\"values\": [3]},{\"values\": [4]},{\"values\": [5]}");
    }

    // ---- dateDiff: the database's own date difference for every unit (register S425) -------------------------------

    /** {@code dateDiff} inside a query sent to the database is the database's own function: from 10:59:59 to 11:00:01
     *  this database counts one hour boundary crossed (legend-engine's answer), where Pure counts no whole hour
     *  elapsed. */
    @Test
    void dateDiffIsTheDatabasesOwnCount_legendEnginesAnswer() {
        legendEngines("|" + EngineTablePlacementTest.TABLE + "->extend(~a: r|dateDiff(%2015-07-04T10:59:59,"
                + " %2015-07-04T11:00:01, meta::pure::functions::date::DurationUnit.HOURS) + $r.ID->toOne() - $r.ID->toOne())"
                + "->select(~[a])->from(t::RT)",
                "{\"values\": [1]},{\"values\": [1]},{\"values\": [1]},{\"values\": [1]}");
    }

    // ---- the relational isNumeric: legend-engine's own check on each database (register S370) -----------------------

    /** On H2 legend-engine's isNumeric is its dialect translation's regular expression, a plain decimal's text: no
     *  plus sign ({@code '+1'} is not numeric, where {@code lower = upper}, DuckDB's form, says it is). */
    @Test
    void isNumericIsAPlainDecimalsTextOnThisDatabase_legendEnginesAnswer() {
        legendEngines("|" + EngineTablePlacementTest.TABLE
                + "->extend(~a: r|meta::legend::lite::isNumeric($r.ID->toOne()->toString()))->select(~[a])->from(t::RT)",
                "{\"values\": [true]},{\"values\": [true]},{\"values\": [true]},{\"values\": [true]}");
        legendEngines("|" + EngineTablePlacementTest.TABLE
                + "->extend(~a: r|meta::legend::lite::isNumeric('+' + $r.ID->toOne()->toString()))->select(~[a])"
                + "->from(t::RT)",
                "{\"values\": [false]},{\"values\": [false]},{\"values\": [false]},{\"values\": [false]}");
    }

    // ---- toOne of an operand that is always empty (register S384) ---------------------------------------------------

    private static final String TO_ONE_OF_EMPTY = "|" + EngineTablePlacementTest.TABLE + "->sort(~ID->ascending())->limit(1)"
            + "->extend(~o: r|[]->cast(@Integer)->toOne())->select(~[o])->from(t::RT)";

    /** legend-engine's null (asked of legend-engine 4.145.0 on H2 and DuckDB: {@code select null as "o"}, the oracle's
     *  {@code raise.toOneOfEmpty}): the table's row lowers it with no check (trustOne's rule, legend-engine's
     *  processNoOp). Lite's own plan of the query as written raises legend-pure's size error. */
    @Test
    void aToOneOfEmpty_legendEnginesNull() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null, body(TO_ONE_OF_EMPTY));
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().contains("\"rows\" : [{\"values\": [null]}]"), a.json());
        // lite's own plan raises at a planned site (its marker, LG#n)
        assertTrue(puresPlan(MODEL, TO_ONE_OF_EMPTY).contains("lg#"), puresPlan(MODEL, TO_ONE_OF_EMPTY));
    }

    /** On a database where legend-engine's answer is not yet checked, refused by name, as every call a row answers is. */
    @Test
    void aToOneOfEmpty_onADatabaseNotYetChecked_isRefusedByName() {
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null,
                body(EngineTablePlacementTest.UNCHECKED, TO_ONE_OF_EMPTY), PLANS_AND_NEVER_RUNS,
                LiteV1Api.Models.COMPILED);
        assertEquals(500, a.status(), a.json());
        assertTrue(a.json().contains("toOne(empty)") && a.json().contains("is not yet checked on Postgres"), a.json());
    }

    // ---- a statement that is not store-bound keeps legend-pure's meaning ---------------------------------------------

    /** legend-engine computes a store-free let on the host, before the query, with legend-pure's meaning (H16's probe),
     *  so no row of the table applies in it: 'xabc'->substring(1, 4) is legend-pure's 'abc' (SQL's would be 'xab'), and
     *  'ab'->substring(1, 3) raises, as legend-pure's does (S383). */
    @Test
    void aStatementThatIsNotStoreBound_keepsLegendPuresMeaning_S383Included() {
        LiteV1Api.Answer pure = route("/api/pure/v1/execution/execute", null, body("{|let x = 'xabc'->substring(1, 4); "
                + EngineTablePlacementTest.TABLE + "->filter(r|$r.NAME == $x)->select(~[NAME])->from(t::RT);}"));
        assertEquals(200, pure.status(), pure.json());
        assertTrue(pure.json().contains("\"rows\" : [{\"values\": [\"abc\"]}]"), pure.json());
        LiteV1Api.Answer raised = route("/api/pure/v1/execution/execute", null, body("{|let x = 'ab'->substring(1, 3); "
                + EngineTablePlacementTest.TABLE + "->filter(r|$r.NAME == $x)->select(~[NAME])->from(t::RT);}"));
        assertEquals(500, raised.status(), raised.json());
        assertTrue(raised.json().contains("out of bounds"), raised.json());
    }

    // ---- refused by name -------------------------------------------------------------------------------------------

    /** In legend-engine's envelope, naming the call and the database, never the query's text. */
    @Test
    void aDatabaseNotYetCheckedIsRefusedByName_beforeItRuns() {
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null,
                body(EngineTablePlacementTest.UNCHECKED, QUERY), PLANS_AND_NEVER_RUNS, LiteV1Api.Models.COMPILED);
        assertEquals(500, a.status(), a.json());
        Json.Obj o = Json.parseObject(a.json());
        assertEquals("COMPILATION", o.getString("errorType"));
        String message = o.getString("message");
        assertTrue(message.contains("legend-engine's answer for substring/3 at 1:")
                && message.contains("is not yet checked on Postgres"), message);
        assertFalse(message.contains("NAME"), message);
    }

    /** A user's call of one of legend-engine's plan-text functions is refused by name at legend-engine's door, in its
     *  compile error's envelope, as legend-engine refuses it when it compiles the request (the user's ruling of
     *  2026-11-26; S427): in a store query's filter, bound by a let before the query, and through a model's own
     *  function. Nothing is run. */
    @Test
    void aUsersPlanTextCallIsRefusedByName_asLegendEngineRefusesIt() {
        String sql = "meta::relational::functions::sqlstring::toSQLString(|t::Person.all()->project([p|$p.name], ['n']),"
                + " t::M, meta::relational::runtime::DatabaseType.H2, [])";
        String wrapped = MODEL.replace("function t::position(", "function t::sqlText(): String[1] { " + sql + " }\n"
                + "function t::position(");
        Map<String, String> requests = new java.util.LinkedHashMap<>();
        requests.put("in a filter", body("|t::Person.all()->filter(p|$p.name == " + sql
                + ")->project([p|$p.name], ['n'])->from(t::M, t::RT)"));
        requests.put("bound by a let", body("|let s = " + sql + "; t::Person.all()->filter(p|$p.name == $s)"
                + "->project([p|$p.name], ['n'])->from(t::M, t::RT);"));
        requests.put("through a model's function", body(wrapped, "|t::Person.all()->filter(p|$p.name == t::sqlText())"
                + "->project([p|$p.name], ['n'])->from(t::M, t::RT)"));
        requests.forEach((where, request) -> {
            LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null, request,
                    PLANS_AND_NEVER_RUNS, LiteV1Api.Models.COMPILED);
            assertEquals(500, a.status(), where + ": " + a.json());
            Json.Obj o = Json.parseObject(a.json());
            assertEquals("COMPILATION", o.getString("errorType"), where);
            assertTrue(o.getString("message").contains("legend-engine's plan-text functions")
                    && o.getString("message").contains("are not a user's to call"), where + ": " + a.json());
        });
    }

    /** A refused request sends nothing to the database, on every route whose answer a call a row answers chooses: the
     *  refusal is raised while the request is planned (the seed routes plan their seed themselves; execute's runner
     *  plans before it runs). The runner is the routes' one way to a session. */
    @Test
    void aRefusedRequestRunsNoStatement_onEveryRouteWhoseAnswerTheCallChooses() {
        java.util.concurrent.atomic.AtomicInteger runs = new java.util.concurrent.atomic.AtomicInteger();
        LiteV1Api.Runner counting = (query, runtime, output) -> {
            query.withConnectionData(PureText.ENGINE_CONNECTION_DATA).executionPlan(runtime, java.util.Set.of());
            runs.incrementAndGet();
        };
        String testData = testDataBody(EngineTablePlacementTest.UNCHECKED,
                "|t::Person.all()->filter(p|$p.name == 'abcdef'->substring(1, 3))->project([p|$p.name], ['n'])", false);
        Map<String, String> routes = new java.util.LinkedHashMap<>();
        routes.put("/api/pure/v1/execution/execute", body(EngineTablePlacementTest.UNCHECKED, QUERY));
        routes.put("/api/pure/v1/execution/generatePlan", body(EngineTablePlacementTest.UNCHECKED, QUERY));
        routes.put("/api/pure/v1/execution/testDataGeneration/generateSeedData", testData);
        routes.put("/api/pure/v1/execution/testDataGeneration/generateTestData_WithDefaultSeed", testData);
        for (Map.Entry<String, String> route : routes.entrySet()) {
            for (String format : java.util.Arrays.asList(null, "serializationFormat=ARROW_IPC")) {
                LiteV1Api.Answer a = PureV1Routes.route(route.getKey(), format, route.getValue(), counting,
                        LiteV1Api.Models.COMPILED);
                assertEquals(500, a.status(), route.getKey() + " " + a.json());
                assertTrue(a.json().contains("is not yet checked on Postgres"), route.getKey() + " " + a.json());
            }
        }
        assertEquals(0, runs.get(), "a refused request reached a run");
        // the partner: the same counting runner IS reached by a query no row answers, so the zero above is the refusal's
        PureV1Routes.route("/api/pure/v1/execution/execute", null, body(EngineTablePlacementTest.UNCHECKED,
                "|" + EngineTablePlacementTest.TABLE + "->select(~[NAME])->from(t::RT)"), counting,
                LiteV1Api.Models.COMPILED);
        assertEquals(1, runs.get(), "a query no row answers runs");
    }

    /** The routes that run no query plan nothing: compile types every body (the constraint and the functions call
     *  substring) on a database not yet checked, and is answered as before. */
    @Test
    void theRoutesThatRunNoQueryAreNotRefused() {
        Map<String, Object> model = new java.util.LinkedHashMap<>();
        model.put("_type", "text");
        model.put("code", EngineTablePlacementTest.UNCHECKED);
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/compilation/compile", null, Json.toCompact(model),
                PLANS_AND_NEVER_RUNS, LiteV1Api.Models.COMPILED);
        assertEquals(200, a.status(), a.json());
    }

    /** A function value read out of a collection: the lowering asks the table for its body as for any call, so it is
     *  answered (until the edition program's step 2 the door refused it by name: its rewrite could not follow it). */
    @Test
    void aFunctionValueReadOutOfACollection_legendEnginesAnswer() {
        LiteV1Api.Answer a = route("/api/pure/v1/execution/execute", null, body("|" + EngineTablePlacementTest.TABLE
                + "->sort(~ID->ascending())->extend(~i: r|[{s: String[1]|$s->indexOf('o')}]->at(0)->eval($r.NAME->toOne()))"
                + "->select(~[i])->from(t::RT)"));
        assertEquals(200, a.status(), a.json());
        // 'abcdef', 'xoxo', 'abc', 'ab': the database's 1-based position, 0 on a miss
        assertTrue(a.json().contains("{\"values\": [0]},{\"values\": [2]},{\"values\": [0]},{\"values\": [0]}"), a.json());
    }

    /** AN ENUMERATION'S VALUE AGAINST THE STRING OF ITS NAME, outside any store query: legend-engine 4.145.0's answer is
     *  false, with or without the casts to Any, in either order (asked of the engine runner 2026-12-02 through its
     *  PlanGenerator and PlanExecutor, the equality probe {@code docs/result-boundary-homework/probes/EqualityProbe
     *  .java.txt}: legend-engine runs such a lambda in its compiled Pure, whose {@code equal} compares an enumeration's
     *  value by identity, {@code CompiledSupport.equal}). The door's answer is legend-engine's (the plan of record's item
     *  22 (6), the user: "make sure engine is faithful to engine upstream"). Through the casts to Any, {@code ==} answers
     *  true, lite's recorded gap (docs/SEMANTICS_REGISTER.md, after S143: an enumeration reached through a side typed
     *  Any is carried by its name, until the open "Any keeps its own type" work), held here so its fix moves it. */
    @Test
    void anEnumerationAgainstItsNameOutsideAStore_legendEnginesAnswer() {
        String model = MODEL + "###Pure\nEnum t::Color { RED, GREEN }\n";
        java.util.Map<String, Boolean> lambdas = new java.util.LinkedHashMap<>();
        lambdas.put("|t::Color.RED == 'RED'", false);
        lambdas.put("|'RED' == t::Color.RED", false);
        lambdas.put("|t::Color.RED->cast(@Any) == 'RED'->cast(@Any)", true);   // the recorded gap: legend-engine false
        lambdas.put("|[t::Color.RED->cast(@Any), 'GREEN']->contains('RED'->cast(@Any))", false);
        for (var e : lambdas.entrySet()) {
            String lambda = e.getKey();
            // the request names its runtime (legend-engine's execute takes one; the lambda reads no store, so it runs
            // in legend-engine's own Java)
            String request = body(model, lambda).replace(",\"context\":", ",\"runtime\":{\"_type\":\"runtimePointer\","
                    + "\"runtime\":\"t::RT\"},\"context\":");
            LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null, request, EDGE,
                    LiteV1Api.Models.COMPILED);
            assertEquals(200, a.status(), lambda + ": " + a.json());
            assertTrue(a.json().contains(String.valueOf(e.getValue())) && !a.json().contains(String.valueOf(
                    !e.getValue())), lambda + ": " + a.json());
        }
    }

    /** The model a last execute(...) runs over at pure/v1 (piece 2(b), decision 2): one firm. */
    private static final String FIRMS = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn
            {
                store: x::DB;
                type: H2;
                specification: LocalH2 { testDataSetupCSV: 'default\\nFIRM\\nID,NAME\\n1,Acme\\n'; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            """;

    /** pure/v1's execute of a lambda whose last statement is a bare execute(...) (piece 2(b), the user's decision 2 of
     *  2026-12-06, "Yes whole result"): Pure's whole Result -- its values and its activity, the SQL lite ran and its
     *  comment -- in the JSON answer; ARROW_IPC and CSV cannot hold an object holding a table and refuse it by name.
     *  Until then pure/v1 answered an internal error here ("no scalar lowering registered for resolved overload
     *  'meta::pure::router::execute'"). */
    @Test
    void aLastExecuteAnswersItsWholeResultAtPureV1() {
        String q = "|meta::pure::router::execute(|x::Firm.all()->project([f|$f.name], ['name']), x::M,"
                + " x::RT.runtimeValue, [])";
        String request = body(FIRMS, q).replace(",\"context\":", ",\"runtime\":{\"_type\":\"runtimePointer\","
                + "\"runtime\":\"x::RT\"},\"context\":");
        // JSON: legend-engine's json envelope around the Result's structure, the database's object
        LiteV1Api.Answer json = PureV1Routes.route("/api/pure/v1/execution/execute", null, request, EDGE,
                LiteV1Api.Models.COMPILED);
        assertEquals(200, json.status(), json.json());
        Json.Obj result = Json.parseObject(json.json()).getObj("values");
        assertEquals("[{\"name\":\"Acme\"}]", Json.toCompact(result.getArr("values")), json.json());
        Json.Obj activity = (Json.Obj) result.getArr("activities").items().get(0);
        assertEquals("SELECT \"t0\".NAME AS \"name\"\nFROM FIRM AS \"t0\"", activity.getString("sql"), json.json());
        assertFalse(activity.getString("comment").isEmpty(), json.json());
        // ARROW_IPC cannot hold an object holding a table: refused by name
        LiteV1Api.Answer arrow = PureV1Routes.route("/api/pure/v1/execution/execute", "serializationFormat=ARROW_IPC",
                request, EDGE, LiteV1Api.Models.COMPILED);
        assertEquals(500, arrow.status(), arrow.json());
        assertTrue(arrow.json().contains("an execute(...)'s whole Result (an object holding a table) has no ARROW_IPC"
                + " form: answer its .values or its .activities instead"), arrow.json());
    }

    /** A COMPARISON IN A GENERIC BODY, OUTSIDE ANY STORE QUERY (B1b's audit, MUST-FIX 2, 2026-12-06; ported to the venue spike, 2026-12-07): legend-engine's
     *  own Java runs it, which means legend-pure's answer -- two values of different types are never equal, a membership
     *  across types finds nothing, an index -1 -- decided by the types the arguments have at the call, which the body
     *  typed against {@code Any} cannot see. */
    @Test
    void aComparisonInAGenericBodyOutsideAStore_legendPuresAnswerByTheCallsTypes() {
        String model = MODEL + "###Pure\n"
                + "function t::same(a: Any[1], b: Any[1]): Boolean[1] { $a == $b }\n"
                + "function t::has(a: Any[*], b: Any[1]): Boolean[1] { $a->contains($b) }\n"
                + "function t::at(a: Any[*], b: Any[1]): Integer[1] { $a->indexOf($b) }\n";
        java.util.Map<String, String> lambdas = new java.util.LinkedHashMap<>();
        lambdas.put("|t::same(1, 1.0)", "false");
        lambdas.put("|t::same(1, 'a')", "false");
        lambdas.put("|t::same(2, 2)", "true");
        lambdas.put("|t::has([1, 2], 2.0)", "false");
        lambdas.put("|t::at([1, 2], 2.0)", "-1");
        for (var e : lambdas.entrySet()) {
            String request = body(model, e.getKey()).replace(",\"context\":", ",\"runtime\":{\"_type\":"
                    + "\"runtimePointer\",\"runtime\":\"t::RT\"},\"context\":");
            LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null, request, EDGE,
                    LiteV1Api.Models.COMPILED);
            assertEquals(200, a.status(), e.getKey() + ": " + a.json());
            // a constant answer is the value itself (no statement is sent); one the database computed, its one row
            String json = a.json().replaceAll("\\s", "");
            assertTrue(json.equals(e.getValue()) || json.contains("\"values\":[" + e.getValue() + "]"),
                    e.getKey() + ": " + a.json());
        }
    }

    /** legend-engine's execute route over {@code model}, the runtime {@code t::RT} named, its answer's JSON. */
    private static LiteV1Api.Answer outsideAStore(String model, String lambda) {
        String request = body(model, lambda).replace(",\"context\":", ",\"runtime\":{\"_type\":"
                + "\"runtimePointer\",\"runtime\":\"t::RT\"},\"context\":");
        return PureV1Routes.route("/api/pure/v1/execution/execute", null, request, EDGE, LiteV1Api.Models.COMPILED);
    }

    /** {@code lambda}'s one answer at legend-engine's door outside any store query: {@code expected} as a constant or as
     *  the one value of the database's row. */
    private static void outsideAStoreAnswers(String model, String lambda, String expected) {
        LiteV1Api.Answer a = outsideAStore(model, lambda);
        assertEquals(200, a.status(), lambda + ": " + a.json());
        String json = a.json().replaceAll("\\s", "");
        assertTrue(json.equals(expected) || json.contains("\"values\":[" + expected + "]"), lambda + ": " + a.json());
    }

    /** A DOOR'S COMPARISON OUTSIDE ANY STORE QUERY IS LITE'S OWN (the placement-pass build's option 2, the user's "Okay"
     *  of 2026-12-07): legend-engine's own Java runs it there, and lite answers it by its own rule, the same type and the
     *  same value. Two types that can never be equal answer false, both sides evaluated, before the database's own
     *  {@code =} is reached ({@code 1 == 1.0}); a pair whose types differ only inside it is the database's {@code =}, as
     *  before the placement pass (landing train 1's audit, B2, 2026-12-07); values whose types are
     *  known only when the query runs, by the type each holds. MOVED ANSWER: an Integer and a Decimal of one value
     *  compare by value, equal, where legend-pure answers not equal (the register row this build proposes). */
    @Test
    void aComparisonOutsideAStore_isLitesOwn_theSameTypeAndTheSameValue() {
        String model = MODEL + "###Pure\n"
                + "function t::firstOf(a: Any[*]): Any[1] { $a->at(0) }\n";
        java.util.Map<String, String> lambdas = new java.util.LinkedHashMap<>();
        // the trap: two known types, never the database's own =
        lambdas.put("|1 == 1.0", "false");
        lambdas.put("|[1, 2]->contains(2.0)", "false");
        // a pair whose types differ only inside it: the database's =, as before the placement pass (landing train 1's
        // audit, B2, 2026-12-07; legend-pure's rule does not read inside a container) -- on H2 the two objects differ,
        // false, the database's row (measured on main, 2a35b99442, the same day; DuckDB's = answers true)
        lambdas.put("|pair(1, 'a') == pair(1.0, 'a')", "false");
        lambdas.put("|pair(1, 'a') == pair(1, 'a')", "true");
        // values whose types are known only when the query runs: a mixed list, and a map of them
        lambdas.put("|t::firstOf([1, 'a']) == '1'", "false");
        lambdas.put("|t::firstOf([1, 'a']) == 1", "true");
        lambdas.put("|t::firstOf(newMap([pair('k', 1)])->get('k')) == '1'", "false");
        // an Integer and a Decimal of one value, as legend-engine's own Java answers each outside a store query (the
        // engine runner, 4.145.0, 2026-12-07): == by value, the moved answer (legend-pure: not equal); in, contains
        // and indexOf by type, as legend-pure answers them too
        lambdas.put("|1 == 1D", "true");
        lambdas.put("|1->in([1D, 2D])", "false");
        lambdas.put("|[1D, 2D]->contains(1)", "false");
        lambdas.put("|[1D, 2D]->indexOf(1)", "-1");
        // and the same against a COMPUTED Decimal: by type too, a literal 1 the Integer it is (landing train 1's audit,
        // B1, 2026-12-07: lite's literal rule, eq($x.salary, 50000), is not this door's)
        lambdas.put("|[1D, 2D]->filter(x|$x > 0D)->contains(1)", "false");
        lambdas.put("|1->in([1D, 2D]->filter(x|$x > 0D))", "false");
        lambdas.put("|[1D, 2D]->filter(x|$x > 0D)->indexOf(1)", "-1");
        lambdas.put("|eq(1, 2D - 1D)", "false");
        // unchanged: eq is the same type and the same value (S436, S460); an Integer and a Float never compare (S462)
        lambdas.put("|eq(1, 1D)", "false");
        lambdas.put("|1 == 1.0", "false");
        for (var e : lambdas.entrySet()) {
            outsideAStoreAnswers(model, e.getKey(), e.getValue());
        }
        // the pair's false is the database's own =, not an answer by the types
        String pairs = outsideAStore(model, "|pair(1, 'a') == pair(1.0, 'a')").json().replaceAll("\\s", "");
        assertTrue(pairs.contains("'a')=JSON_OBJECT(") && pairs.contains("\"values\":[false]"), pairs);
    }

    /** A side that raises is still evaluated where two types answer "never equal" (the placement-pass build's option 2:
     *  until then legend-pure's rule answered the constant false and the side was not run, where legend-pure itself
     *  evaluates it): {@code [1, 2]->at(5)} raises. */
    @Test
    void aSideThatRaises_outsideAStore_isEvaluatedAndRaises() {
        LiteV1Api.Answer a = outsideAStore(MODEL, "|[1, 2]->at(5) == 1.0");
        assertTrue(a.status() != 200, a.json());
    }

    // ---- the placement pass's audit (2026-12-07, docs/records/audits/PLACEMENT-PASS-build-audit-d00e9322.md) ---------

    /** A person table with a to-many firm table under it, the classes, an association and a relational mapping, on H2
     *  with rows declared: person 1 has firm 1 ('ab'), person 2 has firm 2 ('cd'). A text block, so the parser corpus
     *  reads it as one sectioned program. */
    static final String PERSON_FIRMS = """
            ###Relational
            Database t::FDB ( Table PER ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32) )\
             Table FIRM ( ID INTEGER PRIMARY KEY, PER_ID INTEGER, LEGAL VARCHAR(32) )\
             Join PerFirm(PER.ID = FIRM.PER_ID) )
            ###Pure
            Class t::P { id: Integer[1]; name: String[1];\
             firmNamed(n: String[1]) { $this.firms->filter(f|$f.legalName == $n) }: t::F[*]; }
            Class t::F { id: Integer[1]; legalName: String[1]; }
            Association t::PF { owner: t::P[1]; firms: t::F[*]; }
            ###Mapping
            Mapping t::FM ( t::P: Relational { ~mainTable [t::FDB]PER id: [t::FDB]PER.ID, name: [t::FDB]PER.NAME }\
             t::F: Relational { ~mainTable [t::FDB]FIRM id: [t::FDB]FIRM.ID, legalName: [t::FDB]FIRM.LEGAL }\
             t::PF: Relational { AssociationMapping ( owner: [t::FDB]@PerFirm, firms: [t::FDB]@PerFirm ) } )
            ###Connection
            RelationalDatabaseConnection t::FConn { store: t::FDB; type: H2; specification: LocalH2 {\
             testDataSetupCSV: 'default\\nPER\\nID,NAME\\n1,a\\n2,b\\n-----\\ndefault\\nFIRM\\n\
            ID,PER_ID,LEGAL\\n1,1,ab\\n2,2,cd\\n'; }; auth: DefaultH2; }
            ###Runtime
            Runtime t::FRT { mappings: [t::FM]; connections: [ t::FDB: [ c1: t::FConn ] ]; }
            """;

    private static LiteV1Api.Answer personFirms(String lambda) {
        String request = body(PERSON_FIRMS, lambda).replace(",\"context\":", ",\"runtime\":{\"_type\":"
                + "\"runtimePointer\",\"runtime\":\"t::FRT\"},\"context\":");
        return PureV1Routes.route("/api/pure/v1/execution/execute", null, request, EDGE, LiteV1Api.Models.COMPILED);
    }

    /** BLOCKER 1, where it happens: a membership over a to-many navigation, placed outside any store query (as the
     *  resolver's placing marks a model-to-model mapping's code: {@code ClassSources.outsideStore}), which the resolver
     *  rewrites into an EXISTS over the firms. The EXISTS's equality is the membership's, placed where the membership
     *  was, so the pass answers it as legend-pure does across types (an Integer id against a Float: never equal), and
     *  no comparison of the id with 1.0 reaches the database. Until the audit's fix the equality was minted inside a
     *  store query and the database compared {@code "t1".ID = CAST(1.0 AS DOUBLE PRECISION)}. (The audit's end-to-end
     *  scenario does not reach this rewrite in lite: a graph fetch of the transform takes the scalar subquery route and
     *  answers false on both builds, and a projection of it stops at the resolver's undemanded-navigation wall.) */
    @Test
    void aMembershipPlacedOutsideAStoreQuery_itsExistsEqualityIsPlacedWithIt() {
        com.legend.compiler.element.ModelContext c = com.legend.Compiler.compileModel(PERSON_FIRMS);
        com.legend.TypedQuery q = com.legend.Compiler.query(c, "|t::P.all()->filter(p|$p.firms.id->contains(1.0))"
                + "->project(~[i: x|$x.id])->from(t::FM, t::FRT)").inEdition(com.legend.compiler.spec.edition.Edition.ENGINE);
        java.util.List<com.legend.compiler.spec.typed.TypedSpec> marked = new java.util.ArrayList<>();
        for (com.legend.compiler.spec.typed.TypedSpec st : q.body()) {
            marked.add(membershipsOutside(st, c));
        }
        String inside = q.withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::FRT").sql();
        assertTrue(inside.contains("CAST(1.0 AS DOUBLE PRECISION)"), "inside a store query, the database's: " + inside);
        String outside = q.withBody(marked).withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::FRT").sql();
        // never equal, answered by the two types (option 2, 2026-12-07: lite's own rule): never the database's own =
        assertFalse(outside.contains("\"t1\".ID = CAST(1.0"), "outside a store query, never the database's =: " + outside);
    }

    private static com.legend.compiler.spec.typed.TypedSpec membershipsOutside(
            com.legend.compiler.spec.typed.TypedSpec n, com.legend.compiler.element.ModelContext c) {
        com.legend.compiler.spec.typed.TypedSpec kids = n.mapChildren(k -> membershipsOutside(k, c));
        return kids instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && call.callee().qualifiedName().contains("contains")
                ? com.legend.compiler.spec.Placing.outside(call, c) : kids;
    }

    /** SHOULD-FIX 2: a value let kept for a later read (a graph fetch's qualified property's argument) is decided by the
     *  pass like any statement: legend-pure's {@code substring(0, 2)} outside any store query, 'ab', and seeded. */
    @Test
    void aValueLetAGraphFetchReads_isDecidedAndSeeded() {
        LiteV1Api.Answer a = personFirms("{|let n = 'abcdef'->substring(0, 2); t::P.all()->graphFetch(#{t::P{name,"
                + "firmNamed($n){legalName}}}#)->serialize(#{t::P{name,firmNamed($n){legalName}}}#)->from(t::FM, t::FRT);}");
        assertEquals(200, a.status(), a.json());
        assertTrue(a.json().replaceAll("\\s", "").contains("\"legalName\":\"ab\""), a.json());
    }

    /** SHOULD-FIX 3: a computed function value whose code reads an earlier let's value, substituted by reference. The
     *  earlier let is already placed outside any store query (its calls marked, decided by the pass), so it means the
     *  same wherever the function value runs, and the inliner's one early question ({@code placedAlike}) admits the
     *  value; its own placement-dependent code is still refused. Asked of the typed value itself: lite plans no
     *  evaluation of a computed function value on either build (its eval is never lowered), and the audit's own scenario
     *  ({@code ->at(0)} of a written list) is folded to the lambda, code alone, which is never asked. */
    @Test
    void aComputedFunctionValueHoldingAnEarlierLetsPlacedCode_isPlacedAlike() {
        com.legend.compiler.element.ModelContext c = com.legend.Compiler.compileModel(PERSON_FIRMS);
        com.legend.compiler.spec.typed.TypedSpec value = com.legend.Compiler.query(c,
                "|[{s: String[1]|$s + 'abcdef'->substring(0, 2)}, {s: String[1]|$s}]->reverse()")
                .inEdition(com.legend.compiler.spec.edition.Edition.ENGINE).expression();
        // its own substring, placement-dependent at legend-engine's door, is not placed alike
        assertFalse(com.legend.compiler.spec.edition.OutsideAStoreQuery.placedAlike(value, c));
        // the same code read from a let the inliner placed outside a store query: placed alike
        assertTrue(com.legend.compiler.spec.edition.OutsideAStoreQuery.placedAlike(substringsOutside(value, c), c));
    }

    private static com.legend.compiler.spec.typed.TypedSpec substringsOutside(
            com.legend.compiler.spec.typed.TypedSpec n, com.legend.compiler.element.ModelContext c) {
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && call.callee().qualifiedName().contains("substring")) {
            return com.legend.compiler.spec.Placing.allOutside(call, c);
        }
        return n.mapChildren(k -> substringsOutside(k, c));
    }
}
