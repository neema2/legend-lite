// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.json.Json;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE SQL TEXT A LEGEND-ENGINE REQUEST ASKS FOR, AFTER A2 (the compatibility program's stage A, ratified by the user
 * 2026-11-19; the compat owner's planted requests for A2's first PR). legend-engine's SQL text printers were deleted
 * under CP-4 (upstream's SQL text is never promised): a request that itself asks for SQL text answers lite's own, and
 * every other request is untouched. The pure/v1 route reached those printers through two hooks alone (census B2's
 * bytecode walk from {@code PureV1Routes.generatePlan}, A2-shape-note.md section 2): the upstream plan facet (a
 * plan-text or DDL native) and the activity-text two-form (a query reading an execute's {@code activities[].sql}).
 *
 * <p>One request of each shape, sent to pure/v1's execute and generatePlan as the edge golden net sends its own:
 * <ul>
 *   <li>{@code ordinary}: the net's own {@code tds} request, a plain relation query, which reaches neither hook. Its
 *   execute answer and its plan are BYTE-IDENTICAL to the net's lines, recorded before A2 (the net's
 *   {@code edge/pure_v1_answers.tsv}, current at main {@code b75d6c73a});</li>
 *   <li>{@code ddl}: a DDL native's text (the upstream plan facet): REFUSED BY NAME since 2026-11-26 (the user's
 *   ruling, "I'm good with refusing those engine functions in the user/product path"; register S427). Asked of
 *   legend-engine 4.145.0 itself, a query that calls {@code createTableStatement}, {@code dropTableStatement},
 *   {@code createSchemaStatement} or {@code dropSchemaStatement} fails when it is compiled ("Function does not
 *   exist"), as its other plan-text functions do: they are its own tests' and its own Java's. Until then this route
 *   answered the edge's H2 dialect's DDL;</li>
 *   <li>{@code activitySql}: an execute's activity SQL read back (the activity-text two-form): lite's H2 SQL of the
 *   inner query.</li>
 * </ul>
 * The two SQL-text requests are answered through generatePlan, their plans pinned as golden lines
 * ({@code edge/pure_v1_sql_text.tsv}, ids masked as the net masks them): pure/v1's execute refused a scalar result by
 * name before A2 and after, until step 8's part B (item 8, 2026-11-30), which answers one; the plans stay the pinned
 * lines. With {@code LEGEND_A2_RECORD} set in the environment, the test prints the lines it computed
 * instead of comparing them, to record them.
 */
class PureV1SqlTextTest {

    private static final String RT = "->from(trades::h2::RT)";
    private static final String TRADES = "#>{trades::h2::DB.TRADES_SCHEMA.TRADES}#";

    /** name -> the lambda's grammar. */
    private static final Map<String, String> REQUESTS = new LinkedHashMap<>();

    static {
        // the net's "tds" request, as PureV1EdgeGoldenTest sends it
        REQUESTS.put("ordinary", "|" + TRADES + "->select(~[year, region])->sort([~year->ascending(),"
                + " ~region->ascending()])->limit(2)" + RT);
        REQUESTS.put("ddl", "|meta::relational::functions::toDDL::createTableStatement(trades::h2::DB, 'TRADES_SCHEMA',"
                + " 'TRADES')");
        REQUESTS.put("activitySql", "|meta::pure::router::execute(|" + TRADES + "->select(~[year])->limit(1),"
                + " trades::h2::M, trades::h2::RT.runtimeValue, []).activities->at(0)"
                + "->cast(@meta::relational::mapping::RelationalActivity).sql");
    }

    /** The net's model; with an empty mapping for the execute the activity request reads back. */
    private static String model(String request) throws IOException {
        String model = resource("upstream-api/trades-h2.pure");
        return request.equals("activitySql") ? model + "\n###Mapping\nMapping trades::h2::M\n(\n)\n" : model;
    }

    private static String resource(String name) throws IOException {
        try (InputStream in = PureV1SqlTextTest.class.getClassLoader().getResourceAsStream(name)) {
            if (in == null) {
                throw new IOException("no resource " + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static final java.util.regex.Pattern IDS = java.util.regex.Pattern.compile(
            "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private static String answer(java.util.function.Supplier<LiteV1Api.Answer> call) {
        return answer(call, null);
    }

    /** An answer's status and compact JSON; with {@code sql}, its activities are taken out into {@code sql} and the
     *  answer is kept without them, as the edge net records an execute answer since S0 (PureV1EdgeGoldenTest.answer;
     *  #123, merged here with A5's #124 on 2026-11-19: the activities are pure_v1_plan_text.tsv's line). */
    private static String answer(java.util.function.Supplier<LiteV1Api.Answer> call,
            java.util.function.@com.legend.base.Nullable Consumer<String> sql) {
        try {
            LiteV1Api.Answer a = call.get();
            String json = a.json();
            try {
                Json.Obj o = Json.parseObject(json);
                if (sql != null && o.has("activities")) {
                    sql.accept(Json.toCompact(o.get("activities")));
                    o.fields().remove("activities");
                }
                json = Json.toCompact(o);
            } catch (RuntimeException notJson) {
                // an answer that is no JSON object is recorded as it is
            }
            return a.status() + "\t" + json;
        } catch (RuntimeException e) {
            return "THREW\t" + e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    private static String masked(String line) {
        return IDS.matcher(line).replaceAll("<id>").replace("\n", "\\n").replace("\r", "");
    }

    /** An answer as the edge net writes its line since S0 (PureV1EdgeGoldenTest.line): ids masked, each backslash
     *  doubled before a newline is escaped -- the ordinary request is compared with the net's own lines. */
    private static String netLine(String line) {
        return IDS.matcher(line).replaceAll("<id>").replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "");
    }

    /** Each request's execute and generatePlan answers, by line name ({@code execute.<name>}, {@code plan.<name>}). */
    static Map<String, String> answers() throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, String> r : REQUESTS.entrySet()) {
            String model = Json.toCompact(Map.of("_type", "text", "code", model(r.getKey())));
            String function = com.legend.edge.PureV1Routes.grammarToJsonLambda(r.getValue(), false).json();
            // the SQL-text requests name their runtime as Studio's ExecuteInput does (a runtimePointer); the ordinary one
            // is the net's body exactly
            String runtime = r.getKey().equals("ordinary") ? ""
                    : ",\"runtime\":{\"_type\":\"runtimePointer\",\"runtime\":\"trades::h2::RT\"}";
            String body = "{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":" + model
                    + runtime + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
            if (r.getKey().equals("ordinary")) {
                // the net's three lines for the same request (S0's format): the answer without its activities, the
                // activities, and the plan (pure_v1_plan_text.tsv holds the last two since #123)
                String[] activities = new String[1];
                out.put("execute." + r.getKey(), netLine(answer(() -> com.legend.edge.PureV1Routes.execute(body,
                        PureV1EdgeGoldenTest.RECORDER), a -> activities[0] = a)));
                out.put("activities." + r.getKey(), activities[0] == null ? "(none)" : netLine(activities[0]));
                out.put("plan." + r.getKey(), netLine(answer(() -> com.legend.edge.PureV1Routes.generatePlan(body))));
                continue;
            }
            out.put("plan." + r.getKey(), masked(answer(() -> com.legend.edge.PureV1Routes.generatePlan(body))));
        }
        return out;
    }

    /** A golden file: one {@code name TAB answer} line each. */
    private static Map<String, String> golden(String name) throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        for (String line : resource(name).split("\n")) {
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            int tab = line.indexOf('\t');
            out.put(line.substring(0, tab), line.substring(tab + 1));
        }
        return out;
    }

    @Test
    void anOrdinaryRequestIsUntouchedAndASqlTextRequestAnswersLitesSql() throws IOException {
        Map<String, String> answers = answers();
        if (System.getenv("LEGEND_A2_RECORD") != null) {
            answers.forEach((k, v) -> System.out.println("[a2-sql-text]\t" + k + "\t" + v));
            return;
        }
        // the ordinary request: byte-identical to the net's lines for the same request, recorded before A2
        Map<String, String> net = golden("edge/pure_v1_answers.tsv");
        // (the activities and the plan: the net's plan-text file since S0, #123 -- merged here with A5's #124,
        // 2026-11-19, in the batch's order A2, A5, A4)
        Map<String, String> netPlanText = golden("edge/pure_v1_plan_text.tsv");
        assertEquals(net.get("tds"), answers.get("execute.ordinary"), "the ordinary request's execute answer");
        assertEquals(netPlanText.get("activities.tds"), answers.get("activities.ordinary"),
                "the ordinary request's activities");
        assertEquals(netPlanText.get("plan.tds"), answers.get("plan.ordinary"), "the ordinary request's plan");
        assertFalse(answers.get("plan.ordinary").contains("THREW"), answers.get("plan.ordinary"));
        // the SQL-text requests: their golden lines
        Map<String, String> golden = golden("edge/pure_v1_sql_text.tsv");
        for (String k : java.util.List.of("plan.ddl", "plan.activitySql")) {
            assertEquals(golden.get(k), answers.get(k), k);
        }
        // the DDL asked for is refused by name, in legend-engine's compile-error envelope, as legend-engine refuses it
        String plan = answers.get("plan.ddl");
        assertTrue(plan.startsWith("500\t"), plan);
        Json.Obj refusal = Json.parseObject(plan.substring(plan.indexOf('\t') + 1));
        assertEquals("COMPILATION", refusal.getString("errorType"), plan);
        assertTrue(refusal.getString("message").contains("legend-engine's plan-text functions")
                && refusal.getString("message").contains("the DDL text generators"), plan);
        // the activity's SQL is lite's H2 text of the inner query, never legend-engine's ("root" aliases, lower case)
        String sql = answers.get("plan.activitySql");
        assertTrue(sql.contains("'SELECT \\\"t0\\\".\\\"YEAR\\\" AS \\\"year\\\"\\nFROM TRADES_SCHEMA.TRADES AS \\\"t0\\\"\\nLIMIT 1'"),
                sql);
        assertFalse(sql.contains("\\\"root\\\""), sql);
    }
}
