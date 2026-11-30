// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A WALK OVER LEGEND-ENGINE'S RESULT JSON, APPLIED AT THE EDGE ({@link JsonWalk}; part B's B8, 2026-11-30): each step
 * with legend-pure's meaning, read in the pinned sources -- an object's members in a HashMap's order (json-simple's
 * {@code JSONObject}), an integer token an Integer and any other number a Float, a string escaped by json-simple's
 * {@code JSONValue.escape} -- over the result object the edge writes from a query's typed rows
 * ({@link PrintedSides#engineResult}).
 */
class JsonWalkTest {

    private static ExecutionPlan.Column column(String name, String type) {
        return new ExecutionPlan.Column(name, type, new ExecutionPlan.Multiplicity(1, 1), null, null, null);
    }

    private static final List<JsonWalk.Step> RESULT = List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
            new JsonWalk.Member("result"), new JsonWalk.Value(), new JsonWalk.ToOne());

    private static List<JsonWalk.Step> walk(List<JsonWalk.Step> head, JsonWalk.Step... rest) {
        List<JsonWalk.Step> out = new java.util.ArrayList<>(head);
        out.addAll(Arrays.asList(rest));
        return out;
    }

    @Test
    @DisplayName("the result member's compact text: columns and rows in legend-pure's order, testPushDownProjectWithParameter's golden")
    void theResultsCompactText() {
        List<ExecutionPlan.Column> columns = List.of(column("syntype", "String"), column("name", "String"));
        List<List<Object>> rows = List.of(Arrays.asList("CUSIP", "CUSIP1"), Arrays.asList("CUSIP", "CUSIP2"),
                Arrays.asList("CUSIP", "CUSIP3"));
        assertEquals(List.of("{\"columns\":[\"syntype\",\"name\"],\"rows\":[{\"values\":[\"CUSIP\",\"CUSIP1\"]},"
                        + "{\"values\":[\"CUSIP\",\"CUSIP2\"]},{\"values\":[\"CUSIP\",\"CUSIP3\"]}]}"),
                JsonWalk.applied(PrintedSides.engineResult(columns, rows), walk(RESULT, new JsonWalk.Compact())));
    }

    @Test
    @DisplayName("each row's values as texts, over many values: runLegendTest's walk")
    void eachRowsValues() {
        List<ExecutionPlan.Column> columns = List.of(column("name", "String"));
        List<List<Object>> rows = List.of(Arrays.asList("John"), Arrays.asList("Anthony"));
        List<JsonWalk.Step> steps = walk(RESULT, new JsonWalk.Cast(JsonWalk.Kind.OBJECT), new JsonWalk.Member("rows"),
                new JsonWalk.Value(), new JsonWalk.Cast(JsonWalk.Kind.ARRAY), new JsonWalk.Elements(),
                new JsonWalk.Cast(JsonWalk.Kind.OBJECT), new JsonWalk.Members(), new JsonWalk.Value(),
                new JsonWalk.Cast(JsonWalk.Kind.ARRAY), new JsonWalk.Elements(),
                new JsonWalk.Cast(JsonWalk.Kind.STRING), new JsonWalk.Text());
        assertEquals(JsonWalk.Answers.MANY, JsonWalk.answers(steps));
        assertEquals(List.of("John", "Anthony"), JsonWalk.applied(PrintedSides.engineResult(columns, rows), steps));
    }

    @Test
    @DisplayName("an object's members in a HashMap's order, as json-simple parses them")
    void membersInAHashMapsOrder() {
        java.util.LinkedHashMap<String, Json.Node> fields = new java.util.LinkedHashMap<>();
        fields.put("builder", Json.num(1));
        fields.put("activities", Json.num(2));
        fields.put("result", Json.num(3));
        java.util.HashMap<String, Object> hashed = new java.util.HashMap<>();
        hashed.put("builder", 1);
        hashed.put("activities", 2);
        hashed.put("result", 3);
        StringBuilder expected = new StringBuilder("{");
        hashed.forEach((k, v) -> expected.append(expected.length() > 1 ? "," : "").append('"').append(k).append("\":")
                .append(v));
        assertEquals(expected.append('}').toString(), JsonWalk.compact(JsonWalk.parsed(new Json.Obj(fields))));
    }

    @Test
    @DisplayName("numbers: an integer token an Integer's digits, any other a Float's legend-pure print")
    void numbers() {
        assertEquals("12", JsonWalk.compact(JsonWalk.parsed(Json.Num.ofToken("12", new java.math.BigDecimal("12")))));
        assertEquals("1.5", JsonWalk.compact(JsonWalk.parsed(Json.Num.ofToken("1.50", new java.math.BigDecimal("1.50")))));
        assertEquals("10000000000.0",
                JsonWalk.compact(JsonWalk.parsed(Json.Num.ofToken("1.0E10", new java.math.BigDecimal("1.0E10")))));
        assertEquals("null", JsonWalk.compact(JsonWalk.parsed(Json.nil())));
        assertEquals("true", JsonWalk.compact(JsonWalk.parsed(Json.bool(true))));
    }

    @Test
    @DisplayName("a string escaped as json-simple escapes it: the slash, the named controls, the others as upper-case hex")
    void escaped() {
        assertEquals("\"a\\/b\\\"c\\\\d\\n\\u001F\\u20AC\"", JsonWalk.quoted("a/b\"c\\d\n\u001f€"));
        assertEquals("\"é\"", JsonWalk.quoted("é"));
    }

    @Test
    @DisplayName("legend-pure's errors: a cast to another kind, toOne of none")
    void errors() {
        List<ExecutionPlan.Column> columns = List.of(column("name", "String"));
        Json.Node doc = PrintedSides.engineResult(columns, List.of());
        assertThrows(com.legend.error.DataError.class, () -> JsonWalk.applied(doc, List.of(
                new JsonWalk.Cast(JsonWalk.Kind.ARRAY), new JsonWalk.Compact())));
        assertThrows(com.legend.error.DataError.class, () -> JsonWalk.applied(doc, List.of(
                new JsonWalk.Cast(JsonWalk.Kind.OBJECT), new JsonWalk.Member("builder"), new JsonWalk.Value(),
                new JsonWalk.ToOne(), new JsonWalk.Compact())));
    }

    @Test
    @DisplayName("what a walk answers: a member at most one, members and elements many, toOne one")
    void answers() {
        assertEquals(JsonWalk.Answers.ZERO_OR_ONE, JsonWalk.answers(List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
                new JsonWalk.Member("result"))));
        assertEquals(JsonWalk.Answers.ONE, JsonWalk.answers(RESULT));
    }

    @Test
    @DisplayName("a serialized root's json builder, whole or walked to a count: legend-engine's envelope around the"
            + " database's text (part B's B8b)")
    void theJsonBuilder() {
        List<ExecutionPlan.Column> one = List.of(column("value", "String"));
        List<List<Object>> text = List.of(Arrays.asList((Object) "[{\"name\":\"A\"},{\"name\":\"B\"}]"));
        PrintedSides.Print whole = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(), JsonWalk.Envelope.JSON);
        assertEquals("{\"builder\":{\"_type\":\"json\"},\"values\":[{\"name\":\"A\"},{\"name\":\"B\"}]}",
                PrintedSides.print(whole, one, text));
        PrintedSides.Print count = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
                        new JsonWalk.Member("values"), new JsonWalk.Value(), new JsonWalk.Cast(JsonWalk.Kind.ARRAY),
                        new JsonWalk.Elements(), new JsonWalk.Size()), JsonWalk.Envelope.JSON);
        assertEquals(2L, PrintedSides.print(count, one, text));
        // a relation's envelope is written as far as its result member alone: a walk reads it first, never whole
        assertThrows(IllegalStateException.class, () -> new PrintedSides.Print(
                PureRelationTextWriter.Form.ENGINE_RESULT, false, false, List.of(), null, null, List.of(), List.of(),
                JsonWalk.Envelope.TDS));
        // size() is the walk's last step
        assertEquals(false, JsonWalk.answersACount(List.of(new JsonWalk.Size(), new JsonWalk.Compact())));
    }
}
