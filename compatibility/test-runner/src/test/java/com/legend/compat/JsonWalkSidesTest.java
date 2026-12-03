// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.JsonWalk;
import com.legend.edge.PureRelationTextWriter;
import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A WALK OVER LEGEND-ENGINE'S RESULT JSON, APPLIED AT THE EDGE ({@link JsonWalk}; part B's B8, 2026-11-30), over the
 * result object the edge writes from a query's typed rows ({@link PrintedSides#engineResult}) and the json builder it
 * writes around a serialized root. (The edge's {@code JsonWalkTest}'s cases that read the printed sides, moved here
 * 2026-12-01, the merge of step 9 into part B: the printed sides are the tests' harness's since step 9's S3; the
 * walk's own steps stay tested beside it in the core.)
 */
class JsonWalkSidesTest {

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
    @DisplayName("a serialized root's json builder, whole or walked to a count: legend-engine's envelope around the"
            + " database's text (part B's B8b)")
    void theJsonBuilder() {
        List<ExecutionPlan.Column> one = List.of(column("value", "String"));
        List<List<Object>> text = List.of(Arrays.asList((Object) "[{\"name\":\"A\"},{\"name\":\"B\"}]"));
        PrintedSides.Print whole = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(), JsonWalk.Envelope.JSON, null);
        assertEquals("{\"builder\":{\"_type\":\"json\"},\"values\":[{\"name\":\"A\"},{\"name\":\"B\"}]}",
                PrintedSides.print(whole, one, text));
        PrintedSides.Print count = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
                        new JsonWalk.Member("values"), new JsonWalk.Value(), new JsonWalk.Cast(JsonWalk.Kind.ARRAY),
                        new JsonWalk.Elements(), new JsonWalk.Size()), JsonWalk.Envelope.JSON, null);
        assertEquals(2L, PrintedSides.print(count, one, text));
        // a relation's envelope is written as far as its result member alone: a walk reads it first, never whole
        assertThrows(IllegalStateException.class, () -> new PrintedSides.Print(
                PureRelationTextWriter.Form.ENGINE_RESULT, false, false, List.of(), null, null, List.of(), List.of(),
                JsonWalk.Envelope.TDS, null));
        // size() is the walk's last step
        assertEquals(false, JsonWalk.answersACount(List.of(new JsonWalk.Size(), new JsonWalk.Compact())));
    }

    @Test
    @DisplayName("an executed serialize's values, printed by legend-engine's JsonBuilder rule: one object bare, its"
            + " spelling the database's; none or several the array as written (the executeValues spike)")
    void anExecutedSerializesValues() {
        List<ExecutionPlan.Column> one = List.of(column("value", "String"));
        PrintedSides.Print values = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(), JsonWalk.Envelope.VALUES, null);
        // the element's own text, cut from the array's: its key order and its spacing as the database wrote them
        assertEquals("{\"b\": 1,\"a\":\"x, y\"}", PrintedSides.print(values, one,
                List.of(Arrays.asList((Object) " [ {\"b\": 1,\"a\":\"x, y\"} ] "))));
        assertEquals("[]", PrintedSides.print(values, one, List.of(Arrays.asList((Object) "[]"))));
        assertEquals("[{\"a\":1},{\"a\":2}]", PrintedSides.print(values, one,
                List.of(Arrays.asList((Object) "[{\"a\":1},{\"a\":2}]"))));
        // a to-one graph's object is already bare
        assertEquals("{\"a\":1}", PrintedSides.print(values, one, List.of(Arrays.asList((Object) "{\"a\":1}"))));
        // and the json builder's values the same way, as the frame's values read was folded before
        PrintedSides.Print whole = new PrintedSides.Print(PureRelationTextWriter.Form.ENGINE_RESULT, false, false,
                List.of(), null, null, List.of(), List.of(), JsonWalk.Envelope.JSON, null);
        assertEquals("{\"builder\":{\"_type\":\"json\"},\"values\":{\"name\":\"A\"}}", PrintedSides.print(whole, one,
                List.of(Arrays.asList((Object) "[{\"name\":\"A\"}]"))));
        // the values are printed whole: no walk reads them
        assertThrows(IllegalStateException.class, () -> new PrintedSides.Print(
                PureRelationTextWriter.Form.ENGINE_RESULT, false, false, List.of(), null, null, List.of(),
                List.of(new JsonWalk.Size()), JsonWalk.Envelope.VALUES, null));
        // and the side's answer is its one text
        assertThrows(IllegalStateException.class, () -> PrintedSides.print(values, one, List.of()));
    }

    @Test
    @DisplayName("legend-engine's routed query's print, from the set lite's activity answers: the main set named as"
            + " legend-engine's protocol names it, an aggregate view by its own id (census C15)")
    void aRoutedQuerysPrint() {
        List<ExecutionPlan.Column> one = List.of(column("rewrittenQuery", "String"));
        com.legend.edge.AggAwareActivities.Routed routed = new com.legend.edge.AggAwareActivities.Routed("SCT",
                "Wholesales", " -> filter(x:t::Wholesales[1] | $x.isCancelled == 'N';)");
        PrintedSides.Print print = new PrintedSides.Print(PureRelationTextWriter.Form.ROUTED_QUERY, false, false,
                List.of(), null, null, List.of(), List.of(), null, routed);
        assertEquals(" | [SCT_Main Class Wholesales].all() -> filter(x:t::Wholesales[1] | $x.isCancelled == 'N';);",
                PrintedSides.print(print, one, List.of(Arrays.asList((Object) "SCT"))));
        assertEquals(" | [SCT_Aggregate_0 Class Wholesales].all() -> filter(x:t::Wholesales[1] | $x.isCancelled =="
                + " 'N';);", PrintedSides.print(print, one, List.of(Arrays.asList((Object) "SCT_Aggregate_0"))));
        // the print is a routed query's alone, and the side's answer its one set
        assertThrows(IllegalStateException.class, () -> new PrintedSides.Print(
                PureRelationTextWriter.Form.ROUTED_QUERY, false, false, List.of(), null, null, List.of(), List.of(),
                null, null));
        assertThrows(IllegalStateException.class, () -> PrintedSides.print(print, one, List.of()));
    }
}
