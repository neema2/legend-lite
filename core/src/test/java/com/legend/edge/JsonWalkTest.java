// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A WALK OVER LEGEND-ENGINE'S RESULT JSON, APPLIED AT THE EDGE ({@link JsonWalk}; part B's B8, 2026-11-30): each step
 * with legend-pure's meaning, read in the pinned sources -- an object's members in a HashMap's order (json-simple's
 * {@code JSONObject}), an integer token an Integer and any other number a Float, a string escaped by json-simple's
 * {@code JSONValue.escape}. (Its cases over the result object the edge writes from a query's typed rows,
 * {@code compat.PrintedSides.engineResult}, are compatibility/test-runner's {@code compat.JsonWalkSidesTest} since
 * 2026-12-01, the merge of step 9 into part B: the printed sides are the tests' harness's since step 9's S3.)
 */
class JsonWalkTest {

    private static final List<JsonWalk.Step> RESULT = List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
            new JsonWalk.Member("result"), new JsonWalk.Value(), new JsonWalk.ToOne());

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
    @DisplayName("what a walk answers: a member at most one, members and elements many, toOne one")
    void answers() {
        assertEquals(JsonWalk.Answers.ZERO_OR_ONE, JsonWalk.answers(List.of(new JsonWalk.Cast(JsonWalk.Kind.OBJECT),
                new JsonWalk.Member("result"))));
        assertEquals(JsonWalk.Answers.ONE, JsonWalk.answers(RESULT));
    }
}
