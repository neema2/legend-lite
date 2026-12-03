// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan.GraphKey;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * LEGEND-ENGINE'S KEYS OF A GRAPH'S JSON, SPELLED AT ITS DOOR (census C06 of the one-edition program, 2026-12-03): each
 * key the plan states with its arguments, legend-engine's way ({@code +0000} after a time, a String quoted; phase D's
 * D1.2), renamed in the database's JSON text with every other character as written.
 */
class GraphKeysTest {

    private static GraphKey key(String key, String property, GraphKey.Argument... arguments) {
        return new GraphKey(key, property, List.of(arguments));
    }

    private static GraphKey.Argument arg(GraphKey.Kind kind, String written) {
        return new GraphKey.Argument(kind, written);
    }

    @Test
    void eachArgumentAsLegendEngineSpellsIt() {
        assertEquals("synonyms(2023-10-15T00:00:00+0000)", GraphKeys.engineKey(key(
                "synonyms(2023-10-15T00:00:00.000000000Z)", "synonyms", arg(GraphKey.Kind.DATE, "2023-10-15T00:00:00"))));
        assertEquals("product(2019-08-26T00:00:00.000000000+0000)", GraphKeys.engineKey(key(
                "product(2019-08-26T00:00:00.000000000Z)", "product",
                arg(GraphKey.Kind.DATE, "2019-08-26T00:00:00.000000000"))));
        assertEquals("address(2023-10-15)", GraphKeys.engineKey(key("address(2023-10-15)", "address",
                arg(GraphKey.Kind.DATE, "2023-10-15"))));
        assertEquals("name('abc', 1, true, $d)", GraphKeys.engineKey(key("name(abc, 1, true, $d)", "name",
                arg(GraphKey.Kind.STRING, "abc"), arg(GraphKey.Kind.INTEGER, "1"), arg(GraphKey.Kind.BOOLEAN, "true"),
                arg(GraphKey.Kind.VARIABLE, "d"))));
    }

    @Test
    void eachStatedKeyIsRenamedAndNothingElse() {
        GraphKey synonyms = key("synonyms(2023-10-15T00:00:00.000000000Z)", "synonyms",
                arg(GraphKey.Kind.DATE, "2023-10-15T00:00:00"));
        String json = "[{\"id\":2,\"note\":\"synonyms(2023-10-15T00:00:00.000000000Z)\",\"x\":\"a\\\"b\","
                + "\"synonyms(2023-10-15T00:00:00.000000000Z)\" : [{\"synonym\":\"GS-Mod-S1\"}]},"
                + " {\"id\":3,\"synonyms(2023-10-15T00:00:00.000000000Z)\":[]}]";
        assertEquals("[{\"id\":2,\"note\":\"synonyms(2023-10-15T00:00:00.000000000Z)\",\"x\":\"a\\\"b\","
                + "\"synonyms(2023-10-15T00:00:00+0000)\" : [{\"synonym\":\"GS-Mod-S1\"}]},"
                + " {\"id\":3,\"synonyms(2023-10-15T00:00:00+0000)\":[]}]", GraphKeys.engine(json, List.of(synonyms)));
    }

    @Test
    void noStatedKeyLeavesTheTextAsWritten() {
        String json = "[{\"id\" :  1.50, \"name\":\"x\"}]";
        assertEquals(json, GraphKeys.engine(json, List.of()));
        assertEquals(json, GraphKeys.engine(json, List.of(key("f(1)", "f", arg(GraphKey.Kind.INTEGER, "1")))));
    }

    @Test
    void twoKeysSpelledAlikeWrittenApartAreRefused() {
        assertThrows(com.legend.error.NotImplementedException.class, () -> GraphKeys.engine("[]", List.of(
                key("s(2023-10-15T00:00:00.000000000Z)", "s", arg(GraphKey.Kind.DATE, "2023-10-15T00:00:00")),
                key("s(2023-10-15T00:00:00.000000000Z)", "s", arg(GraphKey.Kind.DATE, "2023-10-15T00:00:00.000")))));
    }
}
