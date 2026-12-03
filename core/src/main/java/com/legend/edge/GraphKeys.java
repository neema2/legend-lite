// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * LEGEND-ENGINE'S KEYS OF A GRAPH'S JSON (census C06 of the one-edition program, 2026-12-03; the user's ruling of that
 * day, plan of record item 35: "For graph I'm fine with presentation rewrite"). The product spells a key that carries
 * arguments with each argument's product text of its type ({@code synonyms(2023-10-15T00:00:00.000000000Z)}, register
 * S312) and the plan states every such key with the arguments it was spelled from ({@link ExecutionPlan.GraphKey}, a
 * column's fact). legend-engine writes the argument as its own Pure prints it ({@code synonyms(2023-10-15T00:00:00+0000)}:
 * a date-time's written text and {@code +0000}, a String quoted), so its door renames each such key in the JSON text
 * the database wrote, every other character as written (tenet 3 of the six: re-spelled, never re-computed). Until
 * 2026-12-03 the plan's style spelled the key in SQL ({@code PlanStyle.graphKeyDate}, {@code graphKeyString}).
 */
public final class GraphKeys {
    private GraphKeys() {
    }

    /** {@code key} as legend-engine spells it: its property and each argument in legend-engine's text. */
    public static String engineKey(ExecutionPlan.GraphKey key) {
        StringBuilder k = new StringBuilder(key.property()).append('(');
        for (int i = 0; i < key.arguments().size(); i++) {
            if (i > 0) {
                k.append(", ");
            }
            ExecutionPlan.GraphKey.Argument a = key.arguments().get(i);
            k.append(switch (a.kind()) {
                case BOOLEAN, INTEGER -> a.written();
                // a String quoted (phase D's D1.2)
                case STRING -> "'" + a.written() + "'";
                // a date as written, a date-time's written text with +0000 (D1.2)
                case DATE -> a.written() + (a.written().indexOf('T') >= 0 ? "+0000" : "");
                // a variable as the program named it
                case VARIABLE -> "$" + a.written();
            });
        }
        return k.append(')').toString();
    }

    /** {@code json}, a graph's JSON the database wrote, with each key {@code keys} states renamed to legend-engine's
     *  spelling; every other character as written. Two keys the product spelled alike that legend-engine spells apart
     *  (one date written to the second and again to the millisecond) are refused by name. */
    public static String engine(String json, List<ExecutionPlan.GraphKey> keys) {
        if (keys.isEmpty()) {
            return json;
        }
        Map<String, String> renamed = new HashMap<>();
        for (ExecutionPlan.GraphKey k : keys) {
            String engine = engineKey(k);
            String before = renamed.putIfAbsent(k.key(), engine);
            if (before != null && !before.equals(engine)) {
                throw new com.legend.error.NotImplementedException("a graph's key '" + k.key() + "' is legend-engine's '"
                        + before + "' and '" + engine + "': two keys the product spells alike, written apart");
            }
        }
        renamed.entrySet().removeIf(e -> e.getKey().equals(e.getValue()));
        if (renamed.isEmpty()) {
            return json;
        }
        StringBuilder out = new StringBuilder(json.length());
        int at = 0;
        int i = 0;
        while (i < json.length()) {
            if (json.charAt(i) != '"') {
                i++;
                continue;
            }
            int end = closingQuote(json, i);
            int after = end + 1;
            while (after < json.length() && Character.isWhitespace(json.charAt(after))) {
                after++;
            }
            if (after < json.length() && json.charAt(after) == ':') {
                // a member's name: renamed where the plan states it
                String name = ((com.legend.json.Json.Str) com.legend.json.Json.parse(json.substring(i, end + 1)))
                        .value();
                String engine = renamed.get(name);
                if (engine != null) {
                    out.append(json, at, i).append(com.legend.json.Json.toCompact(com.legend.json.Json.str(engine)));
                    at = end + 1;
                }
            }
            i = end + 1;
        }
        return out.append(json, at, json.length()).toString();
    }

    /** The position of the quote that closes the JSON string opened at {@code open} (an escaped quote is the
     *  string's). */
    private static int closingQuote(String json, int open) {
        int i = open + 1;
        while (i < json.length()) {
            char c = json.charAt(i);
            if (c == '\\') {
                i += 2;
                continue;
            }
            if (c == '"') {
                return i;
            }
            i++;
        }
        throw new IllegalStateException("a graph's JSON with a string that does not close: " + json);
    }
}
