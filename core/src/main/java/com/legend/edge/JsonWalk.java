// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;

import java.util.ArrayList;
import java.util.List;

/**
 * A TEST'S WALK OVER LEGEND-ENGINE'S RESULT JSON, APPLIED IN JAVA AT THE EDGE (the edition program's step 8, part B's
 * B8, 2026-11-30; docs/records/edition-homework/step8/B8-design-2026-11-30.md). legend-engine's tests read
 * {@code meta::legend::executeLegendQuery}'s JSON text with legend-pure's JSON functions: {@code parseJSON}, a cast to
 * a kind, a member by its key ({@code keyValuePairs->filter(kv | $kv.key.value == 'k')}), every member, a member's
 * value, an array's elements, a string's text, {@code toOne()} and {@code toCompactJSONString()}. The door
 * ({@code compat.UpstreamPrints}) takes such a walk off as a print, and this applies it, step by step, to the JSON the edge
 * writes from the query's typed rows ({@code compat.PrintedSides}): a closed list, each step with legend-pure's meaning,
 * READ in the pinned sources (2026-11-30), never recalled:
 *
 * <ul>
 *   <li><b>{@code parseJSON}</b> (legend-engine's {@code JsonParser.toPureJson}, json-simple 1.1.1 underneath, its
 *       bytecode read the same day): an object's members in the order a {@code java.util.HashMap} iterates them
 *       (json-simple's {@code JSONObject} is one); an integer token ({@code -?[0-9]+}) an Integer by
 *       {@code Long.valueOf}, any other number a Float by {@code Double.valueOf} ({@code createJsonNumber});</li>
 *   <li><b>{@code toCompactJSONString}</b> (json.pure:62-72): a Boolean's and a number's {@code toString} (an Integer's
 *       digits, a Float's legend-pure print, {@link PureValueText#pureFloat}), a string quoted with {@code escape}
 *       (json-simple's {@code JSONValue.escape}: {@code "}, {@code \}, {@code /} and the five named controls with a
 *       backslash, the other controls and U+007F-U+009F and U+2000-U+20FF as {@code \}{@code uXXXX} in upper case),
 *       {@code null}, an array's elements and an object's {@code key:value}s joined by commas in brackets;</li>
 *   <li>a step over many values is applied to each and the results are one list, as {@code .} and {@code map} are in
 *       Pure; {@code toOne()} and {@code size()} are of the whole list.</li>
 * </ul>
 *
 * A step the values do not allow -- a cast to another kind, {@code toOne()} of none or of many -- is legend-pure's
 * error, raised here by name.
 */
public final class JsonWalk {

    private JsonWalk() {
    }

    /** A JSON kind a cast names: {@code JSONObject}, {@code JSONArray}, {@code JSONString}. */
    public enum Kind { OBJECT, ARRAY, STRING }

    /** Which of legend-engine's result envelopes the walk reads: a relation's ({@code tdsBuilder}: the edge writes its
     *  {@code result} member from the query's rows, and the walk reads that member first) or a serialized root's (the
     *  json builder around the serialized text, whole). Or, since the executeValues spike (2026-12-02), {@code VALUES}:
     *  an executed serialize's values alone ({@code execute(...).values} of a query whose last statement is a
     *  serialize), as legend-engine's JsonBuilder writes them -- exactly one object bare, zero or several the array --
     *  printed whole, never walked. */
    public enum Envelope { TDS, JSON, VALUES }

    /** One step of a walk, in the program's order. */
    public sealed interface Step permits Cast, Member, Members, Value, Elements, Text, ToOne, Compact, Size {
    }

    /** {@code ->cast(@JSONObject)}, {@code @JSONArray} or {@code @JSONString}: each value must be of that kind. */
    public record Cast(Kind kind) implements Step {
        public Cast {
            java.util.Objects.requireNonNull(kind, "kind");
        }
    }

    /** {@code .keyValuePairs->filter(kv | $kv.key.value == 'key')}: an object's member of that key, a literal. */
    public record Member(String key) implements Step {
        public Member {
            java.util.Objects.requireNonNull(key, "key");
        }
    }

    /** {@code .keyValuePairs}: an object's members, in its order. */
    public record Members() implements Step {
    }

    /** A member's {@code .value}. */
    public record Value() implements Step {
    }

    /** {@code JSONArray.values}: an array's elements. */
    public record Elements() implements Step {
    }

    /** {@code JSONString.value}: a string's text. */
    public record Text() implements Step {
    }

    /** {@code ->toOne()}: the one value of the whole list. */
    public record ToOne() implements Step {
    }

    /** {@code ->toCompactJSONString()}: each element's compact JSON text. */
    public record Compact() implements Step {
    }

    /** {@code ->size()}: how many values the whole list holds, an Integer (part B's B8b, 2026-11-30: paginate's
     *  {@code resultObjectsCount}). */
    public record Size() implements Step {
    }

    /** How many values a walk answers: legend-pure's multiplicity of its last step's result. */
    public enum Answers { ONE, ZERO_OR_ONE, MANY }

    /** The multiplicity of {@code steps}' answer, from one parsed document: an object's members and an array's
     *  elements are many, an object's member by its key at most one, {@code toOne()} one; every other step keeps what
     *  it is applied to. */
    public static Answers answers(List<Step> steps) {
        Answers now = Answers.ONE;
        for (Step step : steps) {
            now = switch (step) {
                case Members m -> Answers.MANY;
                case Elements e -> Answers.MANY;
                case Member m -> now == Answers.MANY ? Answers.MANY : Answers.ZERO_OR_ONE;
                case ToOne t -> Answers.ONE;
                case Size z -> Answers.ONE;
                case Cast c -> now;
                case Value v -> now;
                case Text t -> now;
                case Compact c -> now;
            };
        }
        return now;
    }

    /** Whether {@code steps} ends in a text: a string's {@code value} or a compact JSON text. */
    public static boolean answersText(List<Step> steps) {
        return !steps.isEmpty() && (steps.get(steps.size() - 1) instanceof Text
                || steps.get(steps.size() - 1) instanceof Compact);
    }

    /** Whether {@code steps} ends in a count: {@code size()}, last, and only last. */
    public static boolean answersACount(List<Step> steps) {
        for (int i = 0; i < steps.size(); i++) {
            if (steps.get(i) instanceof Size && i < steps.size() - 1) {
                return false;
            }
        }
        return !steps.isEmpty() && steps.get(steps.size() - 1) instanceof Size;
    }

    /** The member of legend-engine's result JSON that holds a relation's columns and rows. */
    public static final String RESULT = "result";

    /** Whether {@code walk} reads the document's {@code result} member first: the edge writes that member alone
     *  ({@code compat.PrintedSides.engineResult}; legend-engine's {@code builder} and {@code activities} are B8b's).
     *  (compat.PrintedSides's until 2026-12-01, the merge of step 9 into part B: the door's lift reads it too
     *  ({@link PrintedRelations}), and the shipped edge reaches no class of the tests' harness.) */
    public static boolean readsTheResult(List<Step> walk) {
        return walk.size() >= 2 && walk.get(0).equals(new Cast(Kind.OBJECT))
                && walk.get(1).equals(new Member(RESULT));
    }

    /** A member of a parsed object: its key and its value. */
    private record KeyValue(String key, Json.Node value) {
    }

    /** {@code steps} applied to {@code written}, the JSON the edge wrote, read as legend-pure's {@code parseJSON}
     *  reads it: the texts the walk ends in, each a String, or the one Long its {@code size()} answers. */
    public static List<Object> applied(Json.Node written, List<Step> steps) {
        if (!answersText(steps) && !answersACount(steps)) {
            throw new IllegalStateException("a JSON walk the door took off ends in a text or a count: " + steps);
        }
        List<Object> values = List.of(parsed(written));
        for (Step step : steps) {
            values = applied(values, step);
        }
        return values;
    }

    private static List<Object> applied(List<Object> values, Step step) {
        if (step instanceof Size) {
            return List.of((long) values.size());
        }
        if (step instanceof ToOne) {
            if (values.size() != 1) {
                throw new com.legend.error.DataError("Cannot cast a collection of size " + values.size()
                        + " to multiplicity [1]");
            }
            return values;
        }
        List<Object> out = new ArrayList<>();
        for (Object v : values) {
            switch (step) {
                case Cast c -> out.add(cast(v, c.kind()));
                case Member m -> {
                    for (KeyValue kv : members(v)) {
                        if (kv.key().equals(m.key())) {
                            out.add(kv);
                        }
                    }
                }
                case Members m -> out.addAll(members(v));
                case Value x -> out.add(((KeyValue) v).value());
                case Elements e -> out.addAll(((Json.Arr) v).items());
                case Text t -> out.add(((Json.Str) v).value());
                case Compact c -> out.add(compact((Json.Node) v));
                case ToOne t -> throw new IllegalStateException("not reached");
                case Size z -> throw new IllegalStateException("not reached");
            }
        }
        return out;
    }

    /** {@code v} cast to {@code kind}: legend-pure's cast error where it is of another. */
    private static Object cast(Object v, Kind kind) {
        boolean is = switch (kind) {
            case OBJECT -> v instanceof Json.Obj;
            case ARRAY -> v instanceof Json.Arr;
            case STRING -> v instanceof Json.Str;
        };
        if (!is) {
            throw new com.legend.error.DataError("Cast exception: " + pureClass(v) + " cannot be cast to "
                    + switch (kind) {
                        case OBJECT -> "JSONObject";
                        case ARRAY -> "JSONArray";
                        case STRING -> "JSONString";
                    });
        }
        return v;
    }

    private static String pureClass(Object v) {
        return switch (v) {
            case Json.Obj o -> "JSONObject";
            case Json.Arr a -> "JSONArray";
            case Json.Str s -> "JSONString";
            case Json.Num n -> "JSONNumber";
            case Json.Bool b -> "JSONBoolean";
            case Json.Null n -> "JSONNull";
            case KeyValue kv -> "JSONKeyValue";
            default -> v.getClass().getSimpleName();
        };
    }

    private static List<KeyValue> members(Object v) {
        List<KeyValue> out = new ArrayList<>();
        ((Json.Obj) v).fields().forEach((k, x) -> out.add(new KeyValue(k, x)));
        return out;
    }

    /** {@code written} as legend-pure's {@code parseJSON} reads its text: each object's members in a HashMap's order,
     *  each number an Integer or a Float by its token. */
    static Json.Node parsed(Json.Node written) {
        return switch (written) {
            case Json.Obj o -> {
                // json-simple's JSONObject is a HashMap, filled in the document's order
                java.util.HashMap<String, Json.Node> hashed = new java.util.HashMap<>();
                o.fields().forEach((k, x) -> hashed.put(k, parsed(x)));
                java.util.LinkedHashMap<String, Json.Node> fields = new java.util.LinkedHashMap<>();
                hashed.forEach(fields::put);
                yield new Json.Obj(fields);
            }
            case Json.Arr a -> new Json.Arr(a.items().stream().map(JsonWalk::parsed).toList());
            case Json.Num n -> {
                String token = Json.toCompact(n);
                if (token.matches("-?[0-9]+")) {
                    try {
                        yield Json.Num.ofLong(Long.parseLong(token));
                    } catch (NumberFormatException e) {
                        throw new com.legend.error.DataError("Failed to parse input: the integer " + token
                                + " is past a long", e);
                    }
                }
                yield Json.Num.ofDouble(Double.parseDouble(token));
            }
            case Json.Str s -> s;
            case Json.Bool b -> b;
            case Json.Null x -> x;
        };
    }

    /** legend-pure's {@code toCompactJSONString} of a parsed element (json.pure:62-72). */
    static String compact(Json.Node e) {
        return switch (e) {
            case Json.Bool b -> Boolean.toString(b.value());
            case Json.Str s -> quoted(s.value());
            case Json.Num n -> n.isInteger() ? Long.toString(n.longValue()) : PureValueText.pureFloat(n.doubleValue());
            case Json.Null x -> "null";
            case Json.Arr a -> {
                List<String> items = new ArrayList<>(a.items().size());
                for (Json.Node x : a.items()) {
                    items.add(compact(x));
                }
                yield "[" + String.join(",", items) + "]";
            }
            case Json.Obj o -> {
                List<String> items = new ArrayList<>(o.fields().size());
                o.fields().forEach((k, x) -> items.add(quoted(k) + ":" + compact(x)));
                yield "{" + String.join(",", items) + "}";
            }
        };
    }

    /** {@code '"' + escape(s) + '"'}: legend-pure's {@code stringToJSON}, its {@code escape} json-simple's. */
    static String quoted(String s) {
        StringBuilder b = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\b' -> b.append("\\b");
                case '\f' -> b.append("\\f");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                case '/' -> b.append("\\/");
                default -> {
                    if (ch <= '\u001F' || (ch >= '\u007F' && ch <= '\u009F') || (ch >= '\u2000' && ch <= '\u20FF')) {
                        String hex = Integer.toHexString(ch).toUpperCase(java.util.Locale.ROOT);
                        b.append("\\u").append("0".repeat(4 - hex.length())).append(hex);
                    } else {
                        b.append(ch);
                    }
                }
            }
        }
        return b.append('"').toString();
    }
}
