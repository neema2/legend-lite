// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.JsonWalk;
import com.legend.edge.PrintTail;
import com.legend.edge.PureRelationText;
import com.legend.edge.PureRelationTextWriter;

import com.legend.base.Nullable;
import com.legend.json.Json;
import com.legend.testexecutionplan.Extension;
import com.legend.testexecutionplan.ExtensionCodec;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The JSON of the compatibility edge's records (docs/PLAN_AS_DATA_2026_11_07.md 2.7), registered for the test plan's
 * format through {@code META-INF/services}: each record an object tagged by its kind.
 */
public final class EdgeCodec implements ExtensionCodec {

    private static final String TAG = "_type";

    /** The tags of the edge's records, one spelling for the writer and the reader. */
    private enum Tag { effectTexts, refereeLoad, print, doorSqlText }

    @Override
    public @Nullable Map<String, Object> write(Extension e) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (e) {
            case EffectTexts t -> {
                o.put(TAG, Tag.effectTexts.name());
                List<Object> statements = new ArrayList<>(t.statements().size());
                for (EffectTexts.Statement s : t.statements()) {
                    Map<String, Object> so = new LinkedHashMap<>();
                    so.put("text", s.text());
                    so.put("query", s.query());
                    statements.add(so);
                }
                o.put("statements", statements);
            }
            case RefereeLoad r -> {
                o.put(TAG, Tag.refereeLoad.name());
                List<Object> steps = new ArrayList<>(r.steps().size());
                for (com.legend.executionplan.ExecutionPlan.LoadStep step : r.steps()) {
                    steps.add(com.legend.executionplan.PlanJson.loadStepJson(step));
                }
                o.put("steps", steps);
                // the bundle inline, sorted by digest: the edge's data, one blob of inserts per table
                o.put("content", new java.util.TreeMap<String, Object>(r.content()));
            }
            // (an engine-text assert's appeal and its comparison, the old arm's records: deleted with the arm and the
            // hold, the one-seam program's build 1, 2026-12-04)
            case SqlTextAtTheDoor.Judged d -> {
                // an SQL-text assert the door recognised, its record the door's (the one-seam program's build 1)
                o.put(TAG, Tag.doorSqlText.name());
                o.put("name", d.name());
                o.put("golden", d.golden());
                o.put("strip", d.strip());
                o.put("population", d.population());
                o.put("mappingFqn", d.mappingFqn());
                o.put("classFqn", d.classFqn());
                o.put("extentSubset", d.extentSubset());
                o.put("ordered", d.ordered());
                o.put("sortKeys", d.sortKeys() == null ? null : new ArrayList<Object>(d.sortKeys()));
                o.put("pageKeys", d.pageKeys() == null ? null : new ArrayList<Object>(d.pageKeys()));
                o.put("seed", d.seed() == null ? null : AppealJson.wAppealSeed(d.seed()));
                o.put("enums", AppealJson.wAppealEnums(d.enums()));
                o.put("spellings", d.spellings() == null ? null : new java.util.TreeMap<String, Object>(d.spellings()));
                if (d.planBindings() == null) {
                    o.put("planBindings", null);
                } else {
                    Map<String, Object> pb = new java.util.TreeMap<>();
                    d.planBindings().forEach((k, v) -> pb.put(k, new ArrayList<Object>(v)));
                    o.put("planBindings", pb);
                }
                o.put("contract", d.contract());
                List<Object> temps = new ArrayList<>();
                d.temps().forEach(t -> temps.add(AppealJson.wAppealTemp(t)));
                o.put("temps", temps);
            }
            case PrintedSides.Print p -> {
                // a print a door took off a test body's side (the print rule; its typed record since 2026-11-30)
                o.put(TAG, Tag.print.name());
                o.putAll(printJson(p));
            }
            default -> {
                return null;   // another codec's record
            }
        }
        return o;
    }

    /** A print's parts, each as written: its form, a row's parts, the tail's steps, a sort's ties. */
    private static Map<String, Object> printJson(PrintedSides.Print p) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("form", p.form().name());
        o.put("lines", p.lines());
        o.put("sorted", p.sorted());
        List<Object> row = new ArrayList<>();
        for (PureRelationText.RowPart part : p.row()) {
            Map<String, Object> po = new LinkedHashMap<>();
            switch (part) {
                case PureRelationText.RowPart.Literal l -> po.put("literal", l.text());
                case PureRelationText.RowPart.Cell c -> {
                    po.put("cell", c.column());
                    po.put("orTdsNull", c.orTdsNull());
                }
            }
            row.add(po);
        }
        o.put("row", row);
        o.put("rowsJoinedBy", p.rowsJoinedBy());
        PrintedSides.Ties ties = p.ties();
        if (ties == null) {
            o.put("ties", null);
        } else {
            Map<String, Object> to = new LinkedHashMap<>();
            to.put("keys", ties.keys());
            to.put("rows", ties.rows());
            to.put("text", ties.text());
            o.put("ties", to);
        }
        List<Object> tail = new ArrayList<>();
        for (PrintTail step : p.tail()) {
            Map<String, Object> so = new LinkedHashMap<>();
            switch (step) {
                case PrintTail.Replace r -> {
                    so.put("step", "replace");
                    so.put("target", r.target());
                    so.put("replacement", r.replacement());
                }
                case PrintTail.Trim t -> so.put("step", "trim");
                case PrintTail.Length l -> so.put("step", "length");
                case PrintTail.StartsWith w -> {
                    so.put("step", "startsWith");
                    so.put("prefix", w.prefix());
                }
                case PrintTail.EndsWith w -> {
                    so.put("step", "endsWith");
                    so.put("suffix", w.suffix());
                }
                case PrintTail.Contains c -> {
                    so.put("step", "contains");
                    so.put("part", c.part());
                }
                case PrintTail.IndexOf i -> {
                    so.put("step", "indexOf");
                    so.put("part", i.part());
                    so.put("from", i.from());
                }
                case PrintTail.Split sp -> {
                    so.put("step", "split");
                    so.put("token", sp.token());
                }
                case PrintTail.Joined j -> {
                    so.put("step", "joined");
                    so.put("before", j.before());
                    so.put("after", j.after());
                }
            }
            tail.add(so);
        }
        o.put("tail", tail);
        List<Object> walk = new ArrayList<>();
        for (JsonWalk.Step step : p.walk()) {
            Map<String, Object> so = new LinkedHashMap<>();
            switch (step) {
                case JsonWalk.Cast c -> {
                    so.put("step", "cast");
                    so.put("kind", c.kind().name());
                }
                case JsonWalk.Member m -> {
                    so.put("step", "member");
                    so.put("key", m.key());
                }
                case JsonWalk.Members m -> so.put("step", "members");
                case JsonWalk.Value v -> so.put("step", "value");
                case JsonWalk.Elements e -> so.put("step", "elements");
                case JsonWalk.Text t -> so.put("step", "text");
                case JsonWalk.ToOne t -> so.put("step", "toOne");
                case JsonWalk.Compact c -> so.put("step", "compact");
                case JsonWalk.Size z -> so.put("step", "size");
            }
            walk.add(so);
        }
        o.put("walk", walk);
        o.put("envelope", p.envelope() == null ? null : p.envelope().name());
        if (p.routed() == null) {
            o.put("routed", null);
        } else {
            // a routed query's print, all but its set (census C15, 2026-12-03)
            Map<String, Object> ro = new LinkedHashMap<>();
            ro.put("mainSet", p.routed().mainSet());
            ro.put("className", p.routed().className());
            ro.put("steps", p.routed().steps());
            o.put("routed", ro);
        }
        return o;
    }

    /** {@link #printJson} read back. */
    private static PrintedSides.Print readPrint(Json.Obj o) {
        List<PureRelationText.RowPart> row = new ArrayList<>();
        for (Json.Node n : o.getArr("row").items()) {
            Json.Obj po = (Json.Obj) n;
            row.add(po.getStringOr("literal", null) != null
                    ? new PureRelationText.RowPart.Literal(po.getString("literal"))
                    : new PureRelationText.RowPart.Cell(po.getString("cell"), po.getBool("orTdsNull")));
        }
        PrintedSides.Ties ties = null;
        if (o.get("ties") instanceof Json.Obj to) {
            List<String> keys = new ArrayList<>();
            for (Json.Node k : to.getArr("keys").items()) {
                keys.add(((Json.Str) k).value());
            }
            List<String> rows = null;
            if (to.get("rows") instanceof Json.Arr ra) {
                rows = new ArrayList<>();
                for (Json.Node r : ra.items()) {
                    rows.add(((Json.Str) r).value());
                }
            }
            ties = new PrintedSides.Ties(keys, rows, to.getStringOr("text", null));
        }
        List<PrintTail> tail = new ArrayList<>();
        for (Json.Node n : o.getArr("tail").items()) {
            Json.Obj so = (Json.Obj) n;
            tail.add(switch (so.getString("step")) {
                case "replace" -> new PrintTail.Replace(so.getString("target"), so.getString("replacement"));
                case "trim" -> new PrintTail.Trim();
                case "length" -> new PrintTail.Length();
                case "startsWith" -> new PrintTail.StartsWith(so.getString("prefix"));
                case "endsWith" -> new PrintTail.EndsWith(so.getString("suffix"));
                case "contains" -> new PrintTail.Contains(so.getString("part"));
                case "indexOf" -> new PrintTail.IndexOf(so.getString("part"),
                        so.get("from") instanceof Json.Num ? Long.valueOf(so.getLong("from")) : null);
                case "split" -> new PrintTail.Split(so.getString("token"));
                case "joined" -> new PrintTail.Joined(so.getString("before"), so.getString("after"));
                default -> throw new IllegalArgumentException("a print's step '" + so.getString("step")
                        + "' is none of the closed list");
            });
        }
        List<JsonWalk.Step> walk = new ArrayList<>();
        for (Json.Node n : o.getArr("walk").items()) {
            Json.Obj so = (Json.Obj) n;
            walk.add(switch (so.getString("step")) {
                case "cast" -> new JsonWalk.Cast(JsonWalk.Kind.valueOf(so.getString("kind")));
                case "member" -> new JsonWalk.Member(so.getString("key"));
                case "members" -> new JsonWalk.Members();
                case "value" -> new JsonWalk.Value();
                case "elements" -> new JsonWalk.Elements();
                case "text" -> new JsonWalk.Text();
                case "toOne" -> new JsonWalk.ToOne();
                case "compact" -> new JsonWalk.Compact();
                case "size" -> new JsonWalk.Size();
                default -> throw new IllegalArgumentException("a JSON walk's step '" + so.getString("step")
                        + "' is none of the closed list");
            });
        }
        com.legend.edge.AggAwareActivities.Routed routed = o.get("routed") instanceof Json.Obj ro
                ? new com.legend.edge.AggAwareActivities.Routed(ro.getString("mainSet"), ro.getString("className"),
                        ro.getString("steps"))
                : null;
        return new PrintedSides.Print(PureRelationTextWriter.Form.valueOf(o.getString("form")), o.getBool("lines"),
                o.getBool("sorted"), row, o.getStringOr("rowsJoinedBy", null), ties, tail, walk,
                o.getStringOr("envelope", null) == null ? null : JsonWalk.Envelope.valueOf(o.getString("envelope")),
                routed);
    }

    @Override
    public @Nullable Extension read(String tag, Json.Obj o) {
        Tag t = null;
        for (Tag each : Tag.values()) {
            if (each.name().equals(tag)) {
                t = each;
            }
        }
        if (t == null) {
            return null;   // another codec's tag
        }
        return switch (t) {
            case effectTexts -> {
                List<EffectTexts.Statement> statements = new ArrayList<>();
                for (Json.Node n : o.getArr("statements").items()) {
                    Json.Obj so = (Json.Obj) n;
                    statements.add(new EffectTexts.Statement(so.getString("text"), so.getBool("query")));
                }
                yield new EffectTexts(statements);
            }
            case refereeLoad -> {
                List<com.legend.executionplan.ExecutionPlan.LoadStep> steps = new ArrayList<>();
                for (Json.Node n : o.getArr("steps").items()) {
                    steps.add(com.legend.executionplan.PlanJson.loadStepOf((Json.Obj) n));
                }
                yield new RefereeLoad(steps, com.legend.executionplan.PlanJson.contentOf(o.getObj("content"),
                        "the referee's copy of a load"));
            }
            case print -> readPrint(o);
            case doorSqlText -> {
                List<Appeal.TempTable> temps = new ArrayList<>();
                for (Json.Node n : o.getArr("temps").items()) {
                    temps.add(AppealJson.rAppealTemp(element(n, "temps", Json.Obj.class)));
                }
                yield new SqlTextAtTheDoor.Judged(o.getString("name"), o.getStringOr("golden", null),
                        o.getBool("strip"), o.getBool("population"),
                        o.getStringOr("mappingFqn", null), o.getStringOr("classFqn", null), o.getBool("extentSubset"),
                        o.getBool("ordered"), keys(o, "sortKeys"), keys(o, "pageKeys"),
                        optional(o, "seed", Json.Obj.class) instanceof Json.Obj so ? AppealJson.rAppealSeed(so) : null,
                        AppealJson.rAppealEnums(o.getObj("enums")),
                        optional(o, "spellings", Json.Obj.class) instanceof Json.Obj sp ? strings(sp) : null,
                        optional(o, "planBindings", Json.Obj.class) instanceof Json.Obj pb ? lists(pb) : null,
                        o.getStringOr("contract", null), temps);
            }
        };
    }

    /** {@code o}'s field {@code key}, a list of key names, or none where it is null. */
    private static @com.legend.base.Nullable List<String> keys(Json.Obj o, String key) {
        Json.Arr ka = optional(o, key, Json.Arr.class);
        if (ka == null) {
            return null;
        }
        List<String> keys = new ArrayList<>();
        for (Json.Node k : ka.items()) {
            keys.add(element(k, key, Json.Str.class).value());
        }
        return keys;
    }

    /** {@code o}'s field {@code key} as a {@code kind}: none where it is null; a missing field, or a value of another
     *  kind, fails by name (the build's audit, 2026-12-04: a malformed field read as absent). */
    private static <T extends Json.Node> @com.legend.base.Nullable T optional(Json.Obj o, String key, Class<T> kind) {
        Json.Node n = o.get(key);
        if (n instanceof Json.Null) {
            return null;
        }
        if (!kind.isInstance(n)) {
            throw new IllegalArgumentException("the door's SQL-text record: field '" + key + "' is no "
                    + kind.getSimpleName() + ": " + n);
        }
        return kind.cast(n);
    }

    /** An element of the door's record's field {@code key} as a {@code kind}; another kind fails by name (the build's
     *  second audit, 2026-12-04: a bare cast threw a ClassCastException naming nothing). */
    private static <T extends Json.Node> T element(Json.Node n, String key, Class<T> kind) {
        if (!kind.isInstance(n)) {
            throw new IllegalArgumentException("the door's SQL-text record: an element of '" + key + "' is no "
                    + kind.getSimpleName() + ": " + n);
        }
        return kind.cast(n);
    }

    private static Map<String, String> strings(Json.Obj o) {
        Map<String, String> out = new java.util.TreeMap<>();
        for (Map.Entry<String, Json.Node> e : o.fields().entrySet()) {
            out.put(e.getKey(), element(e.getValue(), "spellings", Json.Str.class).value());
        }
        return out;
    }

    private static Map<String, List<String>> lists(Json.Obj o) {
        Map<String, List<String>> out = new java.util.TreeMap<>();
        for (Map.Entry<String, Json.Node> e : o.fields().entrySet()) {
            List<String> l = new ArrayList<>();
            for (Json.Node n : element(e.getValue(), "planBindings", Json.Arr.class).items()) {
                l.add(element(n, "planBindings", Json.Str.class).value());
            }
            out.put(e.getKey(), l);
        }
        return out;
    }
}
