// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.json.Json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * THE JSON OF AN SQL-TEXT ASSERT'S REPLAY FACTS ({@link Appeal}'s records), written and read by the edge's codec
 * ({@link EdgeCodec}) inside the door's record (census C2, 2026-11-17: moved from the plan's own codec; the appeal's
 * own record, its rows and reads and the old arm's text judgment, deleted with the arm and the hold, the one-seam
 * program's build 1, 2026-12-04).
 */
final class AppealJson {

    private AppealJson() {
    }

    private static <T> List<Object> list(List<T> values, Function<T, Object> each) {
        List<Object> out = new ArrayList<>(values.size());
        for (T v : values) {
            out.add(each.apply(v));
        }
        return out;
    }

    private static <T> Map<String, Object> map(Map<String, T> values, Function<T, Object> each) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, T> e : values.entrySet()) {
            out.put(e.getKey(), each.apply(e.getValue()));
        }
        return out;
    }

    private static <T> List<T> readList(Json.Node node, Function<Json.Node, T> each) {
        if (!(node instanceof Json.Arr a)) {
            throw new IllegalArgumentException("a test plan list is an array, not " + node);
        }
        List<T> out = new ArrayList<>(a.items().size());
        for (Json.Node n : a.items()) {
            out.add(each.apply(n));
        }
        return out;
    }

    private static <T> Map<String, T> readMap(Json.Node node, Function<Json.Node, T> each) {
        Map<String, T> out = new LinkedHashMap<>();
        for (Map.Entry<String, Json.Node> e : obj(node).fields().entrySet()) {
            out.put(e.getKey(), each.apply(e.getValue()));
        }
        return out;
    }

    private static Json.Obj obj(Json.Node node) {
        if (!(node instanceof Json.Obj o)) {
            throw new IllegalArgumentException("a test plan record is an object, not " + node);
        }
        return o;
    }

    private static String str(Json.Node node) {
        if (!(node instanceof Json.Str s)) {
            throw new IllegalArgumentException("a test plan text is a string, not " + node);
        }
        return s.value();
    }

    private static Json.Node field(Json.Obj o, String key, String record) {
        if (!o.has(key)) {
            throw new IllegalArgumentException(record + " read without its '" + key + "'");
        }
        return o.get(key);
    }

    static Map<String, Object> wAppealEnums(Appeal.Enums x) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("enums", list(x.enums(), e0 -> e0));
        o.put("decodes", map(x.decodes(), e0 -> map(e0, e1 -> e1)));
        o.put("properties", map(x.properties(), e0 -> e0));
        return o;
    }

    static Appeal.Enums rAppealEnums(Json.Obj o) {
        List<String> v_enums = readList(field(o, "enums", "Enums"), n0 -> str(n0));
        Map<String, Map<String, String>> v_decodes = readMap(field(o, "decodes", "Enums"),
                n0 -> readMap(n0, n1 -> str(n1)));
        Map<String, String> v_properties = readMap(field(o, "properties", "Enums"), n0 -> str(n0));
        return new Appeal.Enums(v_enums, v_decodes, v_properties);
    }

    static Map<String, Object> wAppealPropertyTypes(Appeal.PropertyTypes x) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("classes", map(x.classes(), e0 -> map(e0, e1 -> e1)));
        o.put("storedReads", list(x.storedReads(), e0 -> e0));
        return o;
    }

    static Appeal.PropertyTypes rAppealPropertyTypes(Json.Obj o) {
        return new Appeal.PropertyTypes(readMap(field(o, "classes", "PropertyTypes"), n0 -> readMap(n0, n1 -> str(n1))),
                readList(field(o, "storedReads", "PropertyTypes"), n0 -> str(n0)));
    }

    static Map<String, Object> wAppealTemp(Appeal.TempTable x) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("name", x.name());
        o.put("kind", x.kind());
        o.put("values", list(x.values(), e0 -> e0));
        return o;
    }

    static Appeal.TempTable rAppealTemp(Json.Obj o) {
        String v_name = str(field(o, "name", "TempTable"));
        String v_kind = str(field(o, "kind", "TempTable"));
        List<String> v_values = readList(field(o, "values", "TempTable"), n0 -> str(n0));
        return new Appeal.TempTable(v_name, v_kind, v_values);
    }

    static Map<String, Object> wAppealSeed(Appeal.InListSeed x) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("kind", x.kind());
        o.put("values", list(x.values(), e0 -> e0));
        o.put("zone", x.zone());
        return o;
    }

    static Appeal.InListSeed rAppealSeed(Json.Obj o) {
        String v_kind = str(field(o, "kind", "InListSeed"));
        List<String> v_values = readList(field(o, "values", "InListSeed"), n0 -> str(n0));
        return new Appeal.InListSeed(v_kind, v_values, o.getStringOr("zone", null));
    }
}
