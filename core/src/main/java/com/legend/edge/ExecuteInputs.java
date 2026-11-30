// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * LEGEND-ENGINE'S EXECUTE INPUT, READ AT THE EDGE (B7 of the separation census, 2026-11-17, D's split by content: a
 * piece whose shape upstream's protocol defines is the edge's): an {@code ExecuteInput}'s {@code parameterValues}
 * bound to its lambda's parameters, for the pure/v1 routes ({@link PureV1Routes}, {@link HostAnswers}, the test-data
 * routes). Moved unchanged from the product's API kit ({@code server.LiteV1Api}).
 */
public final class ExecuteInputs {

    private ExecuteInputs() {
    }

    /**
     * {@code ExecuteInput.parameterValues} ({@code [{name, value}]}, each value a protocol value
     * specification -- a literal, a collection, an enum value, a call such as {@code today()})
     * bound to the lambda's parameters: each becomes {@code let name = value;} ahead of the
     * body, in the lambda's declared order, and the lambda takes no parameters. The database
     * still computes every value; this only rearranges the query's shape. As legend-engine
     * 4.145.0 answers (measured 2026-09-30): a parameter with no value is refused, named with
     * its type and multiplicity; a value for no parameter of the lambda is ignored.
     */
    public static Json.Obj boundParameters(Json.Obj function, @com.legend.base.Nullable Json.Arr values) {
        List<Json.Node> declared = function.has("parameters") ? function.getArr("parameters").items() : List.of();
        Map<String, Json.Node> byName = new LinkedHashMap<>();
        if (values != null) {
            for (Json.Node n : values.items()) {
                Json.Obj pv = (Json.Obj) n;
                byName.put(pv.getString("name"), pv.get("value"));
            }
        }
        if (declared.isEmpty() && byName.isEmpty()) {
            return function;
        }
        List<Json.Node> body = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        for (Json.Node p : declared) {
            String name = ((Json.Obj) p).getString("name");
            Json.Node value = byName.remove(name);
            if (value == null) {
                missing.add(name + ":" + signature((Json.Obj) p));
                continue;
            }
            LinkedHashMap<String, Json.Node> let = new LinkedHashMap<>();
            let.put("_type", Json.str("func"));
            let.put("function", Json.str("letFunction"));
            LinkedHashMap<String, Json.Node> letName = new LinkedHashMap<>();
            letName.put("_type", Json.str("string"));
            letName.put("value", Json.str(name));
            let.put("parameters", new Json.Arr(List.of(new Json.Obj(letName), value)));
            body.add(new Json.Obj(let));
        }
        if (!missing.isEmpty()) {
            throw new com.legend.error.MissingParameters(missing, null);
        }
        body.addAll(function.getArr("body").items());
        LinkedHashMap<String, Json.Node> out = new LinkedHashMap<>(function.fields());
        out.put("parameters", new Json.Arr(List.of()));
        out.put("body", new Json.Arr(body));
        return new Json.Obj(out);
    }

    /** A lambda parameter's {@code Type[m]}, as the engine's refusal spells it. */
    private static String signature(Json.Obj parameter) {
        Json.Obj raw = parameter.getObj("genericType").getObj("rawType");
        Json.Obj m = parameter.getObj("multiplicity");
        long lower = m.getLong("lowerBound");
        String mult = !m.has("upperBound") || m.get("upperBound") instanceof Json.Null
                ? (lower == 0 ? "*" : lower + "..*")
                : lower == m.getLong("upperBound") ? String.valueOf(lower) : lower + ".." + m.getLong("upperBound");
        return raw.getString("fullPath") + "[" + mult + "]";
    }

    /** The runtime of an upstream ExecuteInput (moved from server.LiteV1Api, J40 of the edge audit, 2026-11-18: its
     *  callers are the edge's pure/v1 routes and host answers): the request's own, else the one the query's {@code ->from}s bind -- every door's one rule
     *  ({@link com.legend.TypedQuery#runtime}: several refused by name; the checkpoint tenets audit's 1, 2026-11-10:
     *  until then this door kept the first from()'s and ran the rest on it). */
    public static String runtimeOf(Json.Obj request, com.legend.TypedQuery query) {
        String runtime = runtimeOrNone(request, query);
        if (runtime == null) {
            throw new IllegalArgumentException(
                    "no runtime: the request names none and the query has no ->from(runtime)");
        }
        return runtime;
    }

    /** {@link #runtimeOf}, or null where the request names no runtime and the query binds none: a storeless query,
     *  which the pure/v1 door runs on the storeless runtime ({@link #storeless}). */
    public static @com.legend.base.Nullable String runtimeOrNone(Json.Obj request, com.legend.TypedQuery query) {
        Json.Obj rt = request.getObjOr("runtime", null);
        if (rt != null && !rt.has("runtime")) {
            // a runtime written out in full (upstream's ExecuteInput.runtime: an engineRuntime, a legacyRuntime) is
            // refused by name, never dropped for the query's own ->from runtime (register S301, the user's ruling of
            // 2026-11-12: "It can also go to follow up"; until then this door read it as no runtime at all)
            throw new com.legend.error.NotImplementedException("a runtime written out in the request ("
                    + rt.getStringOr("_type", "?") + "): not planned; name a runtime (runtimePointer), register S301");
        }
        return query.runtime(rt != null ? rt.getString("runtime") : null);
    }

    /**
     * THE STORELESS RUNTIME the pure/v1 door gives a query that names none and reads no store (the user's ruling of
     * 2026-11-30: "for the |1+1 case can we not use the "platform" configured duckdb to do the same?"): a runtime that
     * binds model data alone -- an empty class's JSON, never read -- so the query executes on the PLATFORM's own
     * engine, the in-process DuckDB a model-data runtime runs on ({@code Compiler.executesOn}'s {@code Target.Platform},
     * register S27): a database filled with nothing and keyed by the model's stores alone, never the project's own
     * database its Data elements fill (the review of the rulings' build, 2026-11-30, S1). The DOOR chooses it: the
     * request's model is given these elements, and the query is planned on this runtime as on any other -- nothing in
     * the planner knows a door; the database computes the value, where legend-engine computes it in Java it generates
     * (S199). Its elements live in a package of the edge's own.
     */
    public static final String STORELESS_RUNTIME = "lite::edge::storeless::Runtime";

    /** The storeless runtime's elements in the model's grammar ({@link #STORELESS_RUNTIME}). */
    static final String STORELESS_ELEMENTS = """

            ###Pure
            Class lite::edge::storeless::Nothing
            {
            }

            ###Connection
            JsonModelConnection lite::edge::storeless::Connection
            {
              class: lite::edge::storeless::Nothing;
              url: 'data:application/json,[]';
            }

            ###Runtime
            Runtime lite::edge::storeless::Runtime
            {
              mappings: [];
              connections: [ ModelStore: [ data: lite::edge::storeless::Connection ] ];
            }
            """;

    /**
     * Whether {@code query} reads no store (the review of the rulings' build, 2026-11-30, S3): its typed statements
     * hold no table's accessor, no class's extent and no call of a user's function (whose body may read one) -- the one
     * kind of query the door gives the storeless runtime; any other query that names no runtime keeps
     * {@link #runtimeOf}'s refusal by name.
     */
    static boolean readsNoStore(com.legend.TypedQuery query) {
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> work = new java.util.ArrayDeque<>(query.body());
        while (!work.isEmpty()) {
            com.legend.compiler.spec.typed.TypedSpec n = work.poll();
            if (n instanceof com.legend.compiler.spec.typed.TypedTableReference
                    || n instanceof com.legend.compiler.spec.typed.TypedGetAll
                    || n instanceof com.legend.compiler.spec.typed.TypedUserCall) {
                return false;
            }
            work.addAll(n.children());
        }
        return true;
    }

    /** {@code model} with the storeless runtime's elements ({@link #STORELESS_RUNTIME}): a text's code with their text,
     *  a model's records with theirs, parsed by the one parse door. */
    static ModelInput storeless(ModelInput model) {
        return switch (model) {
            case ModelInput.Text t -> new ModelInput.Text(t.code() + "\n" + STORELESS_ELEMENTS);
            case ModelInput.Data d -> {
                List<com.legend.protocol.Protocol.Element> elements = new ArrayList<>(d.model().elements());
                elements.addAll(com.legend.door.Parse.engineRecords(STORELESS_ELEMENTS).elements());
                yield new ModelInput.Data(new com.legend.protocol.Protocol.PureModelContextData(elements,
                        d.model().serializer(), d.model().origin()));
            }
        };
    }
}
