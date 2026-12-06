// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testdoor.TestExecution;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.legend.PlannerSurfaceTest.Kind.AUTHORED_SQL;
import static com.legend.PlannerSurfaceTest.Kind.CALLBACK;
import static com.legend.PlannerSurfaceTest.Kind.MODEL;
import static com.legend.PlannerSurfaceTest.Kind.OUTPUT;
import static com.legend.PlannerSurfaceTest.Kind.SESSION;
import static com.legend.PlannerSurfaceTest.Kind.CATALOG_ROWS;
import static com.legend.PlannerSurfaceTest.Kind.DATA_REFERENCE;
import static com.legend.PlannerSurfaceTest.Kind.HANDLE;
import static com.legend.PlannerSurfaceTest.Kind.HOST_OPERATIONS;
import static com.legend.PlannerSurfaceTest.Kind.INTERNAL;
import static com.legend.PlannerSurfaceTest.Kind.LAMBDA;
import static com.legend.PlannerSurfaceTest.Kind.MESSAGE;
import static com.legend.PlannerSurfaceTest.Kind.MODEL_TEXT;
import static com.legend.PlannerSurfaceTest.Kind.NAME;
import static com.legend.PlannerSurfaceTest.Kind.OBJECT;
import static com.legend.PlannerSurfaceTest.Kind.OPTION;
import static com.legend.PlannerSurfaceTest.Kind.PLAN_DATA;
import static com.legend.PlannerSurfaceTest.Kind.REFUSED;
import static com.legend.PlannerSurfaceTest.Kind.REQUEST;
import static com.legend.PlannerSurfaceTest.Kind.ROUTE;
import static com.legend.PlannerSurfaceTest.Kind.ROUTE_BODY;
import static com.legend.PlannerSurfaceTest.Kind.RUN_ROWS;
import static com.legend.PlannerSurfaceTest.Kind.VALUE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CLOSED PLANNER SURFACE (the next PR's item 1, "separation made foolproof", 2026-11-13;
 * docs/TOTAL_WALL_START_HERE_2026_11_11.md §6.1): every door a host plans through -- the boundary's
 * ({@code planner.Boundary}), the tab's exports ({@code planner.TabExports}) and the native library's
 * ({@code com.legend.nativelib}) -- is listed here with each request field's declared {@link Kind}. A door that is not
 * listed, a field a door reads that no row declares, a declared field it no longer reads, and a field that can carry
 * SQL -- the playground's {@code authored.text} alone excepted -- each fail the build, by name.
 *
 * <p>The boundary's doors are read by reflection (its public statics); each request door's fields from its source:
 * the keys its {@code only(...)} admits and every key it reads (a {@code getX("k")}, a {@code has("k")}, a reader
 * {@code f(o, "k")}), in its own body and the boundary's private helpers it calls, transitively. The exports are read
 * from their sources: each {@code @JSExport} and {@code @CEntryPoint} delegates to the one listed door its row names,
 * or is a listed native service that plans nothing. {@link #theSurfaceRefusesAPlantedDoor} and
 * {@link #theSurfaceRefusesAPlantedExport} plant a violator of each kind and see it named.
 *
 * <p>The server ({@link #ROUTES}, {@link #SERVER_FIELDS}, {@link #HTTP_ROUTES}) and the root doors
 * ({@link #ROOT_DOORS}: every public method of {@code Compiler}, {@code TypedQuery}, {@code HeldModels},
 * {@code Execution} and {@code TestExecution}, by signature, a kind per parameter) are closed the same way, and so is
 * Python ({@link #PY_KINDS}: each planner kind a listed native export's, its fields its door's parameters; every native
 * name the package spells; {@link #BRIDGE_CALLS}: the hosted DataCube's calls, a statement's passing
 * {@code across_the_bridge}).
 */
@Tag("census")
class PlannerSurfaceTest {

    /** What a request field carries -- every kind a value the planner reads, never a statement it sends as written,
     *  but {@link #AUTHORED_SQL}. */
    enum Kind {
        /** A Pure model's text (or texts), compiled by the planner. */
        MODEL_TEXT,
        /** A Pure query -- text or the protocol's lambda JSON -- compiled by the planner. */
        LAMBDA,
        /** An identifier (a database type, a runtime, a schema, a table, a column, a view): spelled by the planner as a
         *  name, quoted, never as SQL. */
        NAME,
        /** Data the plan loads, by reference: a file by the name the host keeps it under, its digest, a URL, a held
         *  value's name -- resolved and delivered by exec. */
        DATA_REFERENCE,
        /** A database's own catalog answer (columns, types), read by the dialect's catalog reader into types; an
         *  unknown type is refused or excluded by name, never spliced. */
        CATALOG_ROWS,
        /** A plan the planner wrote, handed back to it (an answer's plan half). */
        PLAN_DATA,
        /** The rows a host's database answered, decoded by the plan's columns and written by the answer's writer. */
        RUN_ROWS,
        /** A value bound or read as data: a count, a range, a knob's values, an instant. */
        VALUE,
        /** One of a closed set of words or a flag, refused by name when unknown. */
        OPTION,
        /** A held model's handle. */
        HANDLE,
        /** A host's refusal message, written into an answer. */
        MESSAGE,
        /** A JSON object whose fields are declared beside it. */
        REQUEST,
        /** A nested object of a request, its fields declared beside it. */
        OBJECT,
        /** A listed pure/v1 route's path (the server's routes: the item's next commit). */
        ROUTE,
        /** A listed pure/v1 route's body ({@link #ROUTES}): upstream's own protocol, open by the reason
         *  {@link #UPSTREAM_PROTOCOL} names. */
        ROUTE_BODY,
        /** A host's named operations, each closed by its {@code op} ({@code HostOperationsJson}), their fields declared
         *  in {@link #HOST_OPERATION_FIELDS}. */
        HOST_OPERATIONS,
        /** A key the door reads of the planner's own intermediate JSON, never of the request. */
        INTERNAL,
        /** A key read only to refuse it by name. */
        REFUSED,
        /** A model already parsed or compiled (a root door's: {@code ModelContext}, {@code ParsedModel}, the protocol's
         *  model). */
        MODEL,
        /** A caller's function the door calls back with a planning-side value (a held model, a parser's warnings, a
         *  test's verdicts): never a statement. */
        CALLBACK,
        /** A run's database sessions, the caller's (a run door's). */
        SESSION,
        /** Where a run's answer is written: a format and a stream, data. */
        OUTPUT,
        /** A person's own statement: Studio's SQL playground, {@code authored.text}, alone. */
        AUTHORED_SQL
    }

    /** A door's parameter: its name (the registry's: no class file keeps one), its type, its kind. */
    record Param(String name, Class<?> type, Kind kind) {
    }

    /** A door: its parameters in order, and the fields of its request -- every key it admits or reads. */
    record Door(String name, List<Param> params, Map<String, Kind> fields) {
    }

    private static Param p(String name, Kind kind) {
        return new Param(name, String.class, kind);
    }

    private static Param handle() {
        return new Param("handle", int.class, HANDLE);
    }

    private static Door door(String name, Param... params) {
        return new Door(name, List.of(params), Map.of());
    }

    private static Door door(String name, Param request, Map<String, Kind> fields) {
        return new Door(name, List.of(request), new TreeMap<>(fields));
    }

    private static Map<String, Kind> fields(Object... nameKind) {
        Map<String, Kind> out = new LinkedHashMap<>();
        for (int i = 0; i < nameKind.length; i += 2) {
            out.put((String) nameKind[i], (Kind) nameKind[i + 1]);
        }
        return out;
    }

    /** A table's catalog as a request carries it: the box's tables and the target, each its columns' catalog rows. */
    private static final Object[] CATALOG = {"columns", CATALOG_ROWS, "dataType", CATALOG_ROWS, "logicalType",
            CATALOG_ROWS, "notNull", CATALOG_ROWS, "precision", CATALOG_ROWS, "scale", CATALOG_ROWS, "name", NAME,
            "table", NAME, "schema", NAME, "convertible", OPTION};

    private static Object[] with(Object[] base, Object... more) {
        Object[] out = Arrays.copyOf(base, base.length + more.length);
        System.arraycopy(more, 0, out, base.length, more.length);
        return out;
    }

    /** THE BOUNDARY'S DOORS, each listed with its fields' kinds (2026-11-13). */
    static final Map<String, Door> BOUNDARY = listed(
            // lite's API v1, the browser binding (docs/records/lite-api-v1-2026-11-17.md §2, the user's go of
            // 2026-11-17; the HOST/DataCube stream, step 2c): each operation's request JSON through the one road
            // (LiteV1Api.operate, whose closures the server's rows read: LITE_ROUTES), the held forms over a handle
            // (§7a). Until then planSql, plan, relationType, planJson, planHeld, planJsonHeld, executionPlanJsonHeld,
            // relationTypeJsonHeld, relationTypeHeld and refusal (legend-engine's envelope, the edge's
            // EngineEnvelope.refused); pureV1 and execute's halves are the edge's EdgeBoundary since F's A1
            // (2026-11-17), their rows stale here until this step
            // the edge's doors (EDGE_DOORS: in com.legend.edge.wasm.EdgeBoundary since A1 and E-P5, 2026-11-17), listed so
            // the hosts' exports that reach them stay checked
            door("pureV1", p("path", ROUTE), p("rawQuery", OPTION), p("body", ROUTE_BODY)),
            door("executePlan", p("body", ROUTE_BODY), p("modelsJson", MODEL_TEXT)),
            door("executeJsonPlan", p("body", ROUTE_BODY), p("modelsJson", MODEL_TEXT)),
            door("executeJsonAnswer", p("plan", PLAN_DATA), p("rows", RUN_ROWS)),
            door("executeArrowAnswer", p("plan", PLAN_DATA), p("rows", RUN_ROWS)),
            // legend-engine's refusal envelope for a host's failed call, the edge's (EdgeBoundary.refused; the TS host,
            // 2026-11-17: Python's native edge half calls it)
            door("refused", p("message", MESSAGE)),
            door("holdModel", p("model", MODEL_TEXT)),
            // a request's model text compiled once by this host's held models, for the edge's routes (EdgeBoundary; F's
            // A1, 2026-11-17): unlisted until step 2c, which found it so
            new Door("withModelText", List.of(p("text", MODEL_TEXT),
                    new Param("use", java.util.function.Function.class, CALLBACK)), Map.of()),
            // merged main 3a217086a (#81), 2026-11-14: a model held over a library (both Pure text, compiled by the planner)
            door("holdModelOver", p("model", MODEL_TEXT), p("library", MODEL_TEXT)),
            door("releaseModel", handle()),
            new Door("queryPlanHeld", List.of(handle(), p("request", REQUEST)),
                    new TreeMap<>(fields("query", LAMBDA, "runtime", NAME))),
            new Door("queryTypeHeld", List.of(handle(), p("request", REQUEST)), new TreeMap<>(fields("query", LAMBDA))),
            // each operation's request closed by the one road's read(body, ...), the server's own: LITE_ROUTES' rows
            door("modelCheck", p("request", REQUEST)),
            door("modelElements", p("request", REQUEST)),
            door("queryParse", p("request", REQUEST)),
            door("queryPrint", p("request", REQUEST)),
            door("queryType", p("request", REQUEST)),
            door("queryPlan", p("request", REQUEST)),
            door("modelCreateClass", p("request", REQUEST)),
            door("modelCreateAssociation", p("request", REQUEST)),
            door("modelCreateDataSpace", p("request", REQUEST)),
            door("tsItem", p("request", REQUEST)),
            door("tsStatement", p("request", REQUEST)),
            door("refusalKinds"),
            // a host's file read into its database: the file by the name the host keeps it under, its digest
            door("fileLoad", p("request", REQUEST), fields("databaseType", NAME, "file", OBJECT, "name",
                    DATA_REFERENCE, "digest", DATA_REFERENCE, "size", VALUE, "format", OPTION, "into", OBJECT,
                    "table", NAME, "model", MODEL_TEXT, "database", NAME, "schema", NAME)),
            // a remote file mounted: names and fields only, an address with no token
            door("remoteMount", p("request", REQUEST), fields("databaseType", NAME, "view", NAME, "location", OBJECT,
                    "url", DATA_REFERENCE, "bearer", DATA_REFERENCE, "shown", DATA_REFERENCE, "format", OPTION,
                    "credentials", OBJECT, "name", DATA_REFERENCE, "fields", NAME)),
            door("snapStream", p("request", REQUEST), fields("databaseType", NAME, "plane", NAME, "model", MODEL_TEXT,
                    "runtime", NAME, "lambda", LAMBDA, "schema", NAME, "table", NAME)),
            door("snapCopy", p("request", REQUEST), fields("databaseType", NAME, "model", MODEL_TEXT, "runtime", NAME,
                    "lambda", LAMBDA, "schema", NAME, "table", NAME)),
            // a table Output: the box's tables and the target as their catalogs answer them; model, runtime, source
            // and body read back from the planner's own model of them
            door("outputPlan", p("request", REQUEST), fields(with(CATALOG, "databaseType", NAME, "tables",
                    CATALOG_ROWS, "target", CATALOG_ROWS, "output", OBJECT, "mode", OPTION, "keys", NAME, "rows",
                    LAMBDA, "pkg", NAME, "connection", NAME, "model", INTERNAL, "runtime", INTERNAL, "source",
                    INTERNAL, "body", INTERNAL))),
            // THE PLAYGROUND: a person's own statement, carried as written (Authored)
            door("authored", p("request", REQUEST), fields("databaseType", NAME, "text", AUTHORED_SQL)),
            door("synthesize", p("request", REQUEST), fields("databaseType", NAME, "model", MODEL_TEXT, "database",
                    NAME, "schema", NAME, "table", NAME, "count", VALUE, "columns", OBJECT, "values", VALUE, "range",
                    VALUE, "scale", VALUE)),
            door("frameLoad", p("request", REQUEST), fields("databaseType", NAME, "held", DATA_REFERENCE, "as", NAME,
                    "live", OPTION, "schema", NAME, "relation", NAME)),
            door("databaseFromCatalog", p("catalogJson", REQUEST), fields(with(CATALOG, "databaseType", NAME, "path",
                    DATA_REFERENCE, "body", INTERNAL))),
            door("tableModel", p("tableJson", REQUEST), fields(with(CATALOG, "databaseType", NAME, "tables",
                    CATALOG_ROWS, "pkg", NAME, "connection", NAME, "body", INTERNAL))),
            door("catalogColumnsSql", p("schema", NAME), p("table", NAME)),
            door("sessionSetup", p("databaseType", NAME)),
            door("hostOperations", p("databaseType", NAME), p("operationsJson", HOST_OPERATIONS)),
            door("projectData", p("model", MODEL_TEXT), p("databaseType", NAME)),
            door("warmModel", p("model", MODEL_TEXT)),
            door("touchPrelude"),
            door("touchSystemMetamodel"),
            door("hashBootSource"),
            door("resolveBootLayer"),
            door("zoneProbe", p("utcIso", VALUE), p("zone", NAME)));

    /** The doors the edge's boundary holds, not the planner's: moved from planner.Boundary to
     *  com.legend.edge.wasm.EdgeBoundary with A1 and E-P5 (2026-11-17; the drift found when this test first ran in a
     *  target, //core:census_edge, on d-int6). Their rows stay in {@link #BOUNDARY}, each a public static of the edge's
     *  boundary source, so the tab's, the native library's and Python's exports that reach them are still checked. */
    // 2026-11-17 (the TS host, merging d-stage into the host train): refused, legend-engine's refusal envelope for a host's
    // failed call (EdgeBoundary.refused, which Python's native edge half calls)
    static final Set<String> EDGE_DOORS = Set.of("pureV1", "executePlan", "executeJsonPlan", "executeJsonAnswer",
            "executeArrowAnswer", "refused");

    private static final String EDGE_BOUNDARY_SOURCE = "wasm/src/edge/java/com/legend/edge/wasm/EdgeBoundary.java";

    /** {@code text} with its balanced {@code open}...{@code close} groups left out (generics' arguments,
     *  annotations' values), string literals read as text. */
    private static String withoutGroups(String text, char open, char close) {
        StringBuilder out = new StringBuilder();
        int depth = 0;
        boolean string = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (string) {
                if (c == '\\') {
                    i++;
                } else if (c == '"') {
                    string = false;
                }
            } else if (c == '"') {
                string = true;
            } else if (c == open) {
                depth++;
            } else if (c == close) {
                depth--;
            } else if (depth == 0) {
                out.append(c);
            }
        }
        return out.toString();
    }

    /** {@code params} split at its top-level commas (none inside a generic's {@code <...>} or an annotation's
     *  {@code (...)}). */
    private static List<String> topLevel(String params) {
        List<String> out = new ArrayList<>();
        int depth = 0;
        int from = 0;
        for (int i = 0; i < params.length(); i++) {
            char c = params.charAt(i);
            if (c == '<' || c == '(') {
                depth++;
            } else if (c == '>' || c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                out.add(params.substring(from, i));
                from = i + 1;
            }
        }
        out.add(params.substring(from));
        return out;
    }

    /** A run of modifiers and annotations, in any order (a door is a run holding both public and static). */
    private static final Pattern MODIFIERS = Pattern.compile("(?:\\b(?:public|protected|private|static|final|synchronized"
            + "|native|strictfp|abstract|default|sealed|non-sealed)\\b\\s*|@[\\w.]+(?:\\s*\\([^()]*\\))?\\s*)+");

    /** {@code source} read lexically once: its comments, and the contents of its strings, text blocks and characters,
     *  blanked (each kept character a space, each line break kept), so neither a comment nor a string can hide or fake a
     *  declaration (the review of 260fdb147f, 2026-11-17: a "/*" inside a string swallowed code to the next comment). */
    static String blanked(String source) {
        StringBuilder out = new StringBuilder(source.length());
        int i = 0;
        while (i < source.length()) {
            char c = source.charAt(i);
            if (source.startsWith("//", i)) {
                while (i < source.length() && source.charAt(i) != '\n') {
                    out.append(' ');
                    i++;
                }
            } else if (source.startsWith("/*", i)) {
                int end = source.indexOf("*/", i + 2);
                end = end < 0 ? source.length() : end + 2;
                for (; i < end; i++) {
                    out.append(source.charAt(i) == '\n' ? '\n' : ' ');
                }
            } else if (source.startsWith("\"\"\"", i)) {
                // the block ends at the first """ no backslash escapes (the third review, 2026-11-17, S8: a \""" inside
                // the block ended it early, and the next """ swallowed code to the one after)
                int end = source.length();
                for (int j = i + 3; j < source.length(); j++) {
                    if (source.charAt(j) == '\\') {
                        j++;
                    } else if (source.startsWith("\"\"\"", j)) {
                        end = j + 3;
                        break;
                    }
                }
                out.append("\"\"\"");
                for (i += 3; i < end - 3; i++) {
                    out.append(source.charAt(i) == '\n' ? '\n' : ' ');
                }
                out.append("\"\"\"");
                i = end;
            } else if (c == '"' || c == '\'') {
                out.append(c);
                i++;
                while (i < source.length() && source.charAt(i) != c && source.charAt(i) != '\n') {
                    if (source.charAt(i) == '\\' && i + 1 < source.length()) {
                        out.append(' ');
                        i++;
                    }
                    out.append(' ');
                    i++;
                }
                if (i < source.length() && source.charAt(i) == c) {
                    out.append(c);
                    i++;
                }
            } else {
                out.append(c);
                i++;
            }
        }
        return out.toString();
    }

    /** {@code source} (already {@link #blanked}) with each annotation's arguments blanked, its balanced parentheses
     *  kept as {@code ()} and every character between them a space (each line break kept), however deep they nest (the
     *  third review, 2026-11-17, S9: {@code @Ann(x = @B(1))} split the modifier run, and a door went unread). */
    static String annotationArgumentsBlanked(String source) {
        StringBuilder out = new StringBuilder(source);
        Matcher at = Pattern.compile("@\\s*[\\w.]+\\s*\\(").matcher(source);
        int from = 0;
        while (at.find(from)) {
            int open = at.end() - 1;
            int depth = 0;
            int close = source.length() - 1;
            for (int i = open; i < source.length(); i++) {
                char c = source.charAt(i);
                if (c == '(') {
                    depth++;
                } else if (c == ')' && --depth == 0) {
                    close = i;
                    break;
                }
            }
            for (int i = open + 1; i < close; i++) {
                if (out.charAt(i) != '\n') {
                    out.setCharAt(i, ' ');
                }
            }
            from = close + 1;
            if (from >= source.length()) {
                break;
            }
        }
        return out.toString();
    }

    private static final Pattern NESTED_TYPE = Pattern.compile(
            "\\s*((final|abstract|sealed|non-sealed|strictfp)\\s+)*(class|record|interface|enum)\\s+\\w+[\\s\\S]*");

    private static final Pattern FIELD = Pattern.compile("\\s*(final\\s+)?[\\w.\\[\\]]+\\s+\\w+\\s*");

    private static final Pattern PARAM = Pattern.compile("(\\w+(?:\\.\\w+)*(?:\\[\\])*)(\\.\\.\\.)?\\s+\\w+");

    /** The edge boundary's public static methods in {@code edgeSource} (comments left out), each its parameters'
     *  simple types (a generic's arguments dropped, varargs as an array, annotations and {@code final} left out); a
     *  public static the check cannot read as a method, a field or a nested type is put to {@code unread}. */
    static Map<String, List<List<String>>> edgeDoorMethods(String edgeSource, List<String> unread) {
        // a unicode escape is read by javac before anything else (a line break, a quote): the check does not read one,
        // so it fails by name (the review of 5911e970e1, 2026-11-17)
        if (edgeSource.contains("\\u")) {
            unread.add("a unicode escape (\\u), which javac reads first and this check does not");
        }
        // an annotation's name spelled with blanks or a comment around "@" or its dots ("@ Deprecated",
        // "@/*c*/Deprecated", "@java.lang .Deprecated"), read as written tight (the same review: the run of modifiers
        // read only "@name")
        String tight = blanked(edgeSource).replaceAll("@\\s+", "@");
        // every spaced dot of an annotation's name, one per pass (the review of 11de9ae229, 2026-11-18: a single pass
        // tightened only the first, "@java .lang .Deprecated")
        for (String prev = null; !tight.equals(prev); ) {
            prev = tight;
            tight = tight.replaceAll("(@[\\w.]*\\w)\\s*\\.\\s*(?=\\w)", "$1.");
        }
        String source = annotationArgumentsBlanked(tight);
        Map<String, List<List<String>>> out = new TreeMap<>();
        Matcher m = MODIFIERS.matcher(source);
        while (m.find()) {
            List<String> words = List.of(m.group().replaceAll("@[\\w.]+(\\s*\\([^()]*\\))?", " ").trim().split("\\s+"));
            if (!words.contains("public") || !words.contains("static")) {
                continue;
            }
            String rest = source.substring(m.end());
            int head = rest.length();
            int nesting = 0;
            boolean string = false;
            for (int i = 0; i < rest.length() && head == rest.length(); i++) {
                char c = rest.charAt(i);
                if (string) {
                    if (c == '\\') {
                        i++;
                    } else if (c == '"') {
                        string = false;
                    }
                } else if (c == '"') {
                    string = true;
                } else if (c == '(') {
                    nesting++;
                } else if (c == ')') {
                    nesting--;
                } else if (nesting == 0 && (c == '{' || c == ';' || c == '=')) {
                    head = i;
                }
            }
            String declaration = rest.substring(0, head);
            int open = declaration.indexOf('(');
            String snippet = declaration.strip().replaceAll("\\s+", " ");
            if (open < 0) {
                String bare = withoutGroups(declaration, '<', '>');
                if (!NESTED_TYPE.matcher(bare).matches() && !FIELD.matcher(bare).matches()) {
                    unread.add(snippet);
                }
                continue;
            }
            int close = -1;
            int depth = 0;
            for (int i = open; i < declaration.length() && close < 0; i++) {
                if (declaration.charAt(i) == '(') {
                    depth++;
                } else if (declaration.charAt(i) == ')' && --depth == 0) {
                    close = i;
                }
            }
            Matcher name = Pattern.compile("(\\w+)\\s*$").matcher(declaration.substring(0, open));
            if (close < 0 || !name.find()) {
                unread.add(snippet);
                continue;
            }
            List<String> types = new ArrayList<>();
            boolean read = true;
            for (String param : topLevel(declaration.substring(open + 1, close))) {
                String p = withoutGroups(withoutGroups(param, '<', '>'), '(', ')')
                        .replaceAll("@[\\w.]+", " ").replaceAll("\\bfinal\\b", " ").strip().replaceAll("\\s+", " ");
                if (p.isEmpty() && types.isEmpty() && param.isBlank()) {
                    continue;
                }
                Matcher t = PARAM.matcher(p);
                if (!t.matches()) {
                    read = false;
                    break;
                }
                String type = t.group(1).substring(t.group(1).lastIndexOf('.') + 1);
                types.add(t.group(2) != null ? type + "[]" : type);
            }
            if (!read) {
                unread.add(snippet);
                continue;
            }
            out.computeIfAbsent(name.group(1), k -> new ArrayList<>()).add(types);
        }
        return out;
    }

    /** What is wrong with the edge's doors in {@code edgeSource} (the edge's boundary, read as text: no product target
     *  carries its class): a public static no {@link #EDGE_DOORS} entry names, an entry it does not declare or
     *  {@code boundary} does not list, a door declared twice, a door whose parameters' types differ from its row (the
     *  review of 589168a9b3, 2026-11-17), and a public static the check cannot read (the re-review of 60aa31029b:
     *  read, never skipped). */
    static List<String> edgeDoorViolations(String edgeSource, Map<String, Door> boundary) {
        List<String> out = new ArrayList<>();
        List<String> unread = new ArrayList<>();
        Map<String, List<List<String>>> declared = edgeDoorMethods(edgeSource, unread);
        unread.forEach(u -> out.add("an edge boundary public static the check does not read: " + u));
        declared.keySet().stream().filter(n -> !EDGE_DOORS.contains(n))
                .forEach(n -> out.add("an edge boundary door no EDGE_DOORS entry names: " + n));
        for (String name : new TreeSet<>(EDGE_DOORS)) {
            if (!declared.containsKey(name)) {
                out.add("an edge door the edge's boundary no longer has: " + name);
            } else if (declared.get(name).size() != 1) {
                out.add("an edge door declared more than once (its row names one): " + name);
            } else if (!boundary.containsKey(name)) {
                out.add("an edge door no row lists: " + name);
            } else if (!declared.get(name).get(0).equals(boundary.get(name).params().stream()
                    .map(p -> p.type().getSimpleName()).toList())) {
                out.add("an edge door's parameters differ from its row: " + name + " " + declared.get(name).get(0));
            }
        }
        return out;
    }

    /** Planted: an edge door whose parameters changed, a public static no entry names, an entry the source lost, an
     *  overloaded door and a public static the check cannot read are each named; a generic's comma, an annotation, a
     *  {@code final}, a multi-line parameter list, a field, a nested type and a commented-out door are read as what
     *  they are; varargs read as an array; the real source is clean. */
    @Test
    void theEdgeDoorsAreChecked() {
        String planted = "class EdgeBoundary {\n"
                + "    public static final String ROUTE = \"/api/pure/v1\";\n"
                + "    public static final class Holder { }\n"
                + "    // public static Answer commentedOut(String x) {}\n"
                + "    /** public static Answer inJavadoc(String x) */\n"
                + "    public static Answer pureV1(String path, String rawQuery, String body) {}\n"
                + "    public static Answer executePlan(String body) {}\n"
                + "    public static Answer executeJsonPlan(String body, String modelsJson) {}\n"
                + "    public static Answer executeJsonPlan(String body) {}\n"
                + "    public static Answer runSqlHere(String sql) {}\n"
                + "    public static Answer runHeaders(java.util.Map<String, String> headers, String... parts) {}\n"
                // the review of 260fdb147f: modifiers in another order, and a "/*" or "//" inside a string, hide no door
                + "    static public Answer orderSwapped(String s) {}\n"
                + "    public final @Deprecated static Answer finalStatic(String s) {}\n"
                + "    public static final String GLOB = \"/api/*\", URL = \"http://x\";\n"
                + "    public static Answer afterGlob(String s) {}\n"
                // the third review (2026-11-17): a text block holding an escaped \""" (S8) and an annotation whose
                // arguments nest parentheses (S9) hide no door
                + "    static final String T = \"\"\"\n        a \\\"\"\" b\n        \"\"\";\n"
                + "    public static Answer afterBlock(String s) {}\n"
                + "    static final String U = \"\"\"\n        x\n        \"\"\";\n"
                + "    public @Ann(x = @B(1), y = {@C(\"(\")}) static Answer nestedAnnotation(String s) {}\n"
                // the review of 5911e970e1 (2026-11-17): an annotation's name spelled with blanks or a comment
                + "    public @ Deprecated static Answer spacedAt(String s) {}\n"
                + "    public @/*c*/Deprecated static Answer commentedAt(String s) {}\n"
                + "    public @java.lang .Deprecated static Answer spacedDot(String s) {}\n"
                + "    public @ java . lang . Deprecated static Answer twoDots(String s) {}\n"
                + "    /** a doc */\n"
                + "    public static Answer broken(String a\n}\n";
        assertEquals(List.of("an edge boundary public static the check does not read: Answer broken(String a }",
                "an edge boundary door no EDGE_DOORS entry names: afterBlock",
                "an edge boundary door no EDGE_DOORS entry names: afterGlob",
                "an edge boundary door no EDGE_DOORS entry names: commentedAt",
                "an edge boundary door no EDGE_DOORS entry names: finalStatic",
                "an edge boundary door no EDGE_DOORS entry names: nestedAnnotation",
                "an edge boundary door no EDGE_DOORS entry names: orderSwapped",
                "an edge boundary door no EDGE_DOORS entry names: runHeaders",
                "an edge boundary door no EDGE_DOORS entry names: runSqlHere",
                "an edge boundary door no EDGE_DOORS entry names: spacedAt",
                "an edge boundary door no EDGE_DOORS entry names: spacedDot",
                "an edge boundary door no EDGE_DOORS entry names: twoDots",
                "an edge door the edge's boundary no longer has: executeArrowAnswer",
                "an edge door the edge's boundary no longer has: executeJsonAnswer",
                "an edge door declared more than once (its row names one): executeJsonPlan",
                "an edge door's parameters differ from its row: executePlan [String]",
                // 2026-11-17 (the TS host, merging d-stage into the host train): refused, an EDGE_DOORS entry the
                // planted boundary does not declare
                "an edge door the edge's boundary no longer has: refused"),
                edgeDoorViolations(planted, BOUNDARY));
        List<String> unread = new ArrayList<>();
        assertEquals(Map.of("runHeaders", List.of(List.of("Map", "String[]")), "executeJsonAnswer",
                List.of(List.of("String", "String"))), edgeDoorMethods("class E {\n"
                + "    public static Answer runHeaders(java.util.Map<String, String> headers, String... parts) {}\n"
                + "    public static Answer executeJsonAnswer(\n            @Deprecated(since = \"1, 2\") final String plan,\n"
                + "            final String rows) {}\n}\n", unread));
        assertEquals(List.of(), unread);
        List<String> escaped = new ArrayList<>();
        edgeDoorMethods("class E {\n    // x \\u000a public static Answer hidden(String s) {}\n}\n", escaped);
        assertEquals(List.of("a unicode escape (\\u), which javac reads first and this check does not"), escaped,
                "a unicode escape fails the read by name");
        assertEquals(List.of(), edgeDoorViolations(read(EDGE_BOUNDARY_SOURCE), BOUNDARY));
    }

    /** THE EDGE'S DOORS ({@code com.legend.edge.wasm.EdgeBoundary}, F's census line A1, 2026-11-17: legend-engine's
     *  pure/v1 API and execute's halves left planner.Boundary for the edge), each with its fields' kinds -- the rows that
     *  stood in {@link #BOUNDARY} until the HOST/DataCube stream's step 2c (2026-11-17), where they had gone stale. */
    static final Map<String, Door> EDGE_BOUNDARY = listed(
            door("pureV1", p("path", ROUTE), p("rawQuery", OPTION), p("body", ROUTE_BODY)),
            door("executePlan", p("body", ROUTE_BODY), p("modelsJson", MODEL_TEXT)),
            door("executeJsonPlan", p("body", ROUTE_BODY), p("modelsJson", MODEL_TEXT)),
            door("executeJsonAnswer", p("plan", PLAN_DATA), p("rows", RUN_ROWS)),
            door("executeArrowAnswer", p("plan", PLAN_DATA), p("rows", RUN_ROWS)),
            // a host's refusal in legend-engine's envelope (EngineEnvelope.refused): planner.Boundary's refusal went
            // to the edge with 2c, its native entry with it (the edge program's H5, 2026-11-17)
            door("refused", p("message", MESSAGE)));

    /** THE ENGINE MODULE'S EXPORTS: each the one edge door it delegates to ({@link #EDGE_BOUNDARY}; step 2c,
     *  2026-11-17). The tab's edge exports until the user's K2 ruling (2026-11-18, "Product root, edge opt-in": the
     *  orchestrator's option A), when they left the product module ({@code planner.TabExports}, which may hold none of
     *  them) for the engine module's entry ({@code com.legend.edge.wasm.EngineExports}, which may hold nothing else). */
    static final Map<String, String> ENGINE_EXPORTS = new TreeMap<>(Map.of(
            "pureV1OrError", "pureV1", "executeJsonPlanOrError", "executeJsonPlan",
            "executeJsonAnswerOrError", "executeJsonAnswer", "executeArrowAnswerOrError", "executeArrowAnswer"));

    /** The edge boundary's public statics, as its bytecode holds them (javac's own reading of the source): each name to
     *  its overloads' parameters' simple types, an array as {@code X[]}. */
    static Map<String, List<List<String>>> edgeDoorBytecode() {
        List<java.util.jar.JarFile> jars = new ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed("legend.authored.jars")) {
                jars.add(new java.util.jar.JarFile(jar.toFile()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        com.tngtech.archunit.core.domain.JavaClass boundary = new com.tngtech.archunit.core.importer.ClassFileImporter()
                .importJars(jars).get("com.legend.edge.wasm.EdgeBoundary");
        Map<String, List<List<String>>> out = new TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaMethod m : boundary.getMethods()) {
            if (m.getModifiers().containsAll(Set.of(com.tngtech.archunit.core.domain.JavaModifier.PUBLIC,
                    com.tngtech.archunit.core.domain.JavaModifier.STATIC))) {
                out.computeIfAbsent(m.getName(), k -> new ArrayList<>()).add(m.getRawParameterTypes().stream()
                        .map(t -> t.isArray() ? t.getComponentType().getSimpleName() + "[]" : t.getSimpleName())
                        .toList());
            }
        }
        return out;
    }

    /** The source reader agrees with javac: the edge boundary's public static methods read from its source are exactly
     *  its bytecode's (the review of 5911e970e1, 2026-11-17, MUST-FIX 2: a door the lexer misses, however it is spelled,
     *  is a difference here). */
    @Test
    void theEdgeDoorsReadEqualTheBytecode() {
        List<String> unread = new ArrayList<>();
        Map<String, List<List<String>>> source = edgeDoorMethods(read(EDGE_BOUNDARY_SOURCE), unread);
        assertEquals(List.of(), unread);
        Map<String, List<List<String>>> bytecode = edgeDoorBytecode();
        Map<String, Set<List<String>>> s = new TreeMap<>();
        Map<String, Set<List<String>>> b = new TreeMap<>();
        source.forEach((k, v) -> s.put(k, new java.util.HashSet<>(v)));
        bytecode.forEach((k, v) -> b.put(k, new java.util.HashSet<>(v)));
        assertTrue(b.keySet().containsAll(EDGE_DOORS), "the boundary's bytecode is read: " + b.keySet());
        assertEquals(b, s, "the edge boundary's public statics, read from its source, differ from its bytecode's");
    }

    /** THE HOST OPERATIONS' FIELDS ({@code HostOperationsJson}: every operation closed by its {@code op}). */
    static final Map<String, Kind> HOST_OPERATION_FIELDS = new TreeMap<>(fields("op", OPTION, "kind", OPTION,
            "target", OBJECT, "replace", OPTION, "from", OBJECT, "relation", OBJECT, "database", NAME, "schema", NAME,
            "name", NAME, "declared", OPTION, "names", NAME, "held", DATA_REFERENCE, "folder", DATA_REFERENCE, "url",
            DATA_REFERENCE, "lists", DATA_REFERENCE, "step", OPTION, "convert", CATALOG_ROWS, "dataType", CATALOG_ROWS,
            "logicalType", CATALOG_ROWS, "precision", CATALOG_ROWS, "scale", CATALOG_ROWS, "notNull", CATALOG_ROWS,
            // a host's file and a remote file are planned loads, a pull a planned query: each refused by name
            "file", REFUSED, "remote", REFUSED, "query", REFUSED));

    /** THE TAB'S EXPORTS: each the one boundary door it delegates to. */
    static final Map<String, String> TAB_EXPORTS = new TreeMap<>(Map.ofEntries(
            // lite's API v1, the browser binding (2026-11-17, step 2c): <op>OrError per operation (the spec's rule: a/b
            // is aB), the held forms over a handle; pureV1 and execute's halves the edge's own (EdgeBoundary, F's A1)
            Map.entry("holdModelOrError", "holdModel"),
            Map.entry("holdModelOverOrError", "holdModelOver"), // merged main 3a217086a (#81), 2026-11-14: the held model over a library
            Map.entry("releaseModelOrError", "releaseModel"), Map.entry("queryPlanHeldOrError", "queryPlanHeld"),
            Map.entry("queryTypeHeldOrError", "queryTypeHeld"), Map.entry("modelCheckOrError", "modelCheck"),
            Map.entry("modelElementsOrError", "modelElements"), Map.entry("queryParseOrError", "queryParse"),
            Map.entry("queryPrintOrError", "queryPrint"), Map.entry("queryTypeOrError", "queryType"),
            Map.entry("queryPlanOrError", "queryPlan"), Map.entry("modelCreateClassOrError", "modelCreateClass"),
            Map.entry("modelCreateAssociationOrError", "modelCreateAssociation"),
            Map.entry("modelCreateDataSpaceOrError", "modelCreateDataSpace"), Map.entry("tsItemOrError", "tsItem"),
            Map.entry("tsStatementOrError", "tsStatement"), Map.entry("fileLoadOrError", "fileLoad"),
            Map.entry("remoteMountOrError", "remoteMount"), Map.entry("snapStreamOrError", "snapStream"),
            Map.entry("snapCopyOrError", "snapCopy"), Map.entry("outputPlanOrError", "outputPlan"),
            Map.entry("authoredOrError", "authored"), Map.entry("synthesizeOrError", "synthesize"),
            Map.entry("databaseFromCatalogOrError", "databaseFromCatalog"),
            Map.entry("tableModelOrError", "tableModel"), Map.entry("catalogColumnsSqlOrError", "catalogColumnsSql"),
            Map.entry("sessionSetupOrError", "sessionSetup"), Map.entry("hostOperationsOrError", "hostOperations"),
            Map.entry("projectDataOrError", "projectData"), Map.entry("warmModel", "warmModel"),
            Map.entry("warmModelOrError", "warmModel"), Map.entry("touchPrelude", "touchPrelude"),
            Map.entry("touchSystemMetamodel", "touchSystemMetamodel"), Map.entry("hashBootSource", "hashBootSource"),
            Map.entry("resolveBootLayer", "resolveBootLayer"), Map.entry("zoneProbe", "zoneProbe")));

    /** THE NATIVE LIBRARY'S EDGE EXPORTS: each the one edge door it delegates to ({@link #EDGE_BOUNDARY}; the
     *  HOST/DataCube stream, 2026-11-17, as the tab's were: {@link #ENGINE_EXPORTS}). */
    static final Map<String, String> NATIVE_EDGE_EXPORTS = new TreeMap<>(Map.of(
            "lite_pure_v1", "pureV1", "lite_execute_plan", "executePlan", "lite_execute_json_plan", "executeJsonPlan",
            "lite_execute_json_answer", "executeJsonAnswer", "lite_execute_arrow_answer", "executeArrowAnswer",
            // with Boundary.refusal's deletion (2c), the edge's envelope (the edge program's H5, 2026-11-17)
            "lite_pure_v1_refusal", "refused"));

    /** THE NATIVE LIBRARY'S EXPORTS: each the one boundary door it delegates to. */
    static final Map<String, String> NATIVE_EXPORTS = new TreeMap<>(Map.ofEntries(
            Map.entry("lite_hold_model", "holdModel"), Map.entry("lite_release_model", "releaseModel"),
            Map.entry("lite_hold_model_over", "holdModelOver"), // merged main 3a217086a (#81), 2026-11-14: the held model over a library
            Map.entry("lite_file_load", "fileLoad"),
            Map.entry("lite_remote_mount", "remoteMount"), Map.entry("lite_snap_stream", "snapStream"),
            Map.entry("lite_snap_copy", "snapCopy"), Map.entry("lite_output_plan", "outputPlan"),
            Map.entry("lite_synthesize", "synthesize"), Map.entry("lite_frame_load", "frameLoad"),
            Map.entry("lite_database_from_catalog", "databaseFromCatalog"),
            Map.entry("lite_table_model", "tableModel"), Map.entry("lite_catalog_columns_sql", "catalogColumnsSql"),
            Map.entry("lite_session_setup", "sessionSetup"), Map.entry("lite_host_operations", "hostOperations"),
            Map.entry("lite_project_data", "projectData"),                                     Map.entry("lite_warm_model", "warmModel"),
            // LITE'S OWN API, v1 (docs/records/lite-api-v1-2026-11-17.md §5, §7; the host train, 2026-11-17): one entry
            // per operation by the spec's one rule (a/b -> lite_a_b), its request JSON in, the Boundary member of the
            // same operation; no lite_query_run (Python runs a plan itself); and the held model's two (§7a)
            Map.entry("lite_model_check", "modelCheck"), Map.entry("lite_model_elements", "modelElements"),
            Map.entry("lite_query_parse", "queryParse"), Map.entry("lite_query_print", "queryPrint"),
            Map.entry("lite_query_type", "queryType"), Map.entry("lite_query_plan", "queryPlan"),
            Map.entry("lite_model_create_class", "modelCreateClass"),
            Map.entry("lite_model_create_association", "modelCreateAssociation"),
            Map.entry("lite_model_create_data_space", "modelCreateDataSpace"),
            Map.entry("lite_ts_item", "tsItem"), Map.entry("lite_ts_statement", "tsStatement"),
            Map.entry("lite_query_plan_held", "queryPlanHeld"), Map.entry("lite_query_type_held", "queryTypeHeld"),
            // the lite API spec's §3 (2026-11-17): lite's error kinds by name, read by a host, never its own constant
            Map.entry("lite_refusal_kinds", "refusalKinds")));


    /** The native library's exports that are no planner door, each with what it is instead. */
    static final Map<String, String> NATIVE_SERVICES = new TreeMap<>(Map.ofEntries(
            Map.entry("lite_site_types", "the site's types, a constant of the build (Folded's answer of them)"),
            Map.entry("lite_free", "the answer's memory freed"),
            Map.entry("lite_unfreed", "the count of answers not yet freed (a leak's witness)"),
            Map.entry("lite_sdlc_handle", "the model home's SDLC store, opened on a folder (its rules, sdlc-server's)"),
            Map.entry("lite_depot_handle", "the model home's depot, opened on a folder"),
            // the product's twins at lite's mount, in lite's words (the edge program's H6, 2026-11-17)
            Map.entry("lite_store_queries", "the saved queries' rules over a folder, at lite's mount"),
            Map.entry("lite_store_cubes", "the saved cubes' rules over a folder, at lite's mount"),
            Map.entry("lite_warehouse_call",
                    "the warehouse's SQL API, a database server of its own, as its binding speaks it"),
            Map.entry("lite_warehouse_read", "the warehouse's SQL API's read")));

    /** THE ENGINE LIBRARY'S SERVICES (//native:engine; K2, the user's "product root, edge opt-in", 2026-11-18):
     *  legend-engine's saved-query store at its mount, in its words -- no planner door, and the engine library's
     *  alone, so no service of the product library's run frame ({@code _library._NOT_PLANNING}): the edge's key lets
     *  them through ({@code _loader.ENGINE_NOT_PLANNING}). */
    static final Map<String, String> NATIVE_EDGE_SERVICES = new TreeMap<>(Map.of(
            "lite_saved_queries", "the saved queries' rules over a folder, at legend-engine's mount",
            "lite_saved_cubes", "the saved cubes' rules over a folder, at legend-engine's mount"));

    /** The native exports that are no planner door, the product library's and the engine library's together. */
    static Map<String, String> allServices() {
        Map<String, String> out = new TreeMap<>(NATIVE_SERVICES);
        out.putAll(NATIVE_EDGE_SERVICES);
        return out;
    }

    /** THE SERVER'S ROUTES ({@code LiteV1Api.route}'s dispatch), each with what its body is: upstream's protocol shapes,
     *  whose fields are {@link #SERVER_FIELDS}'s. */
    static final Map<String, String> ROUTES = new TreeMap<>(Map.ofEntries(
            Map.entry("/api/pure/v1/grammar/grammarToJson/lambda", "a lambda's text"),
            Map.entry("/api/pure/v1/grammar/grammarToJson/model", "a model's text"),
            Map.entry("/api/pure/v1/grammar/jsonToGrammar/lambda", "a lambda's protocol JSON"),
            Map.entry("/api/pure/v1/grammar/jsonToGrammar/lambda/batch", "lambdas' protocol JSON"),
            Map.entry("/api/pure/v1/grammar/jsonToGrammar/model", "a model's protocol JSON"),
            Map.entry("/api/pure/v1/compilation/lambdaRelationType", "a model and a lambda"),
            Map.entry("/api/pure/v1/compilation/compile", "a model"),
            Map.entry("/api/pure/v1/compilation/lambdaReturnType", "a model and a lambda"),
            Map.entry("/api/pure/v1/execution/generatePlan", "an ExecuteInput: a function, a model, a runtime"),
            Map.entry("/api/pure/v1/execution/execute", "an ExecuteInput: a function, a model, a runtime, values"),
            Map.entry("/api/pure/v1/execution/testDataGeneration/generateSeedData", "a test-data request"),
            Map.entry("/api/pure/v1/execution/testDataGeneration/generateTestData_WithSeed",
                    "a test-data request and its row identifiers"),
            Map.entry("/api/pure/v1/execution/testDataGeneration/generateTestData_WithDefaultSeed",
                    "a test-data request"),
            Map.entry("/api/pure/v1/testData/generation/DONOTUSE_generateTestData", "a model and a query"),
            // lite's API v1 (docs/records/lite-api-v1-2026-11-17.md §2, the user's go of 2026-11-17; the HOST stream):
            // its operations by their names, one step (§8) -- until then compilation/compile, grammar/jsonToTs/lambda
            // and grammar/tsItem, and grammar/*, compilation/lambdaRelationType and execution/* unread by this census
            Map.entry("/api/lite/v1/model/check", "a model's text: every error"),
            Map.entry("/api/lite/v1/model/elements", "a model's text: its protocol elements"),
            Map.entry("/api/lite/v1/query/parse", "a query's text"),
            Map.entry("/api/lite/v1/query/print", "a query's protocol JSON and a style"),
            Map.entry("/api/lite/v1/query/type", "a model's text and a query's protocol JSON"),
            Map.entry("/api/lite/v1/query/plan", "a model's text, a query's protocol JSON and a runtime"),
            Map.entry("/api/lite/v1/query/run", "a model's text, a query's protocol JSON, a runtime, its parameters'"
                    + " values and a format"),
            // #TS's two lite operations (upstream has no #TS; merged main 3a217086a (#81), 2026-11-14)
            Map.entry("/api/lite/v1/ts/item", "one #TS item's text, read by core's parser"),
            Map.entry("/api/lite/v1/ts/statement", "a model's text and a query's protocol JSON, shown as #TS"),
            Map.entry("/api/lite/v1/model/createClass", "a project's model and the classes to make"),
            Map.entry("/api/lite/v1/model/createAssociation", "a project's model and the associations to make"),
            Map.entry("/api/lite/v1/model/createDataSpace", "a project's model and the data space to make")));

    /** The routes' query parameters ({@code queryParam(rawQuery, ...)}). */
    static final Map<String, Kind> QUERY_PARAMETERS = new TreeMap<>(fields("renderStyle", OPTION,
            "serializationFormat", OPTION));

    /** THE SERVER'S REQUEST VOCABULARY: every key each route file reads, with its kind -- upstream's protocol shapes (a
     *  model, a lambda, a runtime, values) and lite's model changes, which write Pure model text. */
    static final Map<String, Map<String, Kind>> SERVER_FIELDS = new TreeMap<>(Map.of(
            // the pure/v1 routes; planned.* are read of the plan half a host hands back with its rows (jsonAnswer,
            // its variable `planned`): the planner's own, echoed into the answer, never sent
            // (body, fullPath, genericType, lowerBound, multiplicity, name, parameters, rawType, upperBound, value: read
            // by upstream's ExecuteInput binding, which moved to the edge with B7's split -- edge.ExecuteInputs, read as
            // part of this surface by routeFiles(), 2026-11-17)
            "LiteV1Api.java", new TreeMap<>(fields("_type", OPTION, "planned.activities", PLAN_DATA, "body", LAMBDA,
                    "planned.builder", PLAN_DATA, "code", MODEL_TEXT, "planned.columns", PLAN_DATA, "connectionValue",
                    OBJECT, "planned.execution", PLAN_DATA, "fullPath", NAME, "function", LAMBDA, "genericType", OBJECT,
                    "lambda", LAMBDA, "lowerBound", VALUE, "model", MODEL_TEXT, "multiplicity", OBJECT, "name", NAME,
                    "parameterValues", VALUE, "parameters", LAMBDA, "rawType", NAME, "renderStyle", OPTION,
                    "planned.resultColumns", PLAN_DATA, "runtime", NAME, "serializationFormat", OPTION,
                    "planned.shape", PLAN_DATA, "planned.sql", PLAN_DATA, "upperBound", VALUE, "value", VALUE,
                    // merged main 3a217086a (#81), 2026-11-14: tsItem's one #TS item, a query's text core's parser reads
                    "text", LAMBDA,
                    // lite's API v1 (2026-11-17, the HOST stream): a query's tree, query/print's style, query/run's
                    // parameters' values and its format; elements the parse door's document, read back, never the
                    // request's
                    "query", LAMBDA, "style", OPTION, "params", VALUE, "format", OPTION, "elements", INTERNAL)),
            "TestDataRoutes.java", new TreeMap<>(fields("_type", OPTION, "columnValuePairs", OBJECT, "function",
                    LAMBDA, "hashStrings", OPTION, "mapping", NAME, "model", MODEL_TEXT, "name", NAME,
                    "parameterValues", VALUE, "query", LAMBDA, "rowIdentifiers", OBJECT, "runtime", NAME, "schema",
                    NAME, "table", NAME, "tableRowIdentifiers", OBJECT, "value", VALUE)),
            // the lite routes, closed (CLOSED_ROUTE_FILES, 2026-11-13): INTERNAL keys are the project's own elements as
            // the route's parse of its text writes them, never the request's; "serializer" (the C4 audit's M4,
            // 2026-11-13): the protocol's serializer object upstream's clients send on a project and a source, closed
            // to its name and version and read past, as upstream's PureModelContextText carries it. "version" since the
            // C4 final fix round's B2 (2026-11-14): the serializer is closed through a variable now (a null is none),
            // so this census reads its only(...) list -- its name a NAME row already, its version the protocol's
            // version word, admitted and never read: a VALUE
            "ModelChanges.java", new TreeMap<>(fields("_type", OPTION, "association", OBJECT, "associations", OBJECT,
                    "class", OBJECT, "classMappings", INTERNAL, "classes", OBJECT, "code", MODEL_TEXT, "column",
                    INTERNAL, "dataSpace", OBJECT, "elements", INTERNAL, "endColumn", INTERNAL, "endLine", INTERNAL,
                    "genericType", INTERNAL, "name", NAME, "package", NAME, "path", INTERNAL, "project", OBJECT,
                    "properties", INTERNAL, "property", INTERNAL, "propertyMappings", INTERNAL, "pureCode", INTERNAL,
                    "relationFunction", INTERNAL, "runtimeValue", INTERNAL, "serializer", OBJECT, "source", OBJECT,
                    "sourceInformation",
                    INTERNAL, "startColumn", INTERNAL, "startLine", INTERNAL, "type", INTERNAL, "version", VALUE)),
            "ModelInput.java", new TreeMap<>(fields("_type", OPTION, "code", MODEL_TEXT, "model", MODEL_TEXT)),
            // a class made from a grid: its sample rows a Data element's CSV in the model, never a statement
            "CreateClass.java", new TreeMap<>(fields("_type", OPTION, "as", NAME, "body", LAMBDA, "columns", OBJECT,
                    "connection", INTERNAL, "connectionValue", INTERNAL, "connections", INTERNAL, "data", INTERNAL,
                    "databaseType", INTERNAL, "datasourceSpecification", INTERNAL, "documentation", VALUE, "from", NAME,
                    "includedMappings", INTERNAL, "lambda", LAMBDA, "mappings", INTERNAL, "name", NAME, "package",
                    NAME, "parameters", LAMBDA, "path", INTERNAL, "rows", VALUE, "runtime", NAME, "runtimeValue",
                    INTERNAL, "samples", OBJECT, "schema", INTERNAL, "schemas", INTERNAL, "source", OBJECT, "store",
                    INTERNAL, "storeConnections", INTERNAL, "table", INTERNAL, "tables", INTERNAL, "type", LAMBDA,
                    "value", LAMBDA, "where", OBJECT)),
            // an association's ends: on is a property's name of its class
            "CreateAssociation.java", new TreeMap<>(fields("_type", OPTION, "associationMappings", INTERNAL, "class",
                    NAME, "ends", OBJECT, "multiplicity", OPTION, "name", NAME, "on", NAME, "package", NAME,
                    "properties", INTERNAL, "unique", OPTION)),
            "CreateDataSpace.java", new TreeMap<>(fields("_type", OPTION, "classes", NAME, "description", VALUE,
                    "executionContexts", INTERNAL, "name", NAME, "path", INTERNAL, "title", VALUE))));

    /** THE HTTP SERVER'S ROUTES ({@code LegendHttpServer}): each the pure/v1 dispatcher's (the routes above), or a
     *  service that plans nothing, with what it is instead. */
    static final Map<String, String> HTTP_ROUTES = new TreeMap<>(Map.of(
            "/api/pure/v1/", "the pure/v1 dispatcher (ROUTES)",
            "/api/lite/v1/", "lite's operations, one POST each (ROUTES)",
            "/api/pure/v1/query", "the saved queries' and saved cubes' store: no planner",
            // lite's API v1 (2026-11-17): the store at queries/, and the user its own operation (until then the store
            // at /api/lite/v1/query, its user GET query/currentUser)
            "/api/lite/v1/queries", "lite's own path to the same store: no planner",
            "/api/lite/v1/user", "the current user's name, the store's: no planner",
            "/api/server/v1/currentUser", "the current user's name: no planner",
            "/engine/diagram", "a model's diagrams laid out: no planner",
            "/health", "the server's health: no planner",
            "/lsp", "the Pure language server: a model's diagnostics and completions, no plan",
            "/", "CORS's preflight, any other path 404: no planner"));

    /** THE OPEN DOORS, BY ONE NAMED REASON: UPSTREAM_PROTOCOL (the orchestrator's ruling of 2026-11-13). A body that is
     *  upstream's own protocol -- pure/v1's {@code ExecuteInput}, the grammar and compilation inputs, the test-data
     *  generator's requests, a request's {@code PureModelContext} -- is read as upstream reads it: each key its reader
     *  takes by name, any other passed over, never refused. Closing it would be a divergence from upstream (the fidelity
     *  tenet), so these doors stay open, each named here with what it reads. The value specifications inside them --
     *  a function, a parameter's value, a lambda's JSON on any door ({@code planJson}'s {@code lambdaJson} and its held
     *  kin, a snap's {@code lambda}, an output's {@code rows}) -- are the protocol reader's, which refuses a field no
     *  rule takes (register S29): closed, not open. What holds an open door safe is that no field of it reaches a
     *  statement as text: {@code com.legend.sql.dialect.UpstreamProtocolFieldsTest}, every payload of the injection
     *  fuzz in every position of each body, on every route that plans a statement from one. A door whose body is a
     *  route's ({@link Kind#ROUTE_BODY}), or a route file, that this row and {@link #CLOSED_ROUTE_FILES} do not
     *  name fails, and so does a row that names no such door. */
    static final Map<String, String> UPSTREAM_PROTOCOL = new TreeMap<>(Map.of(
            "pureV1(body)", "a pure/v1 route's body, dispatched by its path (ROUTES)",
            "executePlan(body)", "an ExecuteInput, planned as its plan half in upstream's Arrow format",
            "executeJsonPlan(body)", "an ExecuteInput, planned as its plan half in the engine's JSON",
            "LiteV1Api.java", "the pure/v1 routes' bodies: an ExecuteInput, a lambda's or a model's text or JSON (lite's "
                    + "own routes in it each by their reason: LITE_ROUTES)",
            "TestDataRoutes.java", "the test-data generator's requests: an ExecuteInput, its mapping, its row "
                    + "identifiers",
            "ModelInput.java", "a request's model: a PureModelContextText or a PureModelContextData"));

    /** THE LITE ROUTES' BODIES, CLOSED (the orchestrator's ruling (a) of 2026-11-13, on the C worker's finding that
     *  they were open: their shapes are lite's own, the model writer's wire, so nothing upstream keeps them open):
     *  legend-lite's own model changes ({@code /api/lite/v1/model/*}) close each object of their requests with
     *  {@code only(...)}, as the boundary's request doors do. Every key such a file reads is one an {@code only(...)}
     *  of the four admits; or the route's own parse of a model's text ({@link Kind#INTERNAL} in {@link #SERVER_FIELDS}:
     *  the project's elements as protocol JSON, never the request's); or a field of the class's relation, a lambda's
     *  protocol JSON ({@link Kind#LAMBDA}), which the protocol reader closes (register S29). */
    static final Set<String> CLOSED_ROUTE_FILES = Set.of("ModelChanges.java", "CreateClass.java",
            "CreateAssociation.java", "CreateDataSpace.java");

    /** LITE'S OWN ROUTES, EACH BY ITS REASON (the final audit of 9af16fbe58's J4, 2026-11-14: #TS's two sat under the
     *  {@code LiteV1Api.java} row of {@link #UPSTREAM_PROTOCOL}, open, though upstream has no #TS): every
     *  {@code /api/lite/} route CLOSED -- by its request's {@code read(body, "<what>", Set.of(<optional>), <keys>)} over
     *  exactly the keys listed ({@code CLOSED "<what>": keys[; optional keys]}), or by its route file
     *  ({@link #CLOSED_ROUTE_FILES}). Lite's API v1 (2026-11-17, the user's go; spec §2): every operation's request is
     *  lite's own shape -- a model as its text, a query as its tree -- so none is open (until then compilation/compile
     *  read upstream's PureModelContext, open). {@link #liteRouteViolations} holds each row to the route switch and each
     *  closed route to its {@code read}. */
    static final Map<String, String> LITE_ROUTES = new TreeMap<>(Map.ofEntries(
            Map.entry("/api/lite/v1/model/check", "CLOSED \"a model/check request\": model"),
            Map.entry("/api/lite/v1/model/elements", "CLOSED \"a model/elements request\": model"),
            Map.entry("/api/lite/v1/query/parse", "CLOSED \"a query/parse request\": text"),
            Map.entry("/api/lite/v1/query/print", "CLOSED \"a query/print request\": query; optional style"),
            Map.entry("/api/lite/v1/query/type", "CLOSED \"a query/type request\": model, query"),
            Map.entry("/api/lite/v1/query/plan", "CLOSED \"a query/plan request\": model, query, runtime"),
            // 2026-11-17 (the orchestrator's ruling on lite's API v1 §4: format is the caller's ask, never defaulted): format
            // required
            Map.entry("/api/lite/v1/query/run", "CLOSED \"a query/run request\": model, query, runtime, format; optional"
                    + " params"),
            Map.entry("/api/lite/v1/ts/item", "CLOSED \"a ts/item request\": text"),
            Map.entry("/api/lite/v1/ts/statement", "CLOSED \"a ts/statement request\": model, query"),
            Map.entry("/api/lite/v1/model/createClass", "CLOSED FILE ModelChanges.java"),
            Map.entry("/api/lite/v1/model/createAssociation", "CLOSED FILE ModelChanges.java"),
            Map.entry("/api/lite/v1/model/createDataSpace", "CLOSED FILE ModelChanges.java")));

    /** Every violation of {@link #LITE_ROUTES} in {@code pureV1Source}: a lite route its switch dispatches that no row
     *  names, a row for no such route, and a closed route whose {@code read(body, "<what>", ...)} is not over exactly its
     *  row's keys and optional keys. */
    static List<String> liteRouteViolations(String pureV1Source, Map<String, String> rows) {
        List<String> out = new ArrayList<>();
        Set<String> routes = new TreeSet<>();
        Matcher r = Pattern.compile("case \"(/api/lite/[^\"]+)\" ->").matcher(pureV1Source);
        while (r.find()) {
            routes.add(r.group(1));
        }
        for (String route : routes) {
            if (!rows.containsKey(route)) {
                out.add("a lite route no row names: " + route);
            }
        }
        rows.forEach((route, reason) -> {
            if (!routes.contains(route)) {
                out.add("a row for no lite route: " + route);
            }
            Matcher c = Pattern.compile("CLOSED \"([^\"]+)\": ([\\w, ]+?)(?:; optional ([\\w, ]+))?").matcher(reason);
            if (c.matches()) {
                String what = c.group(1);
                Matcher read = Pattern.compile("read\\(body, \"" + Pattern.quote(what)
                        + "\", (?:java\\.util\\.)?Set\\.of\\(([^)]*)\\)((?:,\\s*\"\\w+\")*)\\)").matcher(pureV1Source);
                List<String> keys = new ArrayList<>();
                Set<String> optional = new TreeSet<>();
                boolean found = read.find();
                if (found) {
                    Matcher k = Pattern.compile("\"(\\w+)\"").matcher(read.group(2));
                    while (k.find()) {
                        keys.add(k.group(1));
                    }
                    Matcher o = Pattern.compile("\"(\\w+)\"").matcher(read.group(1));
                    while (o.find()) {
                        optional.add(o.group(1));
                    }
                }
                Set<String> rowOptional = c.group(3) == null ? Set.of() : new TreeSet<>(List.of(c.group(3).split(", ")));
                if (!found || !keys.equals(List.of(c.group(2).split(", "))) || !optional.equals(rowOptional)) {
                    out.add("a closed lite route whose request is not closed over its keys: " + route + " (" + what
                            + (found ? " closes " + keys + ", optional " + optional : " is read by no read(body, ...)")
                            + ")");
                }
            }
        });
        return out;
    }

    /** The fields named for a statement that are the plan's own, read back: where, and why. */
    private static final Set<String> PLAN_STATEMENTS = Set.of("LiteV1Api.java.planned.sql");

    /** The variables through which a file reads the planner's own JSON back, never a request's: their keys are read
     *  as {@code variable.key}. */
    private static final Map<String, Set<String>> INTERNAL_RECEIVERS = Map.of("LiteV1Api.java", Set.of("planned"));

    /** THE ROOT DOORS (AGENTS.md: {@code Compiler}, {@code TypedQuery}, {@code HeldModels} the plan side's,
     *  {@code Execution} and {@code TestExecution} the runs'): every public method, by its signature, with its
     *  parameters' kinds. */
    static final Map<String, List<Kind>> ROOT_DOORS = new TreeMap<>(Map.ofEntries(
            // Compiler: the planner's steps A..J, each a model's text or a query in, a model or a query out
            // Compiler's public nested types (2026-11-13, the C4 audit's M3: read by no row until then), each a record a
            // door answers or takes: their constructors and accessors
            Map.entry("Compiler.BuiltModule#new(ModelContext, Map<String, String>)", List.of(MODEL, MESSAGE)),
            Map.entry("Compiler.BuiltModule#context()", List.of()),
            Map.entry("Compiler.BuiltModule#walls()", List.of()),
            Map.entry("Compiler.LoweredQuery#new(SqlQuery, TypedSpec, ModelContext)", List.of(PLAN_DATA, LAMBDA, MODEL)),
            Map.entry("Compiler.LoweredQuery#plan()", List.of()),
            Map.entry("Compiler.LoweredQuery#root()", List.of()),
            Map.entry("Compiler.LoweredQuery#ctx()", List.of()),
            Map.entry("Compiler.ModelSource#new(String, String)", List.of(NAME, MODEL_TEXT)),
            Map.entry("Compiler.ModelSource#name()", List.of()),
            Map.entry("Compiler.ModelSource#text()", List.of()),
            Map.entry("Compiler.ParsedModule#new(ParsedModel, List<String>, Map<String, String>)",
                    List.of(MODEL, NAME, MODEL_TEXT)),
            Map.entry("Compiler.ParsedModule#model()", List.of()),
            Map.entry("Compiler.ParsedModule#duplicateElements()", List.of()),
            Map.entry("Compiler.ParsedModule#sourceTexts()", List.of()),
            Map.entry("Compiler.Target#new(String)", List.of(NAME)),
            Map.entry("Compiler.Target#store()", List.of()),
            Map.entry("Compiler#parseModel(String)", List.of(MODEL_TEXT)),
            Map.entry("Compiler#parseQuery(String)", List.of(LAMBDA)),
            // 2026-11-17 (lite's API v1, query/parse: lite's own grammar, the level the compiler's -- ParserBoundaryArchTest)
            Map.entry("Compiler#parseQueryJson(String)", List.of(LAMBDA)),
            Map.entry("Compiler#compileModel(String)", List.of(MODEL_TEXT)),
            // merged main 3a217086a (#81), 2026-11-14: a model compiled over a library's text
            Map.entry("Compiler#compileModel(String, String)", List.of(MODEL_TEXT, MODEL_TEXT)),
            Map.entry("Compiler#compileModel(Protocol.PureModelContextData)", List.of(MODEL)),
            Map.entry("Compiler#compileModel(List<Compiler.ModelSource>)", List.of(MODEL_TEXT)),
            // 2026-12-03 (the one-edition program's F02): a model's text in the grammar its door reads it in
            // (legend-engine's routes, edge.ModelInput: a lite extension refused in its words)
            Map.entry("Compiler#compileModel(String, GrammarLevel)", List.of(MODEL_TEXT, OPTION)),
            Map.entry("Compiler#parseSources(List<Compiler.ModelSource>)", List.of(MODEL_TEXT)),
            // the parser's warnings to the caller, and the dialect a section is parsed in
            Map.entry("Compiler#parseSources(List<Compiler.ModelSource>, BiConsumer<String, String>)",
                    List.of(MODEL_TEXT, CALLBACK)),
            Map.entry("Compiler#parseSources(List<Compiler.ModelSource>, BiConsumer<String, String>, GrammarLevel)",
                    List.of(MODEL_TEXT, CALLBACK, OPTION)),
            Map.entry("Compiler#buildModel(ParsedModel)", List.of(MODEL)),
            Map.entry("Compiler#buildModule(ParsedModel)", List.of(MODEL)),
            Map.entry("Compiler#compileAllBodies(ModelContext)", List.of(MODEL)),
            Map.entry("Compiler#compileErrors(String)", List.of(MODEL_TEXT)),
            Map.entry("Compiler#compileErrors(Protocol.PureModelContextData)", List.of(MODEL)),
            // a model's errors themselves, in the edition a door admits it in: each door words them (the edge's route
            // legend-engine's words of a compile error's kind, D1.6; lite's as its refusal record). 2026-12-03 (the
            // one-edition program's L7, C38): the three entries that took the caller's words (a Function<Throwable,
            // String>; D1.6, W7 of docs/records/d-plan-2026-11-16.md, 2026-11-16; an edition beside them since the
            // edition program's step 4, 2026-11-26, and E-2, 2026-12-01) went; these two return the typed errors
            Map.entry("Compiler#compileFailures(String, Edition)", List.of(MODEL_TEXT, OPTION)),
            Map.entry("Compiler#compileFailures(Protocol.PureModelContextData, Edition)", List.of(MODEL, OPTION)),
            // 2026-12-03 (the one-edition program's F02): a model's errors with its text read in its door's grammar
            Map.entry("Compiler#compileFailures(String, GrammarLevel, Edition)", List.of(MODEL_TEXT, OPTION, OPTION)),
            Map.entry("Compiler#query(ModelContext, String)", List.of(MODEL, LAMBDA)),
            Map.entry("Compiler#query(ModelContext, ValueSpecification)", List.of(MODEL, LAMBDA)),
            Map.entry("Compiler#queryResolved(ModelContext, ValueSpecification)", List.of(MODEL, LAMBDA)),
            Map.entry("Compiler#resolveQuery(List<ValueSpecification>, ImportScope, ModelContext)",
                    List.of(LAMBDA, NAME, MODEL)),
            Map.entry("Compiler#resolveNames(List<ValueSpecification>, ImportScope, ModelContext)",
                    List.of(LAMBDA, NAME, MODEL)),
            Map.entry("Compiler#executesOn(ModelContext, String)", List.of(MODEL, NAME)),
            // (Compiler#hasStatementEffects went 2026-11-30, step 9's S9: the test planner's, ProgramFacts.statementEffects)
            // Compiler#programFacts(ValueSpecification, ModelContext) went 2026-11-15 (C5-J's last round, A3): no
            // caller was left once the PCT runner read a body's facts off its test plan (TestExecution#facts)
            // 2026-11-19, A2 of the compatibility program (stage A ratified by the user 2026-11-19): the dead
            // relationalRootForm flag (every caller passed false) left both signatures with legend-engine's SQL text, CP-4
            // (Compiler#lowerResolved(ValueSpecification, ModelContext, String): deleted 2026-12-06, B1a)
            // 2026-12-06 (B1a of the one-edition program): the four-argument form takes the enclosing code's spec compiler (its
            // edition), where it took the model and typed with SpecCompiler.unchecked, no edition's
            Map.entry("Compiler#lowerResolved(ValueSpecification, SpecCompiler, String, String)",
                    List.of(LAMBDA, MODEL, NAME, NAME)),
            // TypedQuery: a query typed once; its plans by a runtime's name and options
            Map.entry("TypedQuery#withBody(List<TypedSpec>)", List.of(LAMBDA)),
            // merged main 3a217086a (#81), 2026-11-14: lite's own planning options, a closed set of words
            Map.entry("TypedQuery#withOptions(Set<PlanOption>)", List.of(OPTION)),
            // 2026-11-26 (the edition program's step 2b): a door's comparison setting for the query it admits -- the
            // door's own object, which the type-checker calls back with a comparison across types it typed (typed code
            // in, typed code out: no text, no name, never a statement). A callback, not an option: the interface is
            // open (the independent audit of that day, finding 3)
            // 2026-12-01 (the one-edition program's E-2): the door hands the edition its code is typed in, the one value
            // for meaning -- an option, no longer the door's own callback (TypedQuery#comparing(CrossTypeRule), deleted)
            Map.entry("TypedQuery#inEdition(Edition)", List.of(OPTION)),
            // 2026-12-02 (the one-edition proof's P4; landed with L3 under item 22 (3) of the plan of record): the editions its code is typed in, the query's
            // and each package's -- an option, as inEdition
            Map.entry("TypedQuery#inEditions(Editions)", List.of(OPTION)),
            // (TypedQuery#unchecked(): deleted 2026-12-06, B1a of the one-edition program -- an edition of no one's)
            Map.entry("TypedQuery#options()", List.of()),
            Map.entry("TypedQuery#context()", List.of()),
            Map.entry("TypedQuery#specs()", List.of()),
            Map.entry("TypedQuery#resolved()", List.of()),
            Map.entry("TypedQuery#body()", List.of()),
            Map.entry("TypedQuery#resultType()", List.of()),
            Map.entry("TypedQuery#parameters()", List.of()),
            Map.entry("TypedQuery#expression()", List.of()),
            Map.entry("TypedQuery#target()", List.of()),
            Map.entry("TypedQuery#writes()", List.of()),
            Map.entry("TypedQuery#runtime(String)", List.of(NAME)),
            // TypedQuery#lower (two) and #lowerer (two) are gone (the user's ruling of 2026-11-13, option (b)): the
            // Lowerer's configuration is the planner's own, package-private (ProductStatements.configured), and the
            // test-data seed's one entry is ProductStatements.lowerTestDataSeed, which refuses raw SQL inside itself;
            // theRootDoorsRefuseAPlantedDoor plants a lower(String, boolean) and sees it named
            Map.entry("TypedQuery#plan(String)", List.of(NAME)),
            Map.entry("TypedQuery#executionPlan(String)", List.of(NAME)),
            // (TypedQuery#executionPlan(String, Set<Feature>): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("TypedQuery#projectPlan(String)", List.of(NAME)),
            // phase D (D1.0, 2026-11-12; merged 2026-11-15): the same doors in a plan style, the edge's supplier of
            // upstream's spellings (PureText.EDGE_CONNECTION) or the product's own
            Map.entry("TypedQuery#plan(String, PlanStyle)", List.of(NAME, OPTION)),
            // (TypedQuery#executionPlan(String, Set<Feature>, PlanStyle) is executionPlan(String, PlanStyle) since
            // 2026-12-06, its flags deleted by B1b of the one-edition program)
            Map.entry("TypedQuery#executionPlan(String, PlanStyle)", List.of(NAME, OPTION)),
            Map.entry("TypedQuery#projectPlan(String, PlanStyle)", List.of(NAME, OPTION)),
            // HeldModels: a model's text held by its handle, its compiled model handed to the caller's function
            // a host's own holder, empty (its constructor read since the follow-up audit's G1, 2026-11-14)
            Map.entry("HeldModels#new()", List.of()),
            Map.entry("HeldModels#hold(String)", List.of(MODEL_TEXT)),
            // merged main 3a217086a (#81), 2026-11-14: a model held over a library's text
            Map.entry("HeldModels#hold(String, String)", List.of(MODEL_TEXT, MODEL_TEXT)),
            Map.entry("HeldModels#release(int)", List.of(HANDLE)),
            Map.entry("HeldModels#with(int, Function<ModelContext, T>)", List.of(HANDLE, CALLBACK)),
            Map.entry("HeldModels#withText(String, Function<ModelContext, T>)", List.of(MODEL_TEXT, CALLBACK)),
            Map.entry("HeldModels#size()", List.of()),
            // Execution: the product's door, a query planned and its plan run on the caller's sessions
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " Output)", List.of(LAMBDA, NAME, SESSION, SESSION, SESSION, OUTPUT)),
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " Output, int)", List.of(LAMBDA, NAME, SESSION, SESSION, SESSION, OUTPUT, OPTION)),
            // (Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,
            // Set<Feature>, Output, int): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output)",
                    List.of(MODEL_TEXT, LAMBDA, NAME, SESSION, SESSION, OUTPUT)),
            Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output, int)",
                    List.of(MODEL_TEXT, LAMBDA, NAME, SESSION, SESSION, OUTPUT, OPTION)),
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, Output)", List.of(LAMBDA, NAME, OUTPUT)),
            // phase D (D1.0; merged 2026-11-15): the same doors in a plan style (the edge's mount runs upstream's)
            // (its Set<Feature> parameter: deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " PlanStyle, Output, int)", List.of(LAMBDA, NAME, SESSION, SESSION, SESSION, OPTION,
                    OUTPUT, OPTION)),
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, PlanStyle, Output)",
                    List.of(LAMBDA, NAME, OPTION, OPTION, OUTPUT)),
            // the sources a server admits: its configuration's text
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Output)",
                    List.of(LAMBDA, NAME, OPTION, OUTPUT)),
            // the run's parameter values, bound at run (the edge program's H7, 24ac6394a8, 2026-11-17: lite's query/run;
            // this row added 2026-11-17 by the HOST stream, the overload having landed without it)
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Map<String, ?>, Output)",
                    List.of(LAMBDA, NAME, OPTION, VALUE, OUTPUT)),
            // TestExecution: a test body planned, then run, its verdicts to the caller's listener and the referee
            Map.entry("TestExecution#planBody(TypedQuery, String, ExecuteOptions)", List.of(LAMBDA, NAME, OPTION)),
            // a test body's facts, data, before it is planned (C5-J item 2, 2026-11-15): the record its plan carries
            Map.entry("TestExecution#facts(TypedQuery)", List.of(LAMBDA)),
            // whether a body's statements carry effects (2026-11-30, step 9's S9: Compiler#hasStatementEffects moved to
            // the test door, the test planner's ProgramFacts.statementEffects): its kinds as the Compiler row's were
            // (B1a, 2026-12-06: the program as its door admitted it, read in its code's edition)
            Map.entry("TestExecution#statementEffects(TypedQuery)", List.of(LAMBDA)),
            // the corpus's catalog preload (2026-12-01, docs/records/corpus-catalog-preload-2026-12-01.md): the catalog
            // named for a compiled model, made once with its rows for the runtime's engine; takes no query
            Map.entry("TestExecution#preloadCatalog(ModelContext, String)", List.of(MODEL, NAME)),
            Map.entry("TestExecution#runProgram(TypedQuery, String, SessionSource, AssertListener, EdgeRun,"
                    + " ExecuteOptions)", List.of(LAMBDA, NAME, SESSION, CALLBACK, CALLBACK, OPTION)),
            Map.entry("TestExecution#runProgram(TypedQuery, String, SessionSource, AssertListener, EdgeRun,"
                    + " ExecuteOptions, Output)", List.of(LAMBDA, NAME, SESSION, CALLBACK, CALLBACK, OPTION, OUTPUT)),
            Map.entry("TestExecution#runBody(TestPlan, Sessions.Session, AssertListener, EdgeRun,"
                    + " ExecuteOptions, Output)", List.of(PLAN_DATA, SESSION, CALLBACK, CALLBACK, OPTION, OUTPUT)),
            Map.entry("TestExecution#runFixture(TestPlan, Sessions.Session, EdgeRun, ExecuteOptions)",
                    List.of(PLAN_DATA, SESSION, CALLBACK, OPTION)),
            // ExecuteOptions, the test door's options (the follow-up audit's G1, 2026-11-14: a parameter of three root
            // doors that no row read): its constructors, accessors and withers, each a closed word, a data store or the
            // compatibility edge's callback -- no field a statement's text
            Map.entry("ExecuteOptions#new(PlanningOptions, DataStores)", List.of(OPTION, DATA_REFERENCE)),
            // (its Set<Feature> parameter: deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("ExecuteOptions#new(Edge, DataStores)", List.of(CALLBACK, DATA_REFERENCE)),
            Map.entry("ExecuteOptions#planning()", List.of()),
            Map.entry("ExecuteOptions#stores()", List.of()),
            Map.entry("ExecuteOptions#edge()", List.of()),
            Map.entry("ExecuteOptions#judgeMode()", List.of()),
            Map.entry("ExecuteOptions#judgedAs(ExecuteOptions)", List.of(OPTION)),
            Map.entry("ExecuteOptions#withJudgeMode(PlanningOptions.JudgeMode)", List.of(OPTION)),
            // (ExecuteOptions#withFeatures(Set<Feature>): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("ExecuteOptions#withStyle(PlanStyle)", List.of(OPTION)),
            Map.entry("ExecuteOptions#withOptions(Set<PlanOption>)", List.of(OPTION)),
            // the options over the preloaded catalog (2026-12-01, the corpus's preload): the switch, and its reader
            Map.entry("ExecuteOptions#withCatalogPreloaded()", List.of()),
            // (ExecuteOptions#withSqlTextArm(EngineTestText), the harness's SQL-text arm installed by the doors' one
            // definition -- L8, 2026-12-02, census C09: deleted 2026-12-04 with the arm, the one-seam program's build 1;
            // a shrink)
            // the harness's plan texts, installed by the doors' one definition (the one-edition program's L7, 2026-12-03,
            // census C07a and C07b: a facet of the door's style until then)
            Map.entry("ExecuteOptions#withUpstreamPlans(UpstreamPlans)", List.of(OPTION)),
            // the judges a door allows (L8, 2026-12-02, census C26; the independent audit's finding 1)
            Map.entry("ExecuteOptions#withJudges(Set<PlanningOptions.JudgeMode>)", List.of(OPTION)),
            Map.entry("ExecuteOptions#catalogPreloaded()", List.of()),
            // (ExecuteOptions#withEngineCompat(boolean) gone 2026-11-17, census C1: the rules are the edge hook's)
            Map.entry("ExecuteOptions#recording(Edge, DataStores)", List.of(CALLBACK, DATA_REFERENCE))));

    /** The root doors' classes. */
    private static final List<Class<?>> ROOT_CLASSES = List.of(Compiler.class, TypedQuery.class, HeldModels.class,
            Execution.class, TestExecution.class, ExecuteOptions.class);

    /** WHAT A ROOT DOOR DOES WITH A QUERY (the follow-up audit's G1, 2026-11-14: the census counted a
     *  {@link Kind#LAMBDA} as a value the planner reads, and a Pure query can hold an executeInDb's SQL text -- a
     *  statement's own SQL, the test road's alone by the user's ruling (a) of 2026-11-13). Every root door that takes a
     *  query -- a LAMBDA parameter, or a {@code TypedQuery} as its receiver -- is one of three, and
     *  {@link #everyRootDoorThatTakesAQueryNamesItsRoad} holds each such door to a row of {@link #QUERY_ROADS}. */
    enum QueryRoad {
        /** It parses, names, types or reads facts of the query, or carries it in a record: it lowers and plans
         *  nothing (what it answers is planned by a refusing door). */
        PLANS_NOTHING,
        /** It lowers or plans the query, refusing an executeInDb's read by name first: each driven by
         *  {@link #everyRefusingRootDoorRefusesAnExecuteInDbsRead}. */
        REFUSES_RAW_SQL,
        /** The test road (TestExecution's doors): a test's program plans the read (TestDoorTest), by the ruling. */
        TEST_ROAD
    }

    static final Map<String, QueryRoad> QUERY_ROADS = new TreeMap<>(Map.ofEntries(
            // a record of a query the planner lowered: no public door takes one back
            Map.entry("Compiler.LoweredQuery#new(SqlQuery, TypedSpec, ModelContext)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#parseQuery(String)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#parseQueryJson(String)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#query(ModelContext, String)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#query(ModelContext, ValueSpecification)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#queryResolved(ModelContext, ValueSpecification)", QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#resolveQuery(List<ValueSpecification>, ImportScope, ModelContext)",
                    QueryRoad.PLANS_NOTHING),
            Map.entry("Compiler#resolveNames(List<ValueSpecification>, ImportScope, ModelContext)",
                    QueryRoad.PLANS_NOTHING),
            // (Compiler#hasStatementEffects went 2026-11-30, step 9's S9)
            // Compiler#programFacts went 2026-11-15 (C5-J's last round, A3): no caller was left
            // it types, resolves and lowers on its own: it refuses inside itself (G1)
            // 2026-11-19, A2 of the compatibility program (stage A ratified by the user 2026-11-19): the dead
            // relationalRootForm flag (every caller passed false) left both signatures with legend-engine's SQL text, CP-4
            // (Compiler#lowerResolved(ValueSpecification, ModelContext, String): deleted 2026-12-06, B1a)
            // 2026-12-06 (B1a of the one-edition program): the four-argument form takes the enclosing code's spec compiler (its
            // edition), where it took the model and typed with SpecCompiler.unchecked, no edition's
            Map.entry("Compiler#lowerResolved(ValueSpecification, SpecCompiler, String, String)",
                    QueryRoad.REFUSES_RAW_SQL),
            // TypedQuery: its receiver is the query; its rewrites keep it a TypedQuery, whose plans scan its body
            Map.entry("TypedQuery#withBody(List<TypedSpec>)", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#withOptions(Set<PlanOption>)", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#inEdition(Edition)", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#inEditions(Editions)", QueryRoad.PLANS_NOTHING),
            // (TypedQuery#unchecked(): deleted 2026-12-06, B1a of the one-edition program -- an edition of no one's)
            Map.entry("TypedQuery#options()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#context()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#specs()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#resolved()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#body()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#resultType()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#parameters()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#expression()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#target()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#writes()", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#runtime(String)", QueryRoad.PLANS_NOTHING),
            Map.entry("TypedQuery#plan(String)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("TypedQuery#executionPlan(String)", QueryRoad.REFUSES_RAW_SQL),
            // (TypedQuery#executionPlan(String, Set<Feature>): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("TypedQuery#projectPlan(String)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("TypedQuery#plan(String, PlanStyle)", QueryRoad.REFUSES_RAW_SQL),
            // (its Set<Feature> parameter: deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("TypedQuery#executionPlan(String, PlanStyle)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("TypedQuery#projectPlan(String, PlanStyle)", QueryRoad.REFUSES_RAW_SQL),
            // (its Set<Feature> parameter: deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " PlanStyle, Output, int)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, PlanStyle, Output)",
                    QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " Output)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                    + " Output, int)", QueryRoad.REFUSES_RAW_SQL),
            // (Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,
            // Set<Feature>, Output, int): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
            Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output)",
                    QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output, int)",
                    QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, Output)", QueryRoad.REFUSES_RAW_SQL),
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Output)",
                    QueryRoad.REFUSES_RAW_SQL),
            // H7's values-taking overload (24ac6394a8; its row 2026-11-17, the HOST stream)
            Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Map<String, ?>, Output)",
                    QueryRoad.REFUSES_RAW_SQL),
            Map.entry("TestExecution#planBody(TypedQuery, String, ExecuteOptions)", QueryRoad.TEST_ROAD),
            // it reads facts of the body and plans nothing (C5-J item 2, 2026-11-15)
            Map.entry("TestExecution#facts(TypedQuery)", QueryRoad.PLANS_NOTHING),
            // the effect scan reads the body and plans nothing (2026-11-30, step 9's S9: the Compiler row's road)
            Map.entry("TestExecution#statementEffects(TypedQuery)", QueryRoad.PLANS_NOTHING),
            Map.entry("TestExecution#runProgram(TypedQuery, String, SessionSource, AssertListener, EdgeRun,"
                    + " ExecuteOptions)", QueryRoad.TEST_ROAD),
            Map.entry("TestExecution#runProgram(TypedQuery, String, SessionSource, AssertListener, EdgeRun,"
                    + " ExecuteOptions, Output)", QueryRoad.TEST_ROAD)));

    /** Every violation of {@link #QUERY_ROADS} over {@code doors} (a signature to its kinds): a door that takes a
     *  query -- a LAMBDA parameter, or {@code TypedQuery} its owner -- with no road, and a road for no such door. */
    static List<String> queryRoadViolations(Map<String, List<Kind>> doors, Map<String, QueryRoad> roads) {
        return queryRoadViolations(doors, roads, queryTypedDoors(ROOT_CLASSES));
    }

    /** {@link #queryRoadViolations(Map, Map)}, the doors that take a query BY TYPE given (J3: derived from the
     *  parameters' types, so a door a row mislabels still needs its road). */
    static List<String> queryRoadViolations(Map<String, List<Kind>> doors, Map<String, QueryRoad> roads,
            Set<String> typed) {
        List<String> out = new ArrayList<>();
        Set<String> taking = new TreeSet<>(typed);
        doors.forEach((sig, kinds) -> {
            if (kinds.contains(LAMBDA) || sig.startsWith("TypedQuery#")) {
                taking.add(sig);
            }
        });
        for (String sig : taking) {
            if (!roads.containsKey(sig)) {
                out.add("a root door that takes a query names no road: " + sig);
            }
        }
        for (String sig : roads.keySet()) {
            if (!taking.contains(sig)) {
                out.add("a road for no root door that takes a query: " + sig);
            }
        }
        return out;
    }

    /** PYTHON'S PLANNER PROTOCOL ({@code _planner.KINDS}): each request kind, the native export answering it, and the
     *  request's fields in that export's argument order -- each field's kind its door's parameter's
     *  ({@link #BOUNDARY}), read through {@link #NATIVE_EXPORTS}. */
    static final Map<String, List<String>> PY_KINDS = new TreeMap<>(Map.ofEntries(
            // merged main 3a217086a (#81), 2026-11-14: Python holds a model over its library
            Map.entry("hold", List.of("lite_hold_model_over", "model", "library")),
            Map.entry("release", List.of("lite_release_model", "handle")),
            Map.entry("tableModel", List.of("lite_table_model", "table")),
            Map.entry("catalogColumnsSql", List.of("lite_catalog_columns_sql", "schema", "table")),
            // no pureV1, executePlan, executeAnswer: legend-engine's, the engine library's and the edge's engine module's
            // (K2, the user's "product root, edge opt-in", 2026-11-18)
            Map.entry("fileLoad", List.of("lite_file_load", "request")),
            Map.entry("remoteMount", List.of("lite_remote_mount", "request")),
            Map.entry("snapStream", List.of("lite_snap_stream", "request")),
            Map.entry("snapCopy", List.of("lite_snap_copy", "request")),
            Map.entry("outputPlan", List.of("lite_output_plan", "request")),
            Map.entry("synthesize", List.of("lite_synthesize", "request")),
            Map.entry("sessionSetup", List.of("lite_session_setup", "databaseType")),
            Map.entry("projectData", List.of("lite_project_data", "model", "databaseType")),
            Map.entry("hostOperations", List.of("lite_host_operations", "databaseType", "operations")),
            Map.entry("warm", List.of("lite_warm_model", "model")),
            // LITE'S OWN API, v1 (the spec's §5, §7; the host train, 2026-11-17): each operation's kind (a/b -> aB), its
            // native entry, the request carried whole; and the held model's two (§7a)
            Map.entry("modelCheck", List.of("lite_model_check", "request")),
            Map.entry("modelElements", List.of("lite_model_elements", "request")),
            Map.entry("queryParse", List.of("lite_query_parse", "request")),
            Map.entry("queryPrint", List.of("lite_query_print", "request")),
            Map.entry("queryType", List.of("lite_query_type", "request")),
            Map.entry("queryPlan", List.of("lite_query_plan", "request")),
            Map.entry("modelCreateClass", List.of("lite_model_create_class", "request")),
            Map.entry("modelCreateAssociation", List.of("lite_model_create_association", "request")),
            Map.entry("modelCreateDataSpace", List.of("lite_model_create_data_space", "request")),
            Map.entry("tsItem", List.of("lite_ts_item", "request")),
            Map.entry("tsStatement", List.of("lite_ts_statement", "request")),
            Map.entry("queryPlanHeld", List.of("lite_query_plan_held", "handle", "request")),
            Map.entry("queryTypeHeld", List.of("lite_query_type_held", "handle", "request"))));


    /** The kinds Python's planner refuses by name ({@code _planner.REFUSED}). */
    static final Set<String> PY_REFUSED = Set.of("authored");

    /** The native names Python spells by a pattern, each with what it expands to. */
    static final Map<String, Set<String>> PY_PATTERNS = Map.of("lite_{kind}_handle",
            Set.of("lite_sdlc_handle", "lite_depot_handle"));

    /** THE BRIDGE: the calls DataCube's hosted code makes of Python ({@code _headless._calls}), each with what it
     *  carries; a call that carries a statement passes it {@code across_the_bridge} -- a statement this session's
     *  planner answered, else refused by name and nothing sent. */
    static final Map<String, String> BRIDGE_CALLS = new TreeMap<>(Map.of(
            "planner", "a planner request (PY_KINDS)",
            "query", "a statement this session's planner answered (across_the_bridge)",
            "statement", "a statement this session's planner answered (across_the_bridge), its values bound",
            "fetch", "an HTTP request; a statement in its body crosses as a query does (across_the_bridge)",
            "engine", "a call of the engine's own routes, answered over a read",
            "digest", "a digest of bytes"));

    /** The bridge's calls that carry a statement: each body passes it {@code across_the_bridge}. */
    static final Set<String> BRIDGE_STATEMENTS = Set.of("query", "statement", "fetch");

    /** The playground's door and field: the one place a request carries SQL. */
    private static final String PLAYGROUND = "authored.text";

    /** A field name that names a statement: declared {@link Kind#AUTHORED_SQL} or refused, nowhere else. */
    private static final Pattern NAMES_SQL = Pattern.compile("(?i).*(sql|statement).*");

    private static Map<String, Door> listed(Door... doors) {
        Map<String, Door> out = new TreeMap<>();
        for (Door d : doors) {
            assertTrue(out.put(d.name(), d) == null, "listed twice: " + d.name());
        }
        return out;
    }

    // ---- the check

    /** Every violation of the closed surface over {@code boundary} (its doors by reflection, its request doors' fields
     *  from {@code boundarySource}), the host operations' source, the tab's adapter's source and the native library's
     *  sources -- each named. */
    static List<String> violations(Class<?> boundary, String boundarySource, String hostOperationsSource,
            String tabSource, String engineSource, List<String> nativeSources) {
        List<String> out = new ArrayList<>();
        // the registry's own rule: SQL at the playground alone, and a name that names a statement nowhere else
        BOUNDARY.forEach((name, d) -> {
            for (Param p : d.params()) {
                sqlRule(out, name + "(" + p.name() + ")", p.name(), p.kind());
            }
            d.fields().forEach((f, k) -> sqlRule(out, name + "." + f, f, k));
        });
        EDGE_BOUNDARY.forEach((name, d) -> {
            for (Param p : d.params()) {
                sqlRule(out, name + "(" + p.name() + ")", p.name(), p.kind());
            }
        });
        HOST_OPERATION_FIELDS.forEach((f, k) -> sqlRule(out, "a host operation's " + f, f, k));

        // the doors: the class's public statics, each listed with its parameters' types
        Map<String, Method> found = new TreeMap<>();
        for (Method m : boundary.getDeclaredMethods()) {
            if (Modifier.isPublic(m.getModifiers()) && Modifier.isStatic(m.getModifiers())) {
                if (found.put(m.getName(), m) != null) {
                    out.add("a door with two signatures: " + m.getName());
                }
            }
        }
        for (String name : found.keySet()) {
            if (!BOUNDARY.containsKey(name)) {
                out.add("a door no row lists: " + boundary.getSimpleName() + "." + name);
            }
        }
        out.addAll(edgeDoorViolations(read(EDGE_BOUNDARY_SOURCE), BOUNDARY));
        for (Door d : BOUNDARY.values()) {
            Method m = found.get(d.name());
            if (m == null) {
                if (!EDGE_DOORS.contains(d.name())) {
                    out.add("a listed door the boundary no longer has: " + d.name());
                }
                continue;
            }
            List<Class<?>> types = d.params().stream().<Class<?>>map(Param::type).toList();
            if (!List.of(m.getParameterTypes()).equals(types)) {
                out.add("a door's parameters differ from its row: " + d.name() + " " + List.of(m.getParameterTypes()));
            }
        }

        // each request door's fields, read from its source
        Map<String, List<String>> bodies = methods(boundarySource);
        Set<String> helpers = privateStatics(boundarySource);
        for (Door d : BOUNDARY.values()) {
            boolean request = d.params().stream().anyMatch(p -> p.kind() == REQUEST);
            if (!request || !bodies.containsKey(d.name())) {
                continue;
            }
            Set<String> read = new TreeSet<>();
            Set<String> admitted = new TreeSet<>();
            for (String body : bodies.get(d.name())) {
                read.addAll(keys(body, bodies, helpers, new java.util.HashSet<>(), Set.of(), Scan.READS));
                admitted.addAll(keys(body, bodies, helpers, new java.util.HashSet<>(), Set.of(), Scan.ADMITS));
            }
            Set<String> both = new TreeSet<>(read);
            both.addAll(admitted);
            compare(out, d.name(), both, d.fields().keySet());
            closed(out, d.name(), read, admitted, d.fields());
        }

        // the host operations' fields
        // (the whole source one body: every helper of it is in it)
        Set<String> opRead = keys(hostOperationsSource, Map.of(), Set.of(), new java.util.HashSet<>(), Set.of(),
                Scan.READS);
        Set<String> opAdmitted = keys(hostOperationsSource, Map.of(), Set.of(), new java.util.HashSet<>(), Set.of(),
                Scan.ADMITS);
        Set<String> opBoth = new TreeSet<>(opRead);
        opBoth.addAll(opAdmitted);
        compare(out, "the host operations", opBoth, HOST_OPERATION_FIELDS.keySet());
        closed(out, "the host operations", opRead, opAdmitted, HOST_OPERATION_FIELDS);

        // the exports: each delegates to the one listed door its row names
        // the product module's entry holds lite's own exports and no edge export, the engine module's legend-engine's
        // routes and nothing else (the user's K2 ruling, 2026-11-18: "Product root, edge opt-in")
        Pattern jsExport = Pattern.compile("@JSExport\\s+public static \\S+ (\\w+)\\(");
        exports(out, "the tab's export", jsExport, List.of(tabSource), TAB_EXPORTS, Map.of(), Map.of());
        exports(out, "the engine module's export", jsExport, List.of(engineSource), Map.of(), Map.of(), ENGINE_EXPORTS);
        exports(out, "the native export", Pattern.compile("@CEntryPoint\\(name = \"(\\w+)\"\\)"), nativeSources,
                NATIVE_EXPORTS, allServices(), NATIVE_EDGE_EXPORTS);
        return out;
    }

    /** Every violation of the server's closed surface: its routes ({@code pureV1Source}'s dispatch), their query
     *  parameters, each route file's request vocabulary ({@code routeFiles}: a file's name to its text) and the HTTP
     *  server's routes ({@code httpSource}). */
    static List<String> serverViolations(String pureV1Source, Map<String, String> routeFiles, String httpSource) {
        List<String> out = new ArrayList<>();
        SERVER_FIELDS.forEach((file, fs) -> fs.forEach((f, k) -> sqlRule(out, file + "." + f, f, k)));
        listedAs(out, "a route", found(pureV1Source, "case \"(/api/[^\"]+)\" ->"), ROUTES.keySet());
        listedAs(out, "a query parameter", found(pureV1Source, "queryParam\\(rawQuery, \"(\\w+)\"\\)"),
                QUERY_PARAMETERS.keySet());
        listedAs(out, "a route file", routeFiles.keySet(), SERVER_FIELDS.keySet());
        routeFiles.forEach((file, text) -> {
            if (SERVER_FIELDS.containsKey(file)) {
                Set<String> internal = INTERNAL_RECEIVERS.getOrDefault(file, Set.of());
                compare(out, file, keys(text, Map.of(), Set.of(), new java.util.HashSet<>(), internal),
                        SERVER_FIELDS.get(file).keySet());
            }
        });
        // the closed route files, as one: a request's object is closed in the file that reads it first (a class's
        // source in ModelChanges, its keys in CreateClass), so a key one admits is admitted for all four
        Set<String> admitted = new TreeSet<>();
        routeFiles.forEach((file, text) -> {
            if (CLOSED_ROUTE_FILES.contains(file)) {
                admitted.addAll(keys(text, Map.of(), Set.of(), new java.util.HashSet<>(), Set.of(), Scan.ADMITS));
            }
        });
        routeFiles.forEach((file, text) -> {
            if (CLOSED_ROUTE_FILES.contains(file) && SERVER_FIELDS.containsKey(file)) {
                Map<String, Kind> declared = SERVER_FIELDS.get(file);
                for (String k : keys(text, Map.of(), Set.of(), new java.util.HashSet<>(), Set.of(), Scan.READS)) {
                    Kind kind = declared.get(k);
                    if (!admitted.contains(k) && kind != INTERNAL && kind != LAMBDA) {
                        out.add(file + " reads the field " + k + ", which none of the closed routes' only(...) lists"
                                + " admits");
                    }
                }
                for (String k : keys(text, Map.of(), Set.of(), new java.util.HashSet<>(), Set.of(), Scan.ADMITS)) {
                    if (declared.get(k) == INTERNAL) {
                        out.add(file + " admits the field " + k + ", which its row names INTERNAL");
                    }
                }
            }
        });
        listedAs(out, "an HTTP route", found(httpSource, "route\\(\"([^\"]+)\""), HTTP_ROUTES.keySet());
        return out;
    }

    /** Every door {@link #UPSTREAM_PROTOCOL} and {@link #CLOSED_ROUTE_FILES} do not name, and every row that names no
     *  such door: the doors are {@code boundary}'s parameters of kind {@link Kind#ROUTE_BODY} ({@code door(param)}) and
     *  the server's route files ({@code routeFiles}) -- each open by upstream's reason, or closed. */
    /** The planner's doors and the edge's together: the open doors live on both (step 2c, 2026-11-17). */
    static Map<String, Door> withEdge() {
        Map<String, Door> out = new TreeMap<>(BOUNDARY);
        out.putAll(EDGE_BOUNDARY);
        return out;
    }

    static List<String> openViolations(Map<String, Door> boundary, Set<String> routeFiles) {
        List<String> out = new ArrayList<>();
        Set<String> open = new TreeSet<>(routeFiles);
        boundary.forEach((name, d) -> d.params().stream().filter(p -> p.kind() == ROUTE_BODY)
                .forEach(p -> open.add(name + "(" + p.name() + ")")));
        for (String o : open) {
            if (!UPSTREAM_PROTOCOL.containsKey(o) && !CLOSED_ROUTE_FILES.contains(o)) {
                out.add("an open door no row names: " + o);
            } else if (UPSTREAM_PROTOCOL.containsKey(o) && CLOSED_ROUTE_FILES.contains(o)) {
                out.add("a door named open and closed: " + o);
            }
        }
        for (String row : UPSTREAM_PROTOCOL.keySet()) {
            if (!open.contains(row)) {
                out.add("UPSTREAM_PROTOCOL names a door that is not open: " + row);
            }
        }
        for (String row : CLOSED_ROUTE_FILES) {
            if (!open.contains(row)) {
                out.add("CLOSED_ROUTE_FILES names a route file the server has not: " + row);
            }
        }
        return out;
    }

    /** A method's signature as the root doors' registry spells it: {@code Class#name(SimpleType, ...)}, a nested
     *  type's class spelled with its enclosing ones ({@code Compiler.ModelSource#text()}). */
    static String signature(Method m) {
        return signature(m.getDeclaringClass(), m.getName(), m.getGenericParameterTypes());
    }

    /** A public constructor's signature: {@code Class#new(SimpleType, ...)}. */
    static String signature(java.lang.reflect.Constructor<?> c) {
        return signature(c.getDeclaringClass(), "new", c.getGenericParameterTypes());
    }

    private static String signature(Class<?> owner, String name, java.lang.reflect.Type[] parameters) {
        String type = owner.getSimpleName();
        for (Class<?> e = owner.getEnclosingClass(); e != null; e = e.getEnclosingClass()) {
            type = e.getSimpleName() + "." + type;
        }
        return type + "#" + name + "(" + String.join(", ", Arrays.stream(parameters).map(t -> t.getTypeName()
                .replaceAll("[\\w$]+\\.", "").replace('$', '.')).toList()) + ")";
    }

    /** {@code c} and every public type nested in it, at any depth: each a door's owner (the C4 audit's M3, 2026-11-13:
     *  a public nested type's public methods and constructors are doors too, and were read by no row). */
    static List<Class<?>> withPublicNested(Class<?> c) {
        List<Class<?>> out = new ArrayList<>(List.of(c));
        for (Class<?> n : c.getDeclaredClasses()) {
            if (Modifier.isPublic(n.getModifiers())) {
                out.addAll(withPublicNested(n));
            }
        }
        return out;
    }

    /** Every violation of the root doors' surface over {@code classes}: each public method listed by its signature,
     *  its kinds one per parameter, none SQL. */
    static List<String> rootViolations(List<Class<?>> classes) {
        return rootViolations(classes, ROOT_DOORS, ROOT_FIELDS);
    }

    /** THE ROOT CLASSES' PUBLIC STATIC FIELDS, each a door (the final audit of 9af16fbe58's J3, 2026-11-14: the census
     *  read their methods and constructors alone), with what it holds. */
    static final Map<String, Kind> ROOT_FIELDS = new TreeMap<>(Map.of(
            // the options with nothing set: no edge, no data store, no feature
            "ExecuteOptions#NONE", OPTION,
            // the refusal's words for a query given no runtime (found by the field check's first run)
            "Compiler#NO_RUNTIME", MESSAGE));

    /** Whether a parameter's type is a query's (J3: "takes a query" derived from the type, not the row's label): a
     *  {@code TypedQuery}, a {@code ValueSpecification} (a lambda is one), a {@code TypedSpec}, or a type holding one
     *  (a list of them). */
    static boolean queryTyped(java.lang.reflect.Type t) {
        if (t instanceof Class<?> c) {
            return TypedQuery.class.isAssignableFrom(c)
                    || com.legend.protocol.spec.ValueSpecification.class.isAssignableFrom(c)
                    || com.legend.compiler.spec.typed.TypedSpec.class.isAssignableFrom(c);
        }
        if (t instanceof java.lang.reflect.ParameterizedType p) {
            return Arrays.stream(p.getActualTypeArguments()).anyMatch(PlannerSurfaceTest::queryTyped);
        }
        if (t instanceof java.lang.reflect.WildcardType w) {
            return Arrays.stream(w.getUpperBounds()).anyMatch(PlannerSurfaceTest::queryTyped);
        }
        return false;
    }

    /** The root doors that take a query BY TYPE: a parameter {@link #queryTyped}. */
    static Set<String> queryTypedDoors(List<Class<?>> classes) {
        Set<String> out = new TreeSet<>();
        for (Class<?> top : classes) {
            for (Class<?> c : withPublicNested(top)) {
                List<java.lang.reflect.Executable> all = new ArrayList<>(Arrays.asList(c.getDeclaredMethods()));
                all.addAll(Arrays.asList(c.getDeclaredConstructors()));
                for (var d : all) {
                    if (Modifier.isPublic(d.getModifiers()) && !d.isSynthetic()
                            && Arrays.stream(d.getGenericParameterTypes()).anyMatch(PlannerSurfaceTest::queryTyped)) {
                        out.add(d instanceof Method m ? signature(m) : signature((java.lang.reflect.Constructor<?>) d));
                    }
                }
            }
        }
        return out;
    }

    /** {@link #rootViolations(List)} over {@code rows} (a door's kinds) and {@code fields} (a public static field's). */
    static List<String> rootViolations(List<Class<?>> classes, Map<String, List<Kind>> rows, Map<String, Kind> fields) {
        List<String> out = new ArrayList<>();
        Set<String> seen = new TreeSet<>();
        for (Class<?> top : classes) {
            for (Class<?> c : withPublicNested(top)) {
                List<java.lang.reflect.Executable> doors = new ArrayList<>();
                for (Method m : c.getDeclaredMethods()) {
                    // a record's own equals, hashCode and toString are no door
                    boolean recordOwn = c.isRecord() && (m.getName().equals("equals") && m.getParameterCount() == 1
                            || (m.getName().equals("hashCode") || m.getName().equals("toString")) && m.getParameterCount() == 0);
                    if (Modifier.isPublic(m.getModifiers()) && !m.isSynthetic() && !m.isBridge() && !recordOwn) {
                        doors.add(m);
                    }
                }
                // a top class's public constructor is a door too (the follow-up audit's G1, 2026-11-14: ExecuteOptions,
                // a record, is constructed by its callers)
                {
                    for (var k : c.getDeclaredConstructors()) {
                        if (Modifier.isPublic(k.getModifiers()) && !k.isSynthetic()) {
                            doors.add(k);
                        }
                    }
                }
                for (java.lang.reflect.Field f : c.getDeclaredFields()) {
                    if (Modifier.isPublic(f.getModifiers()) && Modifier.isStatic(f.getModifiers()) && !f.isSynthetic()
                            && !f.isEnumConstant()) {
                        String key = signature(c, f.getName(), new java.lang.reflect.Type[0]).replace("()", "");
                        Kind kind = fields.get(key);
                        if (kind == null) {
                            out.add("a root field no row lists: " + key);
                        } else if (kind == AUTHORED_SQL) {
                            out.add("a root field that carries SQL: " + key);
                        }
                    }
                }
                for (var d : doors) {
                    String sig = d instanceof Method m ? signature(m) : signature((java.lang.reflect.Constructor<?>) d);
                    seen.add(sig);
                    List<Kind> kinds = rows.get(sig);
                    if (kinds == null) {
                        out.add("a root door no row lists: " + sig);
                    } else if (kinds.size() != d.getParameterCount()) {
                        out.add("a root door's kinds are not one per parameter: " + sig);
                    } else if (kinds.contains(AUTHORED_SQL)) {
                        out.add("a root door that carries SQL: " + sig);
                    } else {
                        // the query, by its TYPE: a row labelling it otherwise is named (J3)
                        java.lang.reflect.Type[] types = d.getGenericParameterTypes();
                        for (int i = 0; i < types.length; i++) {
                            if (queryTyped(types[i]) && kinds.get(i) != LAMBDA) {
                                out.add("a root door's query, by its type, not labelled LAMBDA: " + sig + " #" + i);
                            }
                        }
                    }
                }
            }
        }
        for (String sig : rows.keySet()) {
            if (!seen.contains(sig)) {
                out.add("a listed root door that is gone: " + sig);
            }
        }
        return out;
    }

    /** Every violation of Python's closed surface: its planner protocol ({@code plannerSource}), every native name its
     *  package spells ({@code packageSources}) and the bridge's calls ({@code headlessSource}). */
    static List<String> pythonViolations(String plannerSource, List<String> packageSources, String headlessSource) {
        List<String> out = new ArrayList<>();
        Map<String, List<String>> rows = new TreeMap<>();
        Matcher row = Pattern.compile("(?m)^    '(\\w+)': \\('(lite_\\w+)', lambda m: \\((.*)\\)\\),$")
                .matcher(plannerSource);
        while (row.find()) {
            List<String> r = new ArrayList<>(List.of(row.group(2)));
            Matcher f = Pattern.compile("m\\['(\\w+)'\\]").matcher(row.group(3));
            while (f.find()) {
                r.add(f.group(1));
            }
            rows.put(row.group(1), r);
        }
        listedAs(out, "a Python planner kind", rows.keySet(), PY_KINDS.keySet());
        rows.forEach((kind, r) -> {
            if (PY_KINDS.containsKey(kind) && !PY_KINDS.get(kind).equals(r)) {
                out.add("a Python planner kind's row differs from its listing: " + kind + " " + r);
            }
        });
        // a kind answered by a planner door or by an edge door (NATIVE_EDGE_EXPORTS; step 2c, 2026-11-17)
        Map<String, Door> doors = withEdge();
        Map<String, String> natives = new TreeMap<>(NATIVE_EXPORTS);
        natives.putAll(NATIVE_EDGE_EXPORTS);
        PY_KINDS.forEach((kind, r) -> {
            String door = natives.get(r.get(0));
            if (door == null || !doors.containsKey(door)) {
                out.add("a Python planner kind answered by no listed door: " + kind + " (" + r.get(0) + ")");
            } else if (doors.get(door).params().size() != r.size() - 1) {
                out.add("a Python planner kind's fields are not its door's parameters: " + kind + " -> " + door);
            } else {
                for (int i = 1; i < r.size(); i++) {
                    sqlRule(out, "python " + kind + "." + r.get(i), r.get(i),
                            doors.get(door).params().get(i - 1).kind());
                }
            }
        });
        listedAs(out, "a Python refused kind", found(plannerSource.substring(plannerSource.indexOf("REFUSED")),
                "\\n    '(\\w+)': \""), PY_REFUSED);
        // every native name the package spells
        Set<String> names = new TreeSet<>();
        for (String text : packageSources) {
            names.addAll(found(text, "['\"](lite_[a-z_{}]+)['\"]"));
        }
        for (String name : names) {
            Set<String> expands = PY_PATTERNS.getOrDefault(name, Set.of(name));
            for (String e : expands) {
                if (!NATIVE_EXPORTS.containsKey(e) && !NATIVE_EDGE_EXPORTS.containsKey(e)
                        && !NATIVE_SERVICES.containsKey(e) && !NATIVE_EDGE_SERVICES.containsKey(e)) {
                    out.add("a native name Python spells that no row lists: " + name);
                }
            }
        }
        // the bridge
        String calls = pythonBody(headlessSource, headlessSource.indexOf("def _calls("));
        listedAs(out, "a bridge call", found(calls, "'(\\w+)': self\\._\\w+"), BRIDGE_CALLS.keySet());
        for (String call : BRIDGE_STATEMENTS) {
            int at = headlessSource.indexOf("async def _" + call + "(");
            String body = at < 0 ? "" : pythonBody(headlessSource, at);
            if (!body.contains("across_the_bridge(")) {
                out.add("a bridge call that carries a statement and passes it no across_the_bridge: " + call);
            }
        }
        return out;
    }

    /** A Python function's body: its lines until the next line indented no deeper than its {@code def}. */
    private static String pythonBody(String source, int defAt) {
        int lineStart = source.lastIndexOf('\n', defAt) + 1;
        int indent = defAt - lineStart;
        StringBuilder out = new StringBuilder();
        String[] lines = source.substring(source.indexOf('\n', defAt) + 1).split("\n", -1);
        for (String line : lines) {
            int lead = line.length() - line.stripLeading().length();
            if (!line.isBlank() && lead <= indent) {
                break;
            }
            out.append(line).append('\n');
        }
        return out.toString();
    }

    private static Set<String> found(String source, String regex) {
        Set<String> out = new TreeSet<>();
        Matcher m = Pattern.compile(regex).matcher(source);
        while (m.find()) {
            out.add(m.group(1));
        }
        return out;
    }

    private static void sqlRule(List<String> out, String where, String name, Kind kind) {
        if (kind == AUTHORED_SQL && !where.equals(PLAYGROUND)) {
            out.add("a field that carries SQL outside the playground: " + where);
        }
        if (NAMES_SQL.matcher(name).matches() && kind != AUTHORED_SQL && kind != REFUSED
                && !(kind == PLAN_DATA && PLAN_STATEMENTS.contains(where))) {
            out.add("a field named for a statement, declared " + kind + ": " + where);
        }
    }

    private static void compare(List<String> out, String door, Set<String> read, Set<String> declared) {
        for (String k : read) {
            if (!declared.contains(k)) {
                out.add(door + " reads the field " + k + ", which no row declares"
                        + (NAMES_SQL.matcher(k).matches() ? " (a field that can carry SQL)" : ""));
            }
        }
        for (String k : declared) {
            if (!read.contains(k)) {
                out.add(door + " declares the field " + k + ", which it no longer reads");
            }
        }
    }

    /** THE CLOSURE AND THE READS AGREE (the orchestrator's go of 2026-11-13: every request door closes itself with
     *  {@code only(...)}): every field {@code door} reads is one its {@code only(...)} lists admit -- or one the row
     *  names as the planner's own answer read back ({@code INTERNAL}) or as refused by name ({@code REFUSED}), neither
     *  of which a request may carry. A field read and admitted by none is a key the door reads past its closure. */
    private static void closed(List<String> out, String door, Set<String> read, Set<String> admitted,
            Map<String, Kind> declared) {
        for (String k : read) {
            Kind kind = declared.get(k);
            if (!admitted.contains(k) && kind != INTERNAL && kind != REFUSED) {
                out.add(door + " reads the field " + k + ", which none of its only(...) lists admits");
            }
        }
        for (String k : admitted) {
            Kind kind = declared.get(k);
            if (kind == INTERNAL || kind == REFUSED) {
                out.add(door + " admits the field " + k + ", which its row names " + kind);
            }
        }
    }

    /** {@code found} against {@code listed}, each {@code what} (a route, a parameter, a file) named both ways. */
    private static void listedAs(List<String> out, String what, Set<String> found, Set<String> listed) {
        for (String k : found) {
            if (!listed.contains(k)) {
                out.add(what + " no row lists: " + k + (NAMES_SQL.matcher(k).matches() ? " (named for a statement)"
                        : ""));
            }
        }
        for (String k : listed) {
            if (!found.contains(k)) {
                out.add(what + " listed and gone: " + k);
            }
        }
    }

    private static void exports(List<String> out, String what, Pattern export, List<String> sources,
            Map<String, String> listed, Map<String, String> services, Map<String, String> edge) {
        Set<String> seen = new TreeSet<>();
        for (String source : sources) {
            Matcher m = export.matcher(source);
            while (m.find()) {
                String name = m.group(1);
                seen.add(name);
                String body = bodyAfter(source, m.end());
                Set<String> delegates = new TreeSet<>();
                // a call, or a method reference (Folded.of(Boundary::refusalKinds); step 2c, 2026-11-17)
                Matcher call = Pattern.compile("Boundary(?:\\.(\\w+)\\(|::(\\w+))").matcher(body);
                while (call.find()) {
                    delegates.add(call.group(1) != null ? call.group(1) : call.group(2));
                }
                if (edge.containsKey(name)) {
                    // an edge export reaches its one edge door (EdgeBoundary.<door>, which the pattern reads as well)
                    if (!delegates.equals(Set.of(edge.get(name)))) {
                        out.add(what + " " + name + " delegates to " + delegates + ", not its edge row's "
                                + edge.get(name));
                    } else if (!EDGE_BOUNDARY.containsKey(edge.get(name))) {
                        out.add(what + " " + name + " delegates to an unlisted edge door: " + edge.get(name));
                    }
                } else if (services.containsKey(name)) {
                    if (!delegates.isEmpty()) {
                        out.add(what + " " + name + " is listed as no planner door, and reaches " + delegates);
                    }
                } else if (!listed.containsKey(name)) {
                    out.add(what + " no row lists: " + name + (delegates.isEmpty() ? "" : " (reaches " + delegates
                            + ")"));
                } else if (!delegates.equals(Set.of(listed.get(name)))) {
                    out.add(what + " " + name + " delegates to " + delegates + ", not its row's "
                            + listed.get(name));
                } else if (!BOUNDARY.containsKey(listed.get(name))) {
                    out.add(what + " " + name + " delegates to an unlisted door: " + listed.get(name));
                }
            }
        }
        for (String name : listed.keySet()) {
            if (!seen.contains(name)) {
                out.add(what + " listed and gone: " + name);
            }
        }
        for (String name : services.keySet()) {
            if (!seen.contains(name)) {
                out.add(what + " listed and gone: " + name);
            }
        }
        for (String name : edge.keySet()) {
            if (!seen.contains(name)) {
                out.add(what + " listed and gone: " + name);
            }
        }
    }

    // ---- reading a source

    private static final Pattern METHOD = Pattern.compile(
            "\\n    (public |private )?static [^=;(]*?\\b(\\w+)\\(([^)]*)\\)[^{;]*\\{");

    /** Each static method's bodies, by name. */
    private static Map<String, List<String>> methods(String source) {
        Map<String, List<String>> out = new TreeMap<>();
        Matcher m = METHOD.matcher(source);
        while (m.find()) {
            out.computeIfAbsent(m.group(2), k -> new ArrayList<>()).add(bodyAfter(source, m.end() - 1));
        }
        return out;
    }

    private static Set<String> privateStatics(String source) {
        Set<String> out = new TreeSet<>();
        Matcher m = METHOD.matcher(source);
        while (m.find()) {
            if ("private ".equals(m.group(1))) {
                out.add(m.group(2));
            }
        }
        return out;
    }

    /** The block that opens at or after {@code from}, braces matched. */
    private static String bodyAfter(String source, int from) {
        int start = source.indexOf('{', from);
        int depth = 0;
        for (int i = start; i < source.length(); i++) {
            char c = source.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}' && --depth == 0) {
                return source.substring(start, i + 1);
            }
        }
        throw new IllegalStateException("an unclosed block at " + start);
    }

    private static final Pattern GETTER = Pattern.compile("(\\w*)\\s*\\.(?:get\\w*|has)\\(\\s*\"([A-Za-z_]\\w*)\"");
    private static final Pattern READER = Pattern.compile("\\b[a-z]\\w*\\(\\s*\\w+\\s*,\\s*\"([A-Za-z_]\\w*)\"\\s*\\)");
    private static final Pattern ONLY = Pattern.compile("only\\(\\s*\\w+\\s*,\\s*\"[^\"]*\"((?:\\s*,\\s*\"[^\"]*\")*)\\)");
    private static final Pattern CALL = Pattern.compile("(?<![\\w.])(\\w+)\\(");
    /** An operation's keys, {@code Map.entry("op", List.of("op", ...))}: what {@code HostOperationsJson} admits. */
    private static final Pattern ENTRY = Pattern.compile("Map\\.entry\\(\\s*\"\\w+\"\\s*,\\s*List\\.of\\(([^)]*)\\)\\)");
    /** Lite's API v1 closure, {@code LiteV1Api.read(body, "<what>", Set.of(<optional>), <keys>)}: what the one road's
     *  request admits, its optional keys and its required ones (the held forms' closure; step 2c, 2026-11-17). */
    private static final Pattern LITE_READ = Pattern.compile(
            "\\bread\\(\\s*\\w+\\s*,\\s*\"[^\"]*\"\\s*,\\s*((?:java\\.util\\.)?Set\\.of\\([^)]*\\)(?:\\s*,\\s*\"[^\"]*\")*)\\)");

    /** What a scan collects: the keys a body reads, the keys its {@code only(...)} lists admit, or both. */
    private enum Scan { READS, ADMITS, BOTH }

    /** The keys {@code body} admits or reads, with the private helpers it calls, transitively. */
    private static Set<String> keys(String body, Map<String, List<String>> methods, Set<String> helpers,
            Set<String> seen) {
        return keys(body, methods, helpers, seen, Set.of(), Scan.BOTH);
    }

    private static Set<String> keys(String body, Map<String, List<String>> methods, Set<String> helpers,
            Set<String> seen, Set<String> internal) {
        return keys(body, methods, helpers, seen, internal, Scan.BOTH);
    }

    /** {@link #keys(String, Map, Set, Set)}, a key read through one of {@code internal}'s variables as
     *  {@code variable.key}. */
    private static Set<String> keys(String body, Map<String, List<String>> methods, Set<String> helpers,
            Set<String> seen, Set<String> internal, Scan scan) {
        Set<String> out = new TreeSet<>();
        if (scan != Scan.ADMITS) {
            Matcher get = GETTER.matcher(body);
            while (get.find()) {
                out.add(internal.contains(get.group(1)) ? get.group(1) + "." + get.group(2) : get.group(2));
            }
            Matcher reader = READER.matcher(body);
            while (reader.find()) {
                out.add(reader.group(1));
            }
        }
        if (scan != Scan.READS) {
            for (Pattern admits : List.of(ONLY, ENTRY, LITE_READ)) {
                Matcher only = admits.matcher(body);
                while (only.find()) {
                    Matcher key = Pattern.compile("\"([^\"]*)\"").matcher(only.group(1));
                    while (key.find()) {
                        out.add(key.group(1));
                    }
                }
            }
        }
        Matcher call = CALL.matcher(body);
        while (call.find()) {
            String c = call.group(1);
            if (helpers.contains(c) && seen.add(c)) {
                for (String b : methods.get(c)) {
                    out.addAll(keys(b, methods, helpers, seen, internal, scan));
                }
            }
        }
        return out;
    }

    private static String read(String path) {
        try {
            return Files.readString(SourceFiles.file(path), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<String> nativeSources() {
        List<String> out = new ArrayList<>();
        // the edge's native entries too (the separation census's A2, 2026-11-17: SavedQueriesHome moved there; it calls
        // the boundary's surface as before)
        for (var f : SourceFiles.under("native/src/main/java/com/legend/nativelib",
                "native/src/edge/java/com/legend/edge/nativelib")) {
            if (f.getFileName().toString().endsWith(".java")) {
                try {
                    out.add(Files.readString(f, StandardCharsets.UTF_8));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        assertTrue(out.size() >= 4, "the native library's sources read: " + out.size());
        return out;
    }

    private static final String BOUNDARY_SOURCE = "wasm/src/main/java/planner/Boundary.java";
    private static final String HOST_OPERATIONS_SOURCE = "wasm/src/main/java/planner/HostOperationsJson.java";
    // the product module's entry, and the engine module's (the user's K2 ruling, 2026-11-18: the tab's entry was
    // com.legend.edge.wasm.TabExports from F's census line A1, 2026-11-17, until its four legend-engine routes left it)
    private static final String TAB_SOURCE = "wasm/src/main/java/planner/TabExports.java";
    private static final String ENGINE_SOURCE = "wasm/src/edge/java/com/legend/edge/wasm/EngineExports.java";

    // ---- the tests

    /** The surface is closed: every door listed with its fields' kinds, no field that can carry SQL but the
     *  playground's, every export a listed door's or a listed service. */
    @Test
    void thePlannerSurfaceIsClosed() {
        assertEquals(List.of(), violations(planner.Boundary.class, read(BOUNDARY_SOURCE), read(HOST_OPERATIONS_SOURCE),
                read(TAB_SOURCE), read(ENGINE_SOURCE), nativeSources()), "the planner surface is not closed");
    }

    /** The check names a listed door whose request reads a statement, and a door no row lists
     *  ({@code planner.PlantedBoundary}, a test class planted for this alone). */
    @Test
    void theSurfaceRefusesAPlantedDoor() {
        List<String> found = violations(com.legend.planner.PlantedBoundary.class,
                read("core/src/test/java/com/legend/planner/PlantedBoundary.java"), read(HOST_OPERATIONS_SOURCE),
                read(TAB_SOURCE), read(ENGINE_SOURCE), nativeSources());
        assertTrue(found.contains("snapCopy reads the field sql, which no row declares (a field that can carry SQL)"),
                String.join("\n", found));
        assertTrue(found.contains("a door no row lists: PlantedBoundary.runSql"), String.join("\n", found));
    }

    /** The check names a field a door reads past its closure (2026-11-13: every request door closes itself with
     *  {@code only(...)}): the boundary's source with fileLoad's file left open, and the host operations' with a
     *  relation's {@code convert} left out of its keys, each spliced -- every field read and admitted by no
     *  {@code only(...)} named, and nothing else. */
    @Test
    void aFieldReadPastItsDoorsClosureIsNamed() {
        String boundary = read(BOUNDARY_SOURCE);
        String open = "        only(file, \"a host's file\", \"name\", \"digest\", \"size\", \"format\");\n";
        assertTrue(boundary.contains(open), "the splice's anchor");
        String ops = read(HOST_OPERATIONS_SOURCE);
        String relation = "List.of(\"op\", \"kind\", \"target\", \"replace\", \"convert\", \"from\")";
        assertTrue(ops.contains(relation), "the splice's anchor");
        List<String> found = violations(planner.Boundary.class, boundary.replace(open, ""),
                ops.replace(relation, "List.of(\"op\", \"kind\", \"target\", \"replace\", \"from\")"),
                read(TAB_SOURCE), read(ENGINE_SOURCE), nativeSources());
        assertEquals(List.of("fileLoad reads the field digest, which none of its only(...) lists admits",
                "fileLoad reads the field format, which none of its only(...) lists admits",
                "fileLoad reads the field name, which none of its only(...) lists admits",
                "fileLoad reads the field size, which none of its only(...) lists admits",
                "the host operations reads the field convert, which none of its only(...) lists admits"), found);
    }

    // ---- each host operation held to its own keys (the C4 audit's M3, 2026-11-13: the census compared the whole
    // file's reads with the union of every operation's keys, so an arm reading another operation's key passed)

    private static final Pattern ARM = Pattern.compile("\\n {12}case \"(\\w+)\" ->");
    private static final Pattern OP_ENTRY = Pattern.compile("Map\\.entry\\(\\s*\"(\\w+)\"\\s*,\\s*List\\.of\\(([^)]*)\\)\\)");
    private static final Pattern READ_ON_O = Pattern.compile("\\b\\w+\\(\\s*o\\s*,\\s*\"(\\w+)\"\\s*\\)|\\bo\\.(?:get\\w*|has)\\(\\s*\"(\\w+)\"");
    private static final Pattern HELPER_ON_O = Pattern.compile("\\b(\\w+)\\(\\s*o\\s*\\)");

    /** What each operation's arm reads of its own object, and what its KEYS entry admits, compared: each finding named.
     *  An arm that throws (an operation refused by name) reads nothing and declares nothing. */
    static List<String> hostOperationKeys(String source) {
        int sw = source.indexOf("return switch (op) {");
        int end = source.indexOf("\n            default ->", sw);
        assertTrue(sw > 0 && end > sw, "the operations' switch is read");
        Map<String, String> arms = new TreeMap<>();
        Matcher arm = ARM.matcher(source.substring(sw, end));
        List<int[]> at = new ArrayList<>();
        List<String> ops = new ArrayList<>();
        while (arm.find()) {
            at.add(new int[] {arm.start(), arm.end()});
            ops.add(arm.group(1));
        }
        String body = source.substring(sw, end);
        for (int i = 0; i < ops.size(); i++) {
            arms.put(ops.get(i), body.substring(at.get(i)[1], i + 1 < ops.size() ? at.get(i + 1)[0] : body.length()));
        }
        Map<String, Set<String>> declared = new TreeMap<>();
        Matcher entry = OP_ENTRY.matcher(source);
        while (entry.find()) {
            Set<String> keys = new TreeSet<>();
            Matcher key = Pattern.compile("\"([^\"]*)\"").matcher(entry.group(2));
            while (key.find()) {
                keys.add(key.group(1));
            }
            declared.put(entry.group(1), keys);
        }
        Map<String, List<String>> helpers = methods(source);
        List<String> out = new ArrayList<>();
        arms.forEach((op, text) -> {
            if (text.strip().startsWith("throw")) {
                if (declared.containsKey(op)) {
                    out.add(op + ": refused by name, yet it declares keys");
                }
                return;
            }
            Set<String> read = new TreeSet<>(List.of("op"));
            List<String> scanned = new ArrayList<>(List.of(text));
            Matcher helper = HELPER_ON_O.matcher(text);
            while (helper.find()) {
                scanned.addAll(helpers.getOrDefault(helper.group(1), List.of()));
            }
            for (String s : scanned) {
                Matcher r = READ_ON_O.matcher(s);
                while (r.find()) {
                    read.add(r.group(1) != null ? r.group(1) : r.group(2));
                }
            }
            Set<String> keys = declared.get(op);
            if (keys == null) {
                out.add(op + ": its arm reads " + read + ", and it declares no keys");
            } else if (!keys.equals(read)) {
                out.add(op + ": its arm reads " + read + ", its keys are " + keys);
            }
        });
        declared.keySet().stream().filter(op -> !arms.containsKey(op)).forEach(op -> out.add(op + ": keys, no arm"));
        return out;
    }

    @Test
    void eachHostOperationReadsExactlyItsOwnKeys() {
        assertEquals(List.of(), hostOperationKeys(read(HOST_OPERATIONS_SOURCE)));
    }

    /** The check bites: an arm reading a key its operation does not declare, an operation whose keys are taken out, and
     *  one whose keys admit what its arm never reads, each named. */
    @Test
    void aHostOperationReadPastItsOwnKeysIsNamed() {
        String ops = read(HOST_OPERATIONS_SOURCE);
        String drop = "case \"drop\" -> new HostOperation.Drop(kind(string(o, \"kind\")), name(object(o, \"target\")));";
        String count = "java.util.Map.entry(\"count\", List.of(\"op\", \"from\")),";
        String platform = "java.util.Map.entry(\"platform\", List.of(\"op\")),";
        assertTrue(ops.contains(drop) && ops.contains(count) && ops.contains(platform), "the splices' anchors");
        String planted = ops.replace(drop, drop.replace("kind(string(o, \"kind\"))", "kind(string(o, \"from\"))"))
                .replace(count, "")
                .replace(platform, "java.util.Map.entry(\"platform\", List.of(\"op\", \"planted\")),");
        assertEquals(List.of("count: its arm reads [from, op], and it declares no keys",
                "drop: its arm reads [from, op, target], its keys are [kind, op, target]",
                "platform: its arm reads [op], its keys are [op, planted]"), hostOperationKeys(planted));
    }

    /** The check names an export no row lists, on the tab's adapter and on the native library. */
    @Test
    void theSurfaceRefusesAPlantedExport() {
        String tab = read(TAB_SOURCE).replace("    @JSExport\n    public static String zoneProbe(", """
                    @JSExport
                    public static String runSqlOrError(String text) {
                        return Folded.of(() -> Boundary.authored(text));
                    }

                    @JSExport
                    public static String zoneProbe(""");
        List<String> natives = new ArrayList<>(nativeSources());
        natives.add("""
                @CEntryPoint(name = "lite_run_sql")
                static CCharPointer runSql(IsolateThread thread, CCharPointer sql) {
                    return answer(Folded.of(() -> Boundary.authored(text(sql))));
                }
                """);
        List<String> found = violations(planner.Boundary.class, read(BOUNDARY_SOURCE), read(HOST_OPERATIONS_SOURCE),
                tab, read(ENGINE_SOURCE), natives);
        assertEquals(List.of("the tab's export no row lists: runSqlOrError (reaches [authored])",
                "the native export no row lists: lite_run_sql (reaches [authored])"), found);
    }

    /** The product module's entry holds no legend-engine route, and the engine module's no product export (the user's
     *  K2 ruling, 2026-11-18): an edge route planted back in the tab's adapter, and a lite operation planted in the
     *  engine module's entry, are each named. */
    @Test
    void eachModuleHoldsItsOwnExportsAlone() {
        String anchor = "    @JSExport\n    public static String zoneProbe(";
        String tab = read(TAB_SOURCE);
        assertTrue(tab.contains(anchor), "the splice's anchor");
        String plantedTab = tab.replace(anchor, """
                    @JSExport
                    public static String pureV1OrError(String path, String rawQuery, String body) {
                        return Folded.http(() -> EdgeBoundary.pureV1(path, rawQuery, body));
                    }

                    @JSExport
                    public static String zoneProbe(""");
        String engine = read(ENGINE_SOURCE);
        String engineAnchor = "    /** TeaVM's entry point";
        assertTrue(engine.contains(engineAnchor), "the splice's anchor");
        String plantedEngine = engine.replace(engineAnchor, """
                    @JSExport
                    public static String queryPlanOrError(String request) {
                        return Folded.of(() -> Boundary.queryPlan(request));
                    }

                    /** TeaVM's entry point""");
        List<String> found = violations(planner.Boundary.class, read(BOUNDARY_SOURCE), read(HOST_OPERATIONS_SOURCE),
                plantedTab, plantedEngine, nativeSources());
        assertEquals(List.of("the tab's export no row lists: pureV1OrError (reaches [pureV1])",
                "the engine module's export no row lists: queryPlanOrError (reaches [queryPlan])"), found);
    }

    private static final List<String> SERVER_FILES = List.of("LiteV1Api.java", "TestDataRoutes.java",
            "ModelChanges.java", "ModelInput.java", "CreateClass.java", "CreateAssociation.java",
            "CreateDataSpace.java");

    /** The server's route files by name. Phase D's D1.0b (2026-11-12) moved pure/v1's upstream routes and
     *  TestDataRoutes to the compatibility edge ({@code com.legend.edge}): a file is read where it lives, and pure/v1's
     *  one surface -- the product's {@code LiteV1Api} and the edge's {@code PureV1Routes}, which it hands upstream's
     *  paths -- is read as the one file it was (merged with C4's surface check, 2026-11-15). */
    private static Map<String, String> routeFiles() {
        Map<String, String> out = new TreeMap<>();
        for (String f : SERVER_FILES) {
            String server = "core/src/main/java/com/legend/server/" + f;
            out.put(f, SourceFiles.has(server) ? read(server) : read("core/src/main/java/com/legend/edge/" + f));
        }
        // W8 (docs/records/d-plan-2026-11-16.md, 2026-11-16): the host answer halves (arrowPlan, jsonPlan, jsonAnswer)
        // moved to the edge's HostAnswers; read as part of the same surface, so its planned.* reads stay censused
        // lite's API v1 (the HOST stream, 2026-11-17, the user's go): the operations LiteV1Api.route calls,
        // LiteV1Planning's, read as part of the same surface -- unread by this census until then
        // and pure/v1's ExecuteInput reader, edge/ExecuteInputs (moved there by B7, 1898bc0ddb, 2026-11-17: its reads --
        // body, multiplicity, lowerBound, upperBound, value -- left this census's surface and their rows stood unread;
        // read again here, 2026-11-17, the HOST stream)
        out.put("LiteV1Api.java", out.get("LiteV1Api.java") + "\n"
                + read("core/src/main/java/com/legend/server/LiteV1Planning.java") + "\n"
                + read("core/src/main/java/com/legend/edge/PureV1Routes.java") + "\n"
                + read("core/src/main/java/com/legend/edge/ExecuteInputs.java") + "\n"
                + read("core/src/main/java/com/legend/edge/HostAnswers.java"));
        return out;
    }

    private static final String HTTP_SOURCE = "core/src/main/java/com/legend/server/LegendHttpServer.java";

    /** The server's HTTP routes as one source: the product's ({@code LegendHttpServer}'s {@code route(...)}s) and the
     *  compatibility edge's mount ({@code edge.EdgeServer.UPSTREAM}), each of the edge's routes read from its real
     *  declaration -- the mount asked for its routes and each route for its prefix, as the server itself registers them
     *  ({@code LegendHttpServer}: {@code route(module.prefix(), ...)}) -- and written as a route of the one surface
     *  (phase D's D1.0b moved them, 2026-11-12; read so since the D part 1 audit's S8, 2026-11-15: a regex over
     *  {@code EdgeServer}'s text missed a prefix spelled any other way). */
    private static String httpSource() {
        StringBuilder edge = new StringBuilder();
        for (com.legend.server.LegendHttpServer.Routes r : com.legend.edge.EdgeServer.UPSTREAM.routes(
                new com.legend.server.LegendHttpServer.Context(com.legend.server.LegendHttpServer.NO_SOURCES, null,
                        null))) {
            edge.append("\n        route(\"").append(r.prefix()).append("\", edge);");
        }
        return read(HTTP_SOURCE) + edge;
    }

    /** The server's surface is closed: every route listed, every key a route file reads declared with its kind, no
     *  field that carries SQL but the plan half's own statement read back. */
    @Test
    void theServersSurfaceIsClosed() {
        Map<String, String> files = routeFiles();
        assertEquals(List.of(), serverViolations(files.get("LiteV1Api.java"), files, httpSource()),
                "the server's surface is not closed");
    }

    /** Lite's own routes, each closed over exactly its keys; a route whose closure is removed, widened, given an
     *  optional key, or a new lite route, is named (lite's API v1, 2026-11-17: the closures are its read(body, ...)). */
    @Test
    void liteRoutesAreEachClosedOrOpenByTheirReason() {
        String source = routeFiles().get("LiteV1Api.java");
        assertEquals(List.of(), liteRouteViolations(source, LITE_ROUTES));
        String closure = "read(body, \"a ts/item request\", java.util.Set.of(), \"text\");";
        assertTrue(source.contains(closure), "the splices' anchor");
        String unclosed = source.replace(closure, "request(body);");
        String widened = source.replace(closure, "read(body, \"a ts/item request\", java.util.Set.of(), \"text\", \"sql\");");
        String optional = source.replace(closure, "read(body, \"a ts/item request\", java.util.Set.of(\"sql\"), \"text\");");
        String added = source.replace("case \"/api/lite/v1/ts/item\" ->",
                "case \"/api/lite/v1/ts/planted\" -> tsItem(body);\n            case \"/api/lite/v1/ts/item\" ->");
        assertEquals(List.of("a closed lite route whose request is not closed over its keys: /api/lite/v1/ts/item"
                + " (a ts/item request is read by no read(body, ...))"), liteRouteViolations(unclosed, LITE_ROUTES));
        assertEquals(List.of("a closed lite route whose request is not closed over its keys: /api/lite/v1/ts/item"
                + " (a ts/item request closes [text, sql], optional [])"), liteRouteViolations(widened, LITE_ROUTES));
        assertEquals(List.of("a closed lite route whose request is not closed over its keys: /api/lite/v1/ts/item"
                + " (a ts/item request closes [text], optional [sql])"), liteRouteViolations(optional, LITE_ROUTES));
        assertEquals(List.of("a lite route no row names: /api/lite/v1/ts/planted"),
                liteRouteViolations(added, LITE_ROUTES));
    }

    /** The check names a route no row lists, a request field that carries SQL, and an HTTP route no row lists. */
    @Test
    void theServersSurfaceRefusesAPlantedRoute() {
        Map<String, String> files = routeFiles();
        String pureV1 = files.get("LiteV1Api.java").replace(
                "            case \"/api/lite/v1/model/check\" ->",
                "            case \"/api/lite/v1/runSql\" -> runSql(LiteV1Api.request(body).getString(\"sql\"));\n"
                        + "            case \"/api/lite/v1/model/check\" ->");
        files.put("LiteV1Api.java", pureV1);
        String http = httpSource().replace("        route(\"/health\",",
                "        route(\"/api/lite/v1/sql\", exchange -> { });\n        route(\"/health\",");
        assertEquals(List.of("a route no row lists: /api/lite/v1/runSql (named for a statement)",
                "LiteV1Api.java reads the field sql, which no row declares (a field that can carry SQL)",
                "an HTTP route no row lists: /api/lite/v1/sql (named for a statement)"),
                serverViolations(pureV1, files, http));
    }

    /** The open doors are named, each by its reason: every route body and every route file is open by
     *  {@link #UPSTREAM_PROTOCOL}'s reason or closed ({@link #CLOSED_ROUTE_FILES}), and each row names such a door. */
    @Test
    void theOpenDoorsAreNamedByTheirReason() {
        assertEquals(List.of(), openViolations(withEdge(), routeFiles().keySet()), "an open door is not named");
    }

    /** The check names a door planted with a route's body and a route file planted beside the listed ones, and a row
     *  whose door is gone (the boundary without {@code executePlan}). */
    @Test
    void anOpenDoorNoRowNamesIsNamed() {
        Map<String, Door> boundary = withEdge();
        boundary.put("runBody", door("runBody", p("body", ROUTE_BODY)));
        boundary.remove("executePlan");
        Set<String> files = new TreeSet<>(routeFiles().keySet());
        files.add("PlantedRoutes.java");
        assertEquals(List.of("an open door no row names: PlantedRoutes.java",
                "an open door no row names: runBody(body)",
                "UPSTREAM_PROTOCOL names a door that is not open: executePlan(body)"),
                openViolations(boundary, files));
    }

    /** The check names a field a closed route file reads past its closure: CreateDataSpace's source spliced with its
     *  data space's {@code title} left out of its {@code only(...)} -- that field named, and nothing else. */
    @Test
    void aFieldAClosedRouteReadsPastItsClosureIsNamed() {
        Map<String, String> files = routeFiles();
        String closure = "\"name\", \"title\", \"description\", \"classes\");";
        assertTrue(files.get("CreateDataSpace.java").contains(closure), "the splice's anchor");
        files.put("CreateDataSpace.java", files.get("CreateDataSpace.java").replace(closure,
                "\"name\", \"description\", \"classes\");"));
        assertEquals(List.of("CreateDataSpace.java reads the field title, which none of the closed routes' only(...)"
                + " lists admits"),
                serverViolations(files.get("LiteV1Api.java"), files, httpSource()));
    }

    /** The root doors are closed: every public method of the five listed, by signature, its parameters' kinds. */
    @Test
    void theRootDoorsAreClosed() {
        assertEquals(List.of(), rootViolations(ROOT_CLASSES), "the root doors are not closed");
    }

    /** Every root door that takes a query names what it does with an executeInDb's SQL text ({@link QueryRoad}). */
    @Test
    void everyRootDoorThatTakesAQueryNamesItsRoad() {
        assertEquals(List.of(), queryRoadViolations(ROOT_DOORS, QUERY_ROADS));
        // planted: a new door taking a query, with no road, is named; a road whose door is gone is named
        Map<String, List<Kind>> planted = new TreeMap<>(ROOT_DOORS);
        planted.put("Compiler#lowerRaw(ValueSpecification, ModelContext)", List.of(LAMBDA, MODEL));
        planted.put("TypedQuery#lower(String, boolean)", List.of(NAME, OPTION));
        planted.remove("Compiler#parseQuery(String)");
        assertEquals(List.of("a root door that takes a query names no road: Compiler#lowerRaw(ValueSpecification,"
                + " ModelContext)", "a root door that takes a query names no road: TypedQuery#lower(String, boolean)",
                "a road for no root door that takes a query: Compiler#parseQuery(String)"),
                queryRoadViolations(planted, QUERY_ROADS));
    }

    /** Each {@link QueryRoad#REFUSES_RAW_SQL} door, driven with a query that reads an executeInDb's SQL text, refuses it
     *  by name before it plans or runs anything (no session is touched: each is handed none). The drivers are one per
     *  such door, and a door added to the road without its driver is named. */
    @Test
    void everyRefusingRootDoorRefusesAnExecuteInDbsRead() {
        String model = com.legend.testbackend.StorelessRuntime.with("", com.legend.database.Databases.PLATFORM);
        String runtime = com.legend.testbackend.StorelessRuntime.RUNTIME;
        String query = "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType.DuckDB);\n"
                + "meta::relational::metamodel::execute::executeInDb('select 7 as A', $c).columnNames;}";
        com.legend.compiler.element.ModelContext ctx = Compiler.compileModel(model);
        java.util.function.Supplier<TypedQuery> typed = () -> Compiler.query(ctx, query);
        java.util.function.Supplier<com.legend.protocol.spec.ValueSpecification> resolved = () -> Compiler.resolveQuery(
                ((com.legend.protocol.spec.LambdaFunction) Compiler.parseQuery(query)).body(),
                com.legend.model.ImportScope.empty(), ctx);
        com.legend.exec.ProductRun.Establish declared = com.legend.exec.ProductRun.Establish.DECLARED_SETUP;
        Map<String, org.junit.jupiter.api.function.Executable> drivers = new TreeMap<>(Map.ofEntries(
                Map.entry("Compiler#lowerResolved(ValueSpecification, SpecCompiler, String, String)",
                        () -> Compiler.lowerResolved(resolved.get(), typed.get().specs(), runtime, null)),
                Map.entry("TypedQuery#plan(String)", () -> typed.get().plan(runtime)),
                Map.entry("TypedQuery#executionPlan(String)", () -> typed.get().executionPlan(runtime)),
                // (TypedQuery#executionPlan(String, Set<Feature>): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
                Map.entry("TypedQuery#projectPlan(String)", () -> typed.get().projectPlan(runtime)),
                Map.entry("TypedQuery#plan(String, PlanStyle)",
                        () -> typed.get().plan(runtime, com.legend.edge.PureText.EDGE_CONNECTION)),
                Map.entry("TypedQuery#executionPlan(String, PlanStyle)",
                        () -> typed.get().executionPlan(runtime, com.legend.edge.PureText.EDGE_CONNECTION)),
                Map.entry("TypedQuery#projectPlan(String, PlanStyle)",
                        () -> typed.get().projectPlan(runtime, com.legend.edge.PureText.EDGE_CONNECTION)),
                Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                        + " PlanStyle, Output, int)", () -> Execution.run(typed.get(), runtime, null, null,
                        declared, com.legend.edge.PureText.EDGE_CONNECTION, null, 1)),
                Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, PlanStyle, Output)",
                        () -> Execution.runOnProjectDatabases(typed.get(), runtime, null,
                                com.legend.edge.PureText.EDGE_CONNECTION, null)),
                Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                        + " Output)", () -> Execution.run(typed.get(), runtime, null, null, declared, null)),
                Map.entry("Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,"
                        + " Output, int)", () -> Execution.run(typed.get(), runtime, null, null, declared, null, 1)),
                // (Execution#run(TypedQuery, String, SessionSource, PlanSessions.Source, ProductRun.Establish,
                // Set<Feature>, Output, int): deleted 2026-12-06, B1b of the one-edition program -- the carriers of legend-engine's flags deleted, the flags settled by the type-checker)
                Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output)",
                        () -> Execution.run(model, query, runtime, null, null, null)),
                Map.entry("Execution#run(String, String, String, SessionSource, PlanSessions.Source, Output, int)",
                        () -> Execution.run(model, query, runtime, null, null, null, 1)),
                Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, Output)",
                        () -> Execution.runOnProjectDatabases(typed.get(), runtime, null)),
                Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Output)",
                        () -> Execution.runOnProjectDatabases(typed.get(), runtime, null, null)),
                Map.entry("Execution#runOnProjectDatabases(TypedQuery, String, String, Map<String, ?>, Output)",
                        () -> Execution.runOnProjectDatabases(typed.get(), runtime, null, Map.of(), null))));
        Set<String> refusing = new TreeSet<>();
        QUERY_ROADS.forEach((sig, road) -> {
            if (road == QueryRoad.REFUSES_RAW_SQL) {
                refusing.add(sig);
            }
        });
        assertEquals(refusing, drivers.keySet(), "a refusing door without its driver, or a driver for no such door");
        drivers.forEach((sig, driver) -> {
            com.legend.error.NotImplementedException refused = org.junit.jupiter.api.Assertions.assertThrows(
                    com.legend.error.NotImplementedException.class, driver, sig);
            assertTrue(refused.getMessage().startsWith("an executeInDb's SQL in a query: "), sig + ": "
                    + refused.getMessage());
        });
    }

    /** The check names a public method of a root door no row lists ({@code planner.PlantedRootDoor}, a test class
     *  planted for this alone): a door that takes a statement, and a {@code lower(String, boolean)} as TypedQuery's
     *  was (gone with the user's ruling of 2026-11-13, option (b)) -- re-added, it is named. */
    @Test
    void theRootDoorsRefuseAPlantedDoor() {
        List<String> found = rootViolations(List.of(com.legend.planner.PlantedRootDoor.class));
        // a public static field is a door, and a query is known by its type, whatever a row labels it (J3)
        assertTrue(found.contains("a root field no row lists: PlantedRootDoor#PLANTED_SQL"), found.toString());
        Map<String, List<Kind>> mislabelled = new TreeMap<>(ROOT_DOORS);
        mislabelled.put("PlantedRootDoor#typed(ValueSpecification)", List.of(NAME));
        assertTrue(rootViolations(List.of(com.legend.planner.PlantedRootDoor.class), mislabelled, ROOT_FIELDS).contains(
                "a root door's query, by its type, not labelled LAMBDA: PlantedRootDoor#typed(ValueSpecification) #0"));
        assertTrue(queryRoadViolations(mislabelled, QUERY_ROADS, queryTypedDoors(List.of(
                com.legend.planner.PlantedRootDoor.class))).contains(
                "a root door that takes a query names no road: PlantedRootDoor#typed(ValueSpecification)"));
        assertTrue(found.contains("a root door no row lists: PlantedRootDoor#runSql(String)"), found.toString());
        assertTrue(found.contains("a root door no row lists: PlantedRootDoor#lower(String, boolean)"),
                found.toString());
        // a public nested type's constructor and method are doors too (the C4 audit's M3, 2026-11-13)
        assertTrue(found.contains("a root door no row lists: PlantedRootDoor.Statement#new(String)"), found.toString());
        assertTrue(found.contains("a root door no row lists: PlantedRootDoor.Statement#sql()"), found.toString());
    }

    private static List<String> pythonPackage() {
        List<String> out = new ArrayList<>();
        for (var f : SourceFiles.under("python/legend_lite")) {
            if (f.getFileName().toString().endsWith(".py")) {
                try {
                    out.add(Files.readString(f, StandardCharsets.UTF_8));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        assertTrue(out.size() > 10, "Python's package read: " + out.size());
        return out;
    }

    private static final String PY_PLANNER = "python/legend_lite/_planner.py";
    private static final String PY_HEADLESS = "python/legend_lite/_headless.py";
    private static final String PY_LIBRARY = "python/legend_lite/_library.py";

    /** The native exports Python's run frame lets through (its {@code _NOT_PLANNING}) that are NO service: each named,
     *  by its reason. Shrink-only, each entry dated (the C4 audit's M3, 2026-11-13). */
    static final Map<String, String> PY_NOT_PLANNING_EXEMPT = Map.of(
            // 2026-11-13: a held model let go plans nothing, and a finalizer may let one go at any point, a run's included
            "lite_release_model", "a held model let go: a finalizer's, at any point");

    /** The native exports Python's own library code calls past {@code Library.call} (its memory's), so never through
     *  the run frame's check. */
    static final Set<String> PY_DIRECT = Set.of("lite_free", "lite_unfreed");

    /** {@code _NOT_PLANNING}'s names, as _library.py writes its frozenset. */
    static Set<String> pyNotPlanning(String library) {
        Matcher m = Pattern.compile("_NOT_PLANNING = frozenset\\(\\{([^}]*)\\}\\)", Pattern.DOTALL).matcher(library);
        assertTrue(m.find(), "_NOT_PLANNING is read");
        Set<String> out = new TreeSet<>();
        Matcher name = Pattern.compile("'([^']*)'").matcher(m.group(1));
        while (name.find()) {
            out.add(name.group(1));
        }
        return out;
    }

    /** Python's run frame lets through exactly the native library's services and the named exemptions: a planner
     *  entry added to {@code _NOT_PLANNING} (a planner asked inside a run, unrefused) is named, and so is a service the
     *  frame would refuse. */
    @Test
    void pythonsNotPlanningIsTheServicesAndTheNamedExemptions() {
        Set<String> expected = new TreeSet<>(NATIVE_SERVICES.keySet());
        expected.removeAll(PY_DIRECT);
        expected.addAll(PY_NOT_PLANNING_EXEMPT.keySet());
        assertEquals(expected, pyNotPlanning(read(PY_LIBRARY)));
        // the check bites: a planner entry let through is named
        String planted = read(PY_LIBRARY).replace("'lite_release_model',", "'lite_release_model', 'lite_plan_json_held',");
        assertTrue(pyNotPlanning(planted).contains("lite_plan_json_held"), "the splice's anchor");
        assertTrue(!expected.equals(pyNotPlanning(planted)));
    }

    /** Python's surface is closed: every planner kind a listed native export's, its fields its door's parameters;
     *  every native name the package spells listed; every bridge call listed, a statement's across the bridge. */
    @Test
    void pythonsSurfaceIsClosed() {
        assertEquals(List.of(), pythonViolations(read(PY_PLANNER), pythonPackage(), read(PY_HEADLESS)),
                "Python's planner surface is not closed");
    }

    /** The check names a planner kind no row lists, a native name no row lists, a bridge call no row lists, and a
     *  statement-carrying bridge call that skips the bridge's check. */
    @Test
    void pythonsSurfaceRefusesAPlantedKindAndCall() {
        String planner = read(PY_PLANNER).replace("    'warm': (", "    'runSql': ('lite_run_sql', lambda m: (m['sql'],)),\n"
                + "    'warm': (");
        String headless = read(PY_HEADLESS).replace("'engine': self._engine}", "'engine': self._engine,"
                + " 'run': self._run}").replace("statement = across_the_bridge(sql, \"the hosted DataCube's query\","
                + " self._answered)", "statement = sql");
        List<String> found = pythonViolations(planner, pythonPackage(), headless);
        assertEquals(List.of("a Python planner kind no row lists: runSql (named for a statement)",
                "a bridge call no row lists: run",
                "a bridge call that carries a statement and passes it no across_the_bridge: query"), found);
    }

    /** The registry's own rule bites: a field declared SQL away from the playground is named. */
    @Test
    void aFieldDeclaredSqlAwayFromThePlaygroundIsNamed() {
        List<String> out = new ArrayList<>();
        sqlRule(out, "snapCopy.sql", "sql", AUTHORED_SQL);
        sqlRule(out, "snapCopy.statement", "statement", NAME);
        assertEquals(List.of("a field that carries SQL outside the playground: snapCopy.sql",
                "a field named for a statement, declared NAME: snapCopy.statement"), out);
    }
}
