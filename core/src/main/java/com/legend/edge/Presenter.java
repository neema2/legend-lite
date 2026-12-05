// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;
import com.legend.result.CellText;
import com.legend.values.PureDateLiteral;
import com.legend.values.PureTimeLiteral;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;

/**
 * THE PRESENTER: LEGEND-ENGINE'S AND LEGEND-PURE'S TEXT OF A TYPED VALUE (Phase 3 of
 * docs/records/total-wall-edge-program-2026-11-16.md, 2026-11-16; {@code EngineCells} until then, W8 of
 * docs/records/d-plan-2026-11-16.md): the one formatter family the compatibility edge spells a value with, in Java
 * over typed values, never the database's printed text -- legend-engine's JSON token of a cell ({@code pure/v1}
 * execute's, its service tests' and its TDS objects': {@link #engine}), a pivot column's presented name
 * ({@link #presentedName}), legend-pure's text of the cells the {@code pure/v1} Arrow route's writer writes as text
 * ({@link #legendPureCells}) and legend-engine's text of an empty TDS cell ({@link #TDS_NULL}); legend-pure's print of a
 * value, a second Float printer with no caller since the catalog's sentences (BE, 84a063611), was deleted by B2b's
 * design audit of 2026-11-25 (G1: a relation's cell is printed by {@link PureValueText}, legend-pure's own
 * DecimalFormat; a Float inside a list or a map in the Arrow route's answer is the product writer's, which differs on
 * values such as {@code 1e23}, recorded in B2b's record). The
 * product writes its own forms ({@link CellText}); the rules here are the same serialization rule, never a
 * computation: each chooses digits for a value it holds whole, converts no kind, shifts no zone and defaults no null.
 */
public final class Presenter {

    private Presenter() {
    }

    /** legend-engine's text of an empty TDS cell, which its {@code makeString} and a TDS cell's {@code toString} print
     *  for an empty element (the product's join skips one, its cell's text is empty: register S313, S316; phase D's
     *  D1.3). */
    public static final String TDS_NULL = "TDSNull";

    /** legend-engine's JSON token of a cell of column {@code c} ({@code pure/v1} execute, measured 4.145.0): null as
     *  {@code null}; an Integer's digits; a Float as Java's {@code Double.toString} writes the double, and a NaN or an
     *  infinite one {@code null} ({@link #engineCell}); a Decimal at its own scale (register S104); a boolean; a text
     *  as a string; a StrictDate's day, and a DateTime's nine fraction digits with {@code +0000}, as strings; a Variant
     *  as a string holding its JSON (measured, 4.145.0, 2026-10-28: PARK-34's probe; the engine re-spells the JSON's
     *  numbers through its JSON library, lite keeps the database's digits: register S115); a structure as its own
     *  JSON. */
    public static Json.Node engine(@com.legend.base.Nullable Object cell, ExecutionPlan.Column c) {
        if (cell == null) {
            return Json.nil();
        }
        return switch (cell) {
            case Long l -> Json.num(l);
            case BigInteger b -> Json.Num.ofToken(b.toString(), new BigDecimal(b));
            case Double d -> engineCell(d);
            case BigDecimal d -> isFloat(c) ? engineCell(d.doubleValue()) : Json.Num.ofToken(d.toPlainString(), d);
            case Boolean b -> Json.bool(b);
            case String s -> Json.str(s);
            case PureDateLiteral d -> Json.str(engineDay(d, c) ? CellText.dayText(d) : engineJson(d));
            case PureTimeLiteral t -> Json.str(t.canonicalText());
            case Map<?, ?> m -> structure(CellText.declared(m), c);
            case List<?> l -> structure(CellText.declared(l), c);
            default -> throw refused(cell, c);
        };
    }

    /** {@link #engine}'s token of a cell written straight into {@code w}: the same choices and text as the node
     *  ({@code CellTextDirectTest} holds the two forms equal). */
    public static void writeEngine(Json.Writer w, @com.legend.base.Nullable Object cell, ExecutionPlan.Column c) {
        switch (cell) {
            case null -> w.writeNull();
            case Long l -> w.writeLong(l);
            case BigInteger b -> w.writeToken(b.toString());
            // a Float's spelling decided in one place, its node's ({@link #engine}): a double, and a decimal the
            // database holds under a Float column
            case Double d -> Json.write(w, engine(d, c));
            case BigDecimal d when isFloat(c) -> Json.write(w, engine(d, c));
            case BigDecimal d -> w.writeToken(d.toPlainString());
            case Boolean b -> w.writeBool(b);
            case String s -> w.writeString(s);
            case PureDateLiteral d -> w.writeString(engineDay(d, c) ? CellText.dayText(d) : engineJson(d));
            case PureTimeLiteral t -> w.writeString(t.canonicalText());
            case Map<?, ?> m -> Json.write(w, structure(CellText.declared(m), c));
            case List<?> l -> Json.write(w, structure(CellText.declared(l), c));
            default -> throw refused(cell, c);
        }
    }

    /** A structure's JSON in legend-engine's tokens (an object's declared properties, a List's elements, a Pair's, a
     *  Map's entries), each value by the rules of a cell of its own kind. A nested value has no column of its own, so
     *  a date is its own text where it has no time of day, else a timestamp's. */
    private static Json.Node structure(@com.legend.base.Nullable Object v, ExecutionPlan.Column c) {
        return switch (v) {
            case null -> Json.nil();
            case Map<?, ?> m -> {
                java.util.LinkedHashMap<String, Json.Node> fields = new java.util.LinkedHashMap<>();
                m.forEach((k, x) -> fields.put(String.valueOf(k), structure(x, c)));
                yield new Json.Obj(fields);
            }
            case List<?> l -> new Json.Arr(l.stream().map(x -> structure(x, c)).toList());
            case Long n -> Json.num(n);
            case Integer n -> Json.num(n);
            case BigInteger b -> Json.Num.ofToken(b.toString(), new BigDecimal(b));
            // a NaN or an infinite Float as its name, a string (register S119, pending the user's ruling)
            case Double d -> engineFloat(d);
            case BigDecimal d -> Json.Num.ofToken(d.toPlainString(), d);
            case Boolean b -> Json.bool(b);
            case String s -> Json.str(s);
            case PureDateLiteral d -> Json.str(!d.precision().atLeast(PureDateLiteral.Precision.HOUR)
                    ? d.canonicalText() : engineJson(d));
            case PureTimeLiteral t -> Json.str(t.canonicalText());
            default -> throw refused(v, c);
        };
    }

    /** {@code name} as legend-engine labels a column (its {@code mayQuotePivotColNames}, pureToSQLQuery.pure:2985;
     *  the compiler's {@code Type.RelationType.presentPivotName}): a name holding the pivot separator {@code __|__}
     *  that is not already quote-wrapped carries literal single quotes as part of the NAME. */
    public static String presentedName(String name) {
        return name.contains("__|__") && !(name.startsWith("'") && name.endsWith("'")) ? "'" + name + "'" : name;
    }

    /**
     * legend-engine's OBJECT REFERENCES in a JSON text it prints (census C12d, the one-edition program's L7; the user's
     * ruling of 2026-12-03, plan of record item 35, "Connection - okay"): each string that begins {@code ASOR:} spelled in
     * legend-engine's URL-safe base64 alphabet -- its payload's {@code +} written {@code -} and its {@code /} (or JSON's
     * {@code \/}) written {@code _}, as its {@code Base64.encodeBase64URLSafeString} writes the bytes. The database wrote
     * the reference in the standard alphabet, the product's (register S362); the bytes are the same, so this re-spells
     * and computes nothing (tenet 3 of the six). Called where legend-engine's door prints a graph's objects or a
     * serialize's text at the end; a reference read in the middle of a computation stays the database's.
     */
    public static String engineReferences(String json) {
        int at = json.indexOf("\"ASOR:");
        if (at < 0) {
            return json;
        }
        StringBuilder b = new StringBuilder(json.length());
        int i = 0;
        while (at >= 0) {
            int j = at + "\"ASOR:".length();
            b.append(json, i, j);
            while (j < json.length() && json.charAt(j) != '"') {
                char c = json.charAt(j);
                if (c == '\\' && j + 1 < json.length() && json.charAt(j + 1) == '/') {
                    b.append('_');
                    j += 2;
                } else {
                    b.append(c == '+' ? '-' : c == '/' ? '_' : c);
                    j++;
                }
            }
            i = j;
            at = json.indexOf("\"ASOR:", i);
        }
        return b.append(json, i, json.length()).toString();
    }

    /**
     * LEGEND-ENGINE'S KEYS OF A GRAPH'S JSON (census C06 of the one-edition program, the user's ruling of 2026-12-03,
     * "Okay let's do it"; register S465). A graph fetch's key for a property called with arguments is the call as Pure
     * writes it, on every door ({@code resolver.GraphEmission#callKey}: {@code synonyms(%2023-10-15T00:00:00)},
     * {@code byName('Smith')}, {@code classification($bd)}). legend-engine prints each argument with its router printer
     * ({@code meta::pure::router::printer::asString}, through {@code subTreeFieldName}): a date as Pure's {@code toString}
     * prints it, its written precision and {@code +0000} after a time; a String quoted, unescaped; a variable, an Integer
     * and a Boolean as Pure writes them. So its door re-spells each such key in the JSON text the database wrote: a date
     * loses its {@code %} and gains {@code +0000} after a time, a String's escapes are undone; every other character as
     * written (tenet 3 of the six: re-spelled, never re-computed). Exact by legend-pure's own printer
     * ({@code DateFormat.append}), the date literal keeping its written precision as Pure's value does. Named limit: an
     * alias the query wrote in the shape of such a call ({@code 'x(%2020-01-01)'}) is re-spelled too. Until 2026-12-03
     * the plan's style spelled the key in SQL ({@code PlanStyle.graphKeyDate}, {@code graphKeyString}). Returns
     * {@code json}, a graph's JSON the database wrote, with each key that is a call with arguments in legend-engine's
     * spelling, every other character as written (the same instance when no key is re-spelled).
     */
    public static String engineKeys(String json) {
        StringBuilder out = null;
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
                // a member's name: a call with arguments re-spelled
                String name = ((Json.Str) Json.parse(json.substring(i, end + 1)))
                        .value();
                String engine = engineKey(name);
                if (!engine.equals(name)) {
                    if (out == null) {
                        out = new StringBuilder(json.length());
                    }
                    out.append(json, at, i).append(Json.toCompact(Json.str(engine)));
                    at = end + 1;
                }
            }
            i = end + 1;
        }
        return out == null ? json : out.append(json, at, json.length()).toString();
    }

    /** {@code key} as legend-engine spells it: a call's {@code %date} as its date and, after a time, {@code +0000}; a
     *  quoted String's escapes undone; anything else as written. */
    static String engineKey(String key) {
        int open = key.indexOf('(');
        if (open < 0 || !key.endsWith(")") || (key.indexOf('%', open) < 0 && key.indexOf('\'', open) < 0)) {
            return key;
        }
        StringBuilder k = new StringBuilder(key.length() + 8).append(key, 0, open + 1);
        int i = open + 1;
        int last = key.length() - 1;
        while (i < last) {
            char c = key.charAt(i);
            if (c == '\'') {
                // a String: its text unescaped, quoted
                k.append('\'');
                i++;
                while (i < last && key.charAt(i) != '\'') {
                    if (key.charAt(i) == '\\' && i + 1 < last) {
                        i++;
                    }
                    k.append(key.charAt(i));
                    i++;
                }
                k.append('\'');
                i++;
            } else if (c == '%') {
                // a date: as written, +0000 after a time
                int start = ++i;
                while (i < last && key.charAt(i) != ',' && key.charAt(i) != ' ') {
                    i++;
                }
                String date = key.substring(start, i);
                k.append(date).append(date.indexOf('T') >= 0 ? "+0000" : "");
            } else {
                k.append(c);
                i++;
            }
        }
        return k.append(')').toString();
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

    /** legend-engine's token of a double: Java's {@code Double.toString}; a non-finite double, which JSON has no token
     *  for, as its name in a string -- the form its JSON library gives a NESTED value (Jackson's
     *  {@code QUOTE_NON_NUMERIC_NUMBERS}; not measured). A relation's cell is {@link #engineCell}'s. */
    private static Json.Node engineFloat(double d) {
        return Double.isFinite(d) ? Json.Num.ofToken(Double.toString(d), BigDecimal.valueOf(d))
                : Json.str(Double.toString(d));
    }

    /** legend-engine's JSON of a relation's Float CELL: the double's text ({@link #engineFloat}), and a NaN or an
     *  infinity {@code null}. Read from its source 2026-10-29 (S1.5, the upstream-fidelity tenet): its relational
     *  serializer ({@code RelationalResultToJsonDefaultSerializer.processRow}) runs a Float column's transformer, the
     *  identity ({@code SetImplTransformers.buildTransformer}), then
     *  {@code ExecutionResultObjectMapperFactory.convertPurePrimitiveToJson}, which writes {@code null} for
     *  {@code isNaN} or {@code isInfinite}. */
    private static Json.Node engineCell(double d) {
        return Double.isFinite(d) ? engineFloat(d) : Json.nil();
    }

    private static boolean isFloat(ExecutionPlan.Column c) {
        return c.type().equals("Float");
    }

    /** Whether legend-engine writes a date as its day: by what the database answered, never by the time of day --
     *  its serializer writes a {@code java.sql.Timestamp} in full and only a {@code java.sql.Date} as its day
     *  ({@code ValueTransformer}, legend-engine's relational execution), so a day without a time, or a column that
     *  holds days ({@link ExecutionPlan.Precision#DAY}: a StrictDate's, a DATE slot's). A Date at midnight in a
     *  TIMESTAMP column is a date-time like the column's others (2026-10-27, the result boundary program). */
    private static boolean engineDay(PureDateLiteral d, ExecutionPlan.Column c) {
        return !d.precision().atLeast(PureDateLiteral.Precision.HOUR) || c.precision() == ExecutionPlan.Precision.DAY;
    }

    /** legend-engine's JSON of a date (its ServiceTestRunner / PURE_TDSOBJECT value transformer, witnessed 2026-09-16
     *  on the stress corpus): a date-only value its literal body; a time-bearing value its seconds, NINE fraction
     *  digits and the GMT {@code +0000} suffix whatever precision was written --
     *  {@code 2024-06-03T09:07:00.000000000+0000}. Moved from {@code PureDateLiteral.toEngineJson} (W8, 2026-11-16). */
    static String engineJson(PureDateLiteral d) {
        return d.precision().atLeast(PureDateLiteral.Precision.HOUR) ? d.toNineDigits() + "+0000" : d.toNineDigits();
    }

    // ---- legend-pure's date text ----------------------------------------------------------------------------------

    /**
     * LEGEND-PURE'S TEXT OF THE CELLS A WRITER WRITES AS TEXT (the one-edition program's L7, census C34, 2026-12-03:
     * until then a cell's forms, {@code CellText.Forms}, which this edge handed the product's Arrow writer): a receiver
     * in front of {@code writer} that re-spells, in legend-pure's words, each date {@code writer} writes as Pure's text
     * ({@link com.legend.result.ArrowWriter.Kind#PURE_TEXT}, a column's or a structure's element's) or inside a
     * structure's JSON ({@link com.legend.result.ArrowWriter.Kind#JSON_TEXT}), by the writer's own rule ({@link
     * com.legend.result.ArrowWriter#kind}), into the text the product's writer then writes as it is -- a String is its
     * own text, a String in a structure its own JSON string. Every other cell, and every batch of columns with no such
     * cell, passes as it is. (A List's, a Pair's and a Map's legend-pure text went with the forms: the writer writes a
     * collection as an Arrow list, struct or map, never as Pure's text, so they were never reached.) The pure/v1 Arrow
     * route's and the host's (W4's audit, 2026-11-16, DoD-2: an edge answer does not move with the product's S312).
     * In front of the Arrow writer alone, which reads neither the execution nor the plan nor the answer's shape (its
     * metadata is made from the columns): those it is not told, as it was not when the edge handed it forms.
     */
    public static com.legend.result.ResultSink legendPureCells(com.legend.result.ArrowWriter writer) {
        return new LegendPureCells(writer);
    }

    /** {@link #legendPureCells}' receiver. */
    private static final class LegendPureCells implements com.legend.result.ResultSink {
        private final com.legend.result.ArrowWriter writer;
        private List<ExecutionPlan.Column> columns = List.of();
        private boolean respells;

        LegendPureCells(com.legend.result.ArrowWriter writer) {
            this.writer = writer;
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) throws java.io.IOException {
            this.columns = columns;
            this.respells = columns.stream().anyMatch(Presenter::holdsText);
            writer.columns(columns);
        }

        @Override
        public void batch(com.legend.result.Batch batch) throws java.io.IOException {
            if (!respells) {
                writer.batch(batch);
                return;
            }
            com.legend.result.Batch.Builder out = com.legend.result.Batch.builder(columns, batch.size());
            for (int row = 0; row < batch.size(); row++) {
                List<Object> cells = new java.util.ArrayList<>(columns.size());
                for (int i = 0; i < columns.size(); i++) {
                    ExecutionPlan.Column c = columns.get(i);
                    Object cell = batch.get(row, i);
                    if (cell != null && com.legend.result.ArrowWriter.kind(c) == com.legend.result.ArrowWriter.Kind.UNION) {
                        int slot = batch.tag(row, i);
                        // a cell that is there spells as a cell that is there (legendPureCell keeps null for null only)
                        cell = new com.legend.result.TaggedCell(slot, java.util.Objects.requireNonNull(
                                legendPureCell(com.legend.result.RowDecode.taggedSlots(c).get(slot), cell)));
                    } else {
                        cell = legendPureCell(c, cell);
                    }
                    cells.add(cell);
                }
                out.add(cells);
            }
            writer.batch(out.build());
        }

        @Override
        public void end() throws java.io.IOException {
            writer.end();
        }
    }

    /** Whether a writer writes some cell of {@code c}, or of a column inside it, as text a date is spelled in. */
    private static boolean holdsText(ExecutionPlan.Column c) {
        return switch (com.legend.result.ArrowWriter.kind(c)) {
            case PURE_TEXT, JSON_TEXT -> true;
            case LIST -> holdsText(com.legend.result.RowDecode.element(c));
            case STRUCT -> com.legend.result.RowDecode.fields(c).stream().anyMatch(Presenter::holdsText);
            case MAP -> java.util.Arrays.stream(com.legend.result.RowDecode.mapSlots(c)).anyMatch(Presenter::holdsText);
            case UNION -> com.legend.result.RowDecode.taggedSlots(c).stream().anyMatch(Presenter::holdsText);
            default -> false;
        };
    }

    /** {@code cell} of column {@code c} as the writer is to write it in legend-pure's words: a date it writes as text
     *  re-spelled, a structure's cells each by its own column, any other cell as it is. */
    private static @com.legend.base.Nullable Object legendPureCell(ExecutionPlan.Column c,
            @com.legend.base.Nullable Object cell) {
        if (cell == null) {
            return null;
        }
        return switch (com.legend.result.ArrowWriter.kind(c)) {
            case PURE_TEXT -> cell instanceof PureDateLiteral d ? legendPure(d, c.type(), c, false) : cell;
            case JSON_TEXT -> cell instanceof PureDateLiteral d ? legendPure(d, c.type(), c, false) : nestedDates(cell, c);
            case LIST -> cell instanceof List<?> l
                    ? l.stream().map(x -> legendPureCell(com.legend.result.RowDecode.element(c), x)).toList() : cell;
            case STRUCT -> {
                if (!(cell instanceof Map<?, ?> m)) {
                    yield cell;
                }
                Map<Object, Object> out = new java.util.LinkedHashMap<>(m);
                for (ExecutionPlan.Column f : com.legend.result.RowDecode.fields(c)) {
                    if (m.containsKey(f.name())) {
                        out.put(f.name(), legendPureCell(f, m.get(f.name())));
                    }
                }
                yield out;
            }
            case MAP -> {
                if (!(cell instanceof Map<?, ?> m)) {
                    yield cell;
                }
                ExecutionPlan.Column[] kv = com.legend.result.RowDecode.mapSlots(c);
                Map<Object, Object> out = new java.util.LinkedHashMap<>();
                m.forEach((k, v) -> out.put(legendPureCell(kv[0], k), legendPureCell(kv[1], v)));
                yield out;
            }
            // a union's cell is re-spelled by its slot's column, read with its tag (LegendPureCells#batch); one inside a
            // structure the writer refuses as it is
            default -> cell;
        };
    }

    /** A structure's dates in legend-pure's words, as a nested value is written ({@code nested}), the rest as it is. */
    private static Object nestedDates(Object v, ExecutionPlan.Column c) {
        return switch (v) {
            case PureDateLiteral d -> legendPure(d, "Date", c, true);
            case Map<?, ?> m -> {
                Map<Object, Object> out = new java.util.LinkedHashMap<>();
                m.forEach((k, x) -> out.put(k, x == null ? null : nestedDates(x, c)));
                yield out;
            }
            case List<?> l -> l.stream().map(x -> x == null ? null : nestedDates(x, c)).toList();
            default -> v;
        };
    }

    private static String legendPure(PureDateLiteral d, String type, ExecutionPlan.Column c, boolean nested) {
        if (nested) {
            // a structure's date-time: a text the database carried keeps the precision written; an instant a timestamp
            // gave (its nine digits) has no fact stating its written precision -- refused by name at legend-pure's
            // door, never trimmed to the digits it shows (the datetime-precision spike's round 2: S118's trim deleted)
            return d instanceof PureDateLiteral.DateWithSubsecond s && s.subsecond().length() == 9 ? unstated(d, c)
                    : pureZoned(d);
        }
        boolean own = type.equals(c.type());
        ExecutionPlan.Precision p = c.precision();
        if (p == ExecutionPlan.Precision.WRITTEN) {
            return pureZoned(d);
        }
        if (!d.precision().atLeast(PureDateLiteral.Precision.HOUR) || type.equals("StrictDate")
                || (own && p == ExecutionPlan.Precision.DAY)) {
            return CellText.dayText(d);
        }
        if (own && p == ExecutionPlan.Precision.INSTANT) {
            return engineJson(d);
        }
        if (p == ExecutionPlan.Precision.MINIMAL) {
            // a value root's date-time whose written precision the type-checker does not state: refused by name, never
            // trimmed (the datetime-precision spike's round 2, the audit's ruling 3: S118's trim deleted)
            return unstated(d, c);
        }
        // a tagged slot's cell: presented at its kind's digits by the reader already
        return pureZoned(d);
    }

    private static String unstated(PureDateLiteral d, ExecutionPlan.Column c) {
        throw new IllegalStateException("DATE PRECISION UNSTATED at legend-pure's door: column '" + c.name() + "' ("
                + c.type() + ") holds the date-time " + d + " whose written precision the type-checker does not state"
                + " (compiler.spec.DatePrecisions): legend-pure prints the precision written, which a timestamp does"
                + " not keep -- refused, never trimmed");
    }

    /** A date at its own precision, legend-pure's {@code +0000} from a minute on (an hour-only date has none). */
    private static String pureZoned(PureDateLiteral d) {
        return d.precision().atLeast(PureDateLiteral.Precision.MINUTE) ? d.canonicalText() + "+0000"
                : d.canonicalText();
    }

    private static IllegalArgumentException refused(Object cell, ExecutionPlan.Column c) {
        return new IllegalArgumentException("column '" + c.name() + "' (" + c.type() + ", slot " + c.slot() + "): "
                + "legend-engine's JSON token of a " + cell.getClass().getSimpleName() + " cell is not defined ("
                + cell + ")");
    }
}
