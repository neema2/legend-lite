// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.JsonWalk;
import com.legend.edge.Presenter;
import com.legend.edge.PrintTail;
import com.legend.edge.PrintedRelations;
import com.legend.edge.PureRelationText;
import com.legend.edge.PureRelationTextWriter;
import com.legend.edge.PureValueText;

import com.legend.executionplan.ExecutionPlan;

import java.util.ArrayList;
import java.util.List;

/**
 * THE DOOR'S RECORD OF A PRINT IT TOOK OFF A TEST BODY'S SIDE, AND THE PRINT OF THAT SIDE'S TYPED ROWS (the edition
 * program's step 8, 2026-11-28; AGENTS.md, "the print rule"). The door ({@link UpstreamPrints#marked}) writes the print
 * -- which print, which string functions after it, text or lines -- as a typed record ({@link Print}) the core carries
 * unread, on the typed body's node ({@code TypedPrinted}) and then on the plan's side ({@code TestPlan.Side.Printed});
 * where the run shapes the side for the host judge it hands the rows and the record back here, and this writes
 * upstream's text with the edge's one printer (until 2026-11-30 the record was a text note). Nothing is compared here but
 * a sort's tied rows against the written golden, to write them in its order ({@link Ties}; A12, register S131).
 */
public final class PrintedSides {

    private PrintedSides() {
    }

    /** A SORT'S TIES IN A PRINTED SIDE (the burn-down list of step 8, A12; the user's question of 2026-11-30: "What do
     *  you think we should do for sort row order ties?"). A sort orders its rows by its keys and leaves the order of
     *  rows whose keys are equal to no one: Pure's sort is stable, and rows a database returns have no order before
     *  it. So a test's written golden is one of the orders the query allows, and lite's rows may be another. The
     *  print reads {@code keys}, the sort's key columns, to find the runs of tied rows, and writes each run in the order
     *  the golden writes those rows -- the golden's {@code rows}, one text a row, or its {@code text}, the rows joined
     *  -- where the golden holds exactly that run's rows there; a run it does not, as the rows arrived. So the print
     *  equals the golden exactly where the golden is lite's rows with tied rows reordered, and the judge's equality is
     *  unchanged. */
    public record Ties(List<String> keys, @com.legend.base.Nullable List<String> rows,
            @com.legend.base.Nullable String text) {
        public Ties {
            keys = List.copyOf(keys);
            rows = rows == null ? null : List.copyOf(rows);
        }
    }

    /**
     * THE DOOR'S RECORD OF A PRINT (the edition program's step 8, part A, 2026-11-30: until then a text note, its
     * parts joined by a control character and read back here; the user: "Have to fix this properly in A"): which print
     * it was ({@code form}), whether the judge is handed the text's lines, whether the printed list is sorted where it
     * is printed, a row's text ({@code row}) and what joins the rows' texts, how a sort's tied rows are written
     * ({@code ties}, A12), the string functions after the print ({@code tail}), and a routed query's print all but its
     * set ({@code routed}, census C15, 2026-12-03). The compiler and the planner carry it as the door's
     * ({@code TypedPrinted.Print}); the test plan holds it as the edge's extension, its JSON the edge's codec's; only
     * this class reads it.
     */
    public record Print(PureRelationTextWriter.Form form, boolean lines, boolean sorted,
            List<PureRelationText.RowPart> row, @com.legend.base.Nullable String rowsJoinedBy,
            @com.legend.base.Nullable Ties ties, List<PrintTail> tail, List<JsonWalk.Step> walk,
            JsonWalk.@com.legend.base.Nullable Envelope envelope,
            com.legend.edge.AggAwareActivities.@com.legend.base.Nullable Routed routed)
            implements com.legend.compiler.spec.typed.TypedPrinted.Print, com.legend.testexecutionplan.Extension {
        public Print {
            java.util.Objects.requireNonNull(form, "form");
            row = List.copyOf(row);
            tail = List.copyOf(tail);
            walk = List.copyOf(walk);
            if ((form == PureRelationTextWriter.Form.ROUTED_QUERY) != (routed != null)
                    || routed != null && (lines || sorted || !row.isEmpty() || rowsJoinedBy != null || ties != null)) {
                throw new IllegalStateException("a routed query's print is its query's text, all but the set it was"
                        + " routed to, and that print's alone");
            }
            if (ties != null && (form != PureRelationTextWriter.Form.ROW_TEXTS || !tail.isEmpty()
                    || (ties.text() == null) != (rowsJoinedBy == null))) {
                throw new IllegalStateException("a sort's ties are read in the rows' texts alone, joined by the"
                        + " golden's text or listed by its rows, with nothing after them");
            }
            boolean json = form == PureRelationTextWriter.Form.ENGINE_RESULT;
            if (json != (envelope != null) || !json && !walk.isEmpty()) {
                throw new IllegalStateException("a JSON walk and its envelope are legend-engine's result JSON's print,"
                        + " and that print's alone");
            }
            if (json && (lines || sorted || !row.isEmpty() || rowsJoinedBy != null || ties != null || !tail.isEmpty()
                    || !(walk.isEmpty() || JsonWalk.answersText(walk) || JsonWalk.answersACount(walk))
                    || JsonWalk.answers(walk) == JsonWalk.Answers.ZERO_OR_ONE
                    || envelope == JsonWalk.Envelope.TDS && !JsonWalk.readsTheResult(walk)
                    // an executed serialize's values are printed whole (census C12c, 2026-12-03)
                    || envelope == JsonWalk.Envelope.VALUES && !walk.isEmpty())) {
                throw new IllegalStateException("a print of legend-engine's result JSON is the whole of a serialized"
                        + " root's or of an executed serialize's values, or a walk -- a relation's reading its result"
                        + " first -- that ends in a text, one or many, or a count, with nothing after it: " + envelope
                        + " " + walk);
            }
        }
    }

    // (readsTheResult and RESULT, whether a walk reads the document's result member first and that member's key:
    // JsonWalk's since 2026-12-01, the merge of step 9 into part B -- the door's lift in the shipped edge reads them too)

    /** The print of {@code side}: whether the judge is handed the text's lines, and its rows' ties written by
     *  {@code ties} where it is not null. */
    static Print printOf(PrintedRelations.Side side, boolean lines, @com.legend.base.Nullable Ties ties) {
        return new Print(side.form(), lines, side.sorted(), side.row(), side.rowsJoinedBy(), ties, side.tail(),
                side.walk(), side.envelope(), null);
    }

    /** The print of {@code side}, a read of legend-engine's {@code AggregationAwareActivity.rewrittenQuery}, by
     *  {@code routed}: the query's text, all but the set lite's activity answers (census C15, 2026-12-03). */
    static Print routedPrintOf(PrintedRelations.Side side, com.legend.edge.AggAwareActivities.Routed routed) {
        return new Print(side.form(), false, false, List.of(), null, null, side.tail(), List.of(), null, routed);
    }

    /** legend-engine's json-builder envelope around a serialized root's text, as its result serializer writes it
     *  ({@code {"builder":{"_type":"json"},"values":} + the text + {@code }}; part B's B8b, 2026-11-30: until then
     *  composed in SQL, the edge's form of the planner's {@code ExecutedValues} kind): {@code rows} is the serialize's
     *  one text, the database's, its values spelled by legend-engine's JsonBuilder ({@link #oneBare}; the executeValues
     *  spike, 2026-12-02: until then folded in SQL by the edge's lowering form, as the frame's values read). */
    static String jsonBuilder(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return "{\"builder\":{\"_type\":\"json\"},\"values\":" + oneBare(serializedText(columns, rows)) + "}";
    }

    /** An executed serialize's values as legend-engine's {@code execute()} answers them ({@code JsonWalk.Envelope.VALUES};
     *  census C12c, 2026-12-03): the serialize's one text, the database's, spelled by its JsonBuilder's
     *  cardinality rule ({@link #oneBare}). */
    static String executedValues(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return oneBare(serializedText(columns, rows));
    }

    /** The one text a serialized root answers: {@code rows}' one cell, the database's, its object references in
     *  legend-engine's URL-safe alphabet (census C12d, 2026-12-03: {@code edge.Presenter#engineReferences}) and its keys
     *  with arguments in legend-engine's spelling, re-spelled from the call as Pure writes it (census C06,
     *  2026-12-03: {@code edge.Presenter#engineKeys}). */
    private static String serializedText(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        if (columns.size() != 1 || rows.size() != 1 || !(rows.get(0).get(0) instanceof String text)) {
            throw new IllegalStateException("a serialized root's answer is its one text; the side holds " + rows.size()
                    + " row(s) of " + columns.size() + " column(s)");
        }
        return com.legend.edge.Presenter.engineKeys(com.legend.edge.Presenter.engineReferences(text));
    }

    /**
     * LEGEND-ENGINE'S JSONBUILDER CARDINALITY RULE, PRINTED (census C12c, 2026-12-03; the audit's J3,
     * 2026-11-17, and the orchestrator's ruling on L6, 2026-11-18, until then a CASE over the array's count that the
     * edge's lowering form wrote in SQL): an executed serialize's values are exactly one object bare, zero or several
     * the array. {@code values} is lite's own text of them, the database's: the array where the graph is many, the
     * object where it is to-one. An array of exactly one element answers that element's own text, cut from the array's
     * so its spelling stays the database's (the text inside the brackets: a parsed array of one element holds nothing
     * else but JSON's whitespace); any other text answers as it is. A format, written in Java from the typed value the
     * database computed (tenet 1 of the six, the print rule's item 3): which element, and what it holds, is the
     * database's.
     */
    static String oneBare(String values) {
        if (!(com.legend.json.Json.parse(values) instanceof com.legend.json.Json.Arr array)
                || array.items().size() != 1) {
            return values;
        }
        String trimmed = values.strip();
        return trimmed.substring(1, trimmed.length() - 1).strip();
    }

    /** legend-engine's result JSON of a relation's {@code rows}, as far as a walk that reads its {@code result} sees
     *  it: {@code {"result": {"columns": [...], "rows": [{"values": [...]}, ...]}}}, each column's name as the engine
     *  labels it and each cell its JSON token, by the one cell writer {@code pure/v1}'s answer uses
     *  ({@link Presenter#engine}, {@link PureV1Writer}). */
    static com.legend.json.Json.Node engineResult(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        List<com.legend.json.Json.Node> names = new ArrayList<>(columns.size());
        for (ExecutionPlan.Column c : columns) {
            names.add(com.legend.json.Json.str(Presenter.presentedName(c.name())));
        }
        List<com.legend.json.Json.Node> objects = new ArrayList<>(rows.size());
        for (List<Object> r : rows) {
            List<com.legend.json.Json.Node> values = new ArrayList<>(columns.size());
            for (int i = 0; i < columns.size(); i++) {
                values.add(Presenter.engine(r.get(i), columns.get(i)));
            }
            java.util.LinkedHashMap<String, com.legend.json.Json.Node> row = new java.util.LinkedHashMap<>();
            row.put("values", new com.legend.json.Json.Arr(values));
            objects.add(new com.legend.json.Json.Obj(row));
        }
        java.util.LinkedHashMap<String, com.legend.json.Json.Node> result = new java.util.LinkedHashMap<>();
        result.put("columns", new com.legend.json.Json.Arr(names));
        result.put("rows", new com.legend.json.Json.Arr(objects));
        java.util.LinkedHashMap<String, com.legend.json.Json.Node> document = new java.util.LinkedHashMap<>();
        document.put(JsonWalk.RESULT, new com.legend.json.Json.Obj(result));
        return new com.legend.json.Json.Obj(document);
    }

    /** {@code print} as the edge's record; another record is the plan and its edge disagreeing, raised by name. */
    private static Print of(com.legend.testexecutionplan.Extension print) {
        if (!(print instanceof Print p)) {
            throw new IllegalStateException("a printed side's record is the edge's print, not a "
                    + print.getClass().getSimpleName());
        }
        return p;
    }

    /** THE SIDE'S VALUE ROWS, PRINTED (the one-seam spike C, 2026-12-03: the run hands a printed side's operand rows
     *  to its hearing once and takes this back): one column named {@code value} of the type {@code side} answers, by
     *  the plan's own statement of it ({@code side.answers()}: the text, its lines, the Integer or the Boolean the
     *  string functions after the print answer), its cells upstream's print of {@code operand} by the side's record. A
     *  print of one value whose operand holds none leaves the side empty where one value is declared, and the host
     *  judge answers it as it answers any. Until then the run made this switch on the plan's {@code Answers} and asked
     *  one of four members of its hearing at each arm. */
    public static Value value(com.legend.testexecutionplan.TestPlan.Side.Printed side,
            List<ExecutionPlan.Column> operandColumns, List<List<Object>> operandRows) {
        com.legend.testexecutionplan.TestPlan.Side.Printed.Answers answers = side.answers();
        boolean many = answers == com.legend.testexecutionplan.TestPlan.Side.Printed.Answers.LINES;
        String type = switch (answers) {
            case TEXT, LINES -> "String";
            case INTEGER -> "Integer";
            case BOOLEAN -> "Boolean";
        };
        List<ExecutionPlan.Column> value = List.of(new ExecutionPlan.Column("value", type,
                new ExecutionPlan.Multiplicity(many ? 0 : 1, many ? null : Integer.valueOf(1)), null, null, null));
        List<List<Object>> fetched = operandRows;
        if (side.oneValue() && (fetched.isEmpty() || fetched.get(0).get(0) == null)) {
            return new Value(value, List.of());
        }
        List<ExecutionPlan.Column> columns = operandColumns;
        List<List<Object>> cells = new ArrayList<>();
        switch (answers) {
            case TEXT -> cells.add(java.util.Collections.singletonList(text(side.print(), columns, fetched)));
            case LINES -> {
                for (String line : lines(side.print(), columns, fetched)) {
                    cells.add(java.util.Collections.singletonList(line));
                }
            }
            case INTEGER -> cells.add(java.util.Collections.singletonList(integer(side.print(), columns, fetched)));
            case BOOLEAN -> cells.add(java.util.Collections.singletonList(truth(side.print(), columns, fetched)));
        }
        return new Value(value, cells);
    }

    /** A printed side's value: its one column and its rows (plain data: the printer reaches nothing of the run's,
     *  {@code SystemArchitectureTest.thePrintDoorPlansAndRunsNothing}; the hearing carries it back as the run's rows). */
    public record Value(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
    }

    /** The side's text: what upstream prints for {@code rows} by {@code print}, its tail applied. */
    public static String text(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        return answer(String.class, "a text", of(print), columns, rows);
    }

    /** The side's text as its lines, or the pieces a final {@code split} cuts it into. */
    public static List<String> lines(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        List<?> pieces = answer(List.class, "a text's lines", of(print), columns, rows);
        List<String> out = new ArrayList<>();
        for (Object piece : pieces) {
            out.add((String) piece);
        }
        return out;
    }

    /** The Integer the tail's last step answers over the side's text. */
    public static long integer(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        return answer(Long.class, "an Integer", of(print), columns, rows);
    }

    /** The Boolean the tail's last step answers over the side's text. */
    public static boolean truth(com.legend.testexecutionplan.Extension print, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        return answer(Boolean.class, "a Boolean", of(print), columns, rows);
    }

    /** {@link #print}'s answer as the {@code type} the plan states for the side; a print that answers another is the
     *  plan and its print disagreeing, raised by name. */
    private static <T> T answer(Class<T> type, String what, Print print, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        Object answer = print(print, columns, rows);
        if (!type.isInstance(answer)) {
            throw new IllegalStateException("a printed side the plan states answers " + what + ", and its print a "
                    + answer.getClass().getSimpleName());
        }
        return type.cast(answer);
    }

    /** The text upstream prints for {@code rows} by {@code print}, its tail applied: a String, its lines, the pieces
     *  a final {@code split} cuts it into, or the Integer or Boolean the tail's last step answers. */
    static Object print(Print print, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        PureRelationTextWriter.Form form = print.form();
        boolean lines = print.lines();
        boolean sorted = print.sorted();
        List<PureRelationText.RowPart> row = print.row();
        String rowsJoinedBy = print.rowsJoinedBy();
        Ties ties = print.ties();
        List<PrintTail> tail = print.tail();
        if (form == PureRelationTextWriter.Form.ENGINE_RESULT) {
            if (print.envelope() == JsonWalk.Envelope.VALUES) {
                // an executed serialize's values, whole (the record holds no walk for them): legend-engine's JsonBuilder
                // spelling of the database's text (census C12c, 2026-12-03)
                return executedValues(columns, rows);
            }
            // legend-engine's result JSON, whole or read by the test's walk (JsonWalk): one text, the list the walk
            // answers, or its count
            com.legend.json.Json.Node document;
            if (print.envelope() == JsonWalk.Envelope.JSON) {
                String whole = jsonBuilder(columns, rows);
                if (print.walk().isEmpty()) {
                    return whole;
                }
                document = com.legend.json.Json.parse(whole);
            } else {
                document = engineResult(columns, rows);
            }
            List<Object> answers = JsonWalk.applied(document, print.walk());
            return JsonWalk.answers(print.walk()) == JsonWalk.Answers.MANY ? answers : answers.get(0);
        }
        List<String> rowTexts = form != PureRelationTextWriter.Form.ROW_TEXTS ? List.of()
                : ties == null ? PureRelationText.rowTexts(columns, rows, row)
                : tiesAsTheGolden(PureRelationText.rowTexts(columns, rows, row), runs(columns, rows, ties.keys()), ties,
                        rowsJoinedBy);
        if (form == PureRelationTextWriter.Form.ROW_TEXTS && rowsJoinedBy == null) {
            // the rows' texts, a list: nothing reads one further
            return sortedIf(sorted, rowTexts);
        }
        String text = switch (form) {
            case ROW_TEXTS -> String.join(java.util.Objects.requireNonNull(rowsJoinedBy), sortedIf(sorted, rowTexts));
            case TO_STRING -> PureRelationText.tds(columns, rows);
            case TO_CSV -> PureRelationText.csv(columns, rows);
            case TO_CSV_TDS_NULL -> PureRelationText.csv(columns, rows, true);
            case TDS_CSV -> PureRelationText.tdsCsvProperty(columns, rows);
            case VALUE -> {
                if (columns.size() != 1 || rows.size() != 1 || rows.get(0).get(0) == null) {
                    throw new IllegalStateException("a value's toString prints one value; the side holds "
                            + rows.size() + " row(s) of " + columns.size() + " column(s)");
                }
                yield PureValueText.value(rows.get(0).get(0), columns.get(0));
            }
            case ENGINE_RESULT -> throw new IllegalStateException("not reached: a JSON walk's answer is returned above");
            // legend-engine's routed query's print, from the set lite's activity answers (census C15, 2026-12-03)
            case ROUTED_QUERY -> {
                if (columns.size() != 1 || rows.size() != 1 || !(rows.get(0).get(0) instanceof String set)) {
                    throw new IllegalStateException("a routed query's print is written from the one set its activity"
                            + " answers; the side holds " + rows.size() + " row(s) of " + columns.size() + " column(s)");
                }
                yield java.util.Objects.requireNonNull(print.routed()).text(set);
            }
        };
        Object answer = PrintTail.applied(text, tail);
        if (!lines) {
            // (a split's pieces sorted: the printed list's one function)
            return answer instanceof List<?> pieces && sorted ? sortedIf(true, texts(pieces)) : answer;
        }
        return List.of(((String) answer).split("\n", -1));
    }

    /** Each row's run: rows next to each other whose cells under {@code keys} are the same are one run, numbered from
     *  0 in the rows' order. */
    static int[] runs(List<ExecutionPlan.Column> columns, List<List<Object>> rows, List<String> keys) {
        int[] at = new int[keys.size()];
        for (int k = 0; k < keys.size(); k++) {
            at[k] = -1;
            for (int c = 0; c < columns.size(); c++) {
                if (columns.get(c).name().equals(keys.get(k))) {
                    at[k] = c;
                }
            }
            if (at[k] < 0) {
                throw new IllegalStateException("a printed side's sort key '" + keys.get(k) + "' is none of its columns "
                        + columns.stream().map(ExecutionPlan.Column::name).toList());
            }
        }
        int[] run = new int[rows.size()];
        for (int r = 1; r < rows.size(); r++) {
            boolean tied = true;
            for (int c : at) {
                tied &= java.util.Objects.equals(rows.get(r).get(c), rows.get(r - 1).get(c));
            }
            run[r] = tied ? run[r - 1] : run[r - 1] + 1;
        }
        return run;
    }

    /** {@code texts}, each run of {@code run} written in the order the golden of {@code ties} writes those rows where
     *  it holds exactly them at the run's place; a run it does not, as the rows arrived ({@link Ties}). */
    static List<String> tiesAsTheGolden(List<String> texts, int[] run, Ties ties,
            @com.legend.base.Nullable String joinedBy) {
        List<String> out = new ArrayList<>(texts.size());
        int at = 0;
        boolean guided = true;
        for (int start = 0; start < texts.size(); ) {
            int end = start;
            while (end < texts.size() && run[end] == run[start]) {
                end++;
            }
            List<String> tied = texts.subList(start, end);
            List<String> placed = null;
            if (guided && ties.rows() != null) {
                List<String> golden = ties.rows();
                if (at + tied.size() <= golden.size()) {
                    List<String> segment = golden.subList(at, at + tied.size());
                    placed = sameRows(segment, tied) ? segment : null;
                }
                at += tied.size();
            } else if (guided) {
                String golden = java.util.Objects.requireNonNull(ties.text());
                placed = spelled(golden, at, tied, java.util.Objects.requireNonNull(joinedBy), end == texts.size());
                // the run's place in the text is its rows' lengths and the separators, whatever their order
                for (String t : tied) {
                    at += t.length() + joinedBy.length();
                }
            }
            guided &= placed != null;
            out.addAll(placed != null ? placed : tied);
            start = end;
        }
        return out;
    }

    /** Whether {@code a} and {@code b} hold the same texts, each as many times. */
    private static boolean sameRows(List<String> a, List<String> b) {
        List<String> x = new ArrayList<>(a);
        List<String> y = new ArrayList<>(b);
        x.sort(java.util.Comparator.naturalOrder());
        y.sort(java.util.Comparator.naturalOrder());
        return x.equals(y);
    }

    /** An order of {@code tied} that {@code golden} writes from {@code at}, each joined to the next by {@code sep}, and
     *  then {@code sep} again (or the text's end where {@code last}); null where there is none. */
    private static @com.legend.base.Nullable List<String> spelled(String golden, int at, List<String> tied, String sep,
            boolean last) {
        List<String> left = new ArrayList<>(tied);
        List<String> order = new ArrayList<>();
        return placedFrom(golden, at, left, order, sep, last, new int[] {0}) ? order : null;
    }

    /** The bound on the orders {@link #spelled} tries: a run of many tied rows with texts that begin alike is refused by
     *  name, never answered by a guess. */
    private static final int ORDERS_TRIED = 100_000;

    private static boolean placedFrom(String golden, int at, List<String> left, List<String> order, String sep,
            boolean last, int[] tried) {
        if (left.isEmpty()) {
            // (each row placed was checked to be followed by the separator, or by the text's end where it is the last)
            return true;
        }
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (int i = 0; i < left.size(); i++) {
            String t = left.get(i);
            if (!seen.add(t) || !golden.startsWith(t, at)) {
                continue;
            }
            int next = at + t.length();
            boolean more = left.size() > 1 || !last;
            if (more ? !golden.startsWith(sep, next) : next != golden.length()) {
                continue;
            }
            if (++tried[0] > ORDERS_TRIED) {
                throw new IllegalStateException("a sort's tied rows have more orders than " + ORDERS_TRIED
                        + " to read in the golden's text");
            }
            left.remove(i);
            order.add(t);
            if (placedFrom(golden, next + sep.length(), left, order, sep, last, tried)) {
                return true;
            }
            order.remove(order.size() - 1);
            left.add(i, t);
        }
        return false;
    }

    private static List<String> texts(List<?> pieces) {
        List<String> out = new ArrayList<>(pieces.size());
        for (Object piece : pieces) {
            out.add((String) piece);
        }
        return out;
    }

    /** {@code texts} as a plain {@code sort()} leaves them where {@code sorted}: legend-pure's order of two Strings,
     *  {@code String.compareTo} ({@code PrintedRelations.PLAIN_SORT}); {@code texts} themselves otherwise. */
    private static List<String> sortedIf(boolean sorted, List<String> texts) {
        if (!sorted) {
            return texts;
        }
        List<String> out = new ArrayList<>(texts);
        out.sort(java.util.Comparator.naturalOrder());
        return out;
    }
}
