// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;

import java.util.ArrayList;
import java.util.List;

/**
 * THE NOTE A DOOR LEAVES WHERE IT TOOK A PRINT OFF A TEST BODY'S SIDE, AND THE PRINT OF THAT SIDE'S TYPED ROWS (the
 * edition program's step 8, 2026-11-28; AGENTS.md, "the print rule"). The door ({@link UpstreamPrints#marked}) writes the note
 * -- which print, which string functions after it, text or lines -- as one opaque text the core carries unread from the
 * typed body to the side's shape in the plan; where the run shapes the side for the host judge it hands the rows and
 * the note back here, and this writes upstream's text with the edge's one printer. Nothing is compared here but
 * a sort's tied rows against the written golden, to write them in its order ({@link Ties}; A12, register S131).
 */
public final class PrintedSides {

    private PrintedSides() {
    }

    private static final String SEP = "\u0001";

    /** A SORT'S TIES IN A PRINTED SIDE (the burn-down list of step 8, A12; the user's question of 2026-11-30: "What do
     *  you think we should do for sort row order ties?"). A sort orders its rows by its keys and leaves the order of
     *  rows whose keys are equal to no one: Pure's sort is stable, and rows a database returns have no order before
     *  it. So a test's written golden is one of the orders the query allows, and lite's rows may be another. The
     *  print reads {@code keys}, the sort's key columns, to find the runs of tied rows, and writes each run in the order
     *  the golden writes those rows -- the golden's {@code rows}, one text a row, or its {@code text}, the rows joined
     *  -- where the golden holds exactly that run's rows there; a run it does not, as the rows arrived. So the print
     *  equals the golden exactly where the golden is lite's rows with tied rows reordered, and the judge's equality is
     *  unchanged. */
    record Ties(List<String> keys, @com.legend.base.Nullable List<String> rows,
            @com.legend.base.Nullable String text) {
    }

    /** The note of {@code side}: its print, whether the judge is handed the text's lines, and its tail. */
    static String note(PrintedRelations.Side side, boolean lines) {
        return note(side, lines, null);
    }

    /** {@link #note(PrintedRelations.Side, boolean)}, its rows' ties written by {@code ties} where it is not null. */
    static String note(PrintedRelations.Side side, boolean lines, @com.legend.base.Nullable Ties ties) {
        if (ties != null && (side.form() != PureRelationTextWriter.Form.ROW_TEXTS || !side.tail().isEmpty()
                || (ties.text() == null) != (side.rowsJoinedBy() == null))) {
            throw new IllegalStateException("a sort's ties are read in the rows' texts alone, joined by the golden's"
                    + " text or listed by its rows, with nothing after them");
        }
        List<String> parts = new ArrayList<>();
        parts.add(side.form().name());
        parts.add(lines ? "L" : "T");
        // whether the printed list (the rows' texts, a split's pieces) is sorted where it is printed
        parts.add(side.sorted() ? "S" : "U");
        // a row's text: its parts in order (a literal's text; a cell's column and how its empty cell prints), then
        // what joins the rows where something does
        parts.add(String.valueOf(side.row().size()));
        for (PureRelationText.RowPart part : side.row()) {
            switch (part) {
                case PureRelationText.RowPart.Literal literal -> {
                    parts.add("L");
                    parts.add(literal.text());
                }
                case PureRelationText.RowPart.Cell cell -> {
                    parts.add(cell.orTdsNull() ? "N" : "C");
                    parts.add(cell.column());
                }
            }
        }
        parts.add(side.rowsJoinedBy() == null ? "0" : "1");
        parts.add(side.rowsJoinedBy() == null ? "" : side.rowsJoinedBy());
        // a sort's ties: its key columns, then the golden's rows or its text
        parts.add(ties == null ? "0" : String.valueOf(ties.keys().size()));
        if (ties != null) {
            parts.addAll(ties.keys());
            if (ties.text() != null) {
                parts.add("T");
                parts.add(ties.text());
            } else {
                List<String> golden = java.util.Objects.requireNonNull(ties.rows());
                parts.add("L");
                parts.add(String.valueOf(golden.size()));
                parts.addAll(golden);
            }
        }
        for (PrintTail step : side.tail()) {
            switch (step) {
                case PrintTail.Replace r -> {
                    parts.add("R");
                    parts.add(r.target());
                    parts.add(r.replacement());
                }
                case PrintTail.Trim t -> parts.add("M");
                case PrintTail.Length l -> parts.add("N");
                case PrintTail.StartsWith s -> {
                    parts.add("S");
                    parts.add(s.prefix());
                }
                case PrintTail.EndsWith e -> {
                    parts.add("E");
                    parts.add(e.suffix());
                }
                case PrintTail.Contains c -> {
                    parts.add("C");
                    parts.add(c.part());
                }
                case PrintTail.IndexOf i -> {
                    parts.add("I");
                    parts.add(i.part());
                    parts.add(i.from() == null ? "" : String.valueOf(i.from()));
                }
                case PrintTail.Split p -> {
                    parts.add("P");
                    parts.add(p.token());
                }
                case PrintTail.Joined j -> {
                    parts.add("J");
                    parts.add(j.before());
                    parts.add(j.after());
                }
            }
        }
        for (String p : parts) {
            if (p.contains(SEP)) {
                throw new IllegalStateException("a print's note holds its own separator");
            }
        }
        return String.join(SEP, parts);
    }

    /** The side's text: what upstream prints for {@code rows} by {@code note}, its tail applied. */
    public static String text(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return answer(String.class, "a text", note, columns, rows);
    }

    /** The side's text as its lines, or the pieces a final {@code split} cuts it into. */
    public static List<String> lines(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        List<?> pieces = answer(List.class, "a text's lines", note, columns, rows);
        List<String> out = new ArrayList<>();
        for (Object piece : pieces) {
            out.add((String) piece);
        }
        return out;
    }

    /** The Integer the tail's last step answers over the side's text. */
    public static long integer(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return answer(Long.class, "an Integer", note, columns, rows);
    }

    /** The Boolean the tail's last step answers over the side's text. */
    public static boolean truth(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        return answer(Boolean.class, "a Boolean", note, columns, rows);
    }

    /** {@link #print}'s answer as the {@code type} the plan states for the side; a note that answers another is the
     *  door's marker and its note disagreeing, raised by name. */
    private static <T> T answer(Class<T> type, String what, String note, List<ExecutionPlan.Column> columns,
            List<List<Object>> rows) {
        Object answer = print(note, columns, rows);
        if (!type.isInstance(answer)) {
            throw new IllegalStateException("a printed side the plan states answers " + what + ", and its note a "
                    + answer.getClass().getSimpleName());
        }
        return type.cast(answer);
    }

    /** The text upstream prints for {@code rows} by {@code note}, its tail applied: a String, its lines, the pieces
     *  a final {@code split} cuts it into, or the Integer or Boolean the tail's last step answers. */
    static Object print(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        String[] parts = note.split(SEP, -1);
        PureRelationTextWriter.Form form = PureRelationTextWriter.Form.valueOf(parts[0]);
        boolean lines = parts[1].equals("L");
        boolean sorted = parts[2].equals("S");
        int rowParts = Integer.parseInt(parts[3]);
        List<PureRelationText.RowPart> row = new ArrayList<>();
        for (int p = 0; p < rowParts; p++) {
            String kind = parts[4 + 2 * p];
            String text = parts[5 + 2 * p];
            row.add(kind.equals("L") ? new PureRelationText.RowPart.Literal(text)
                    : new PureRelationText.RowPart.Cell(text, kind.equals("N")));
        }
        int after = 4 + 2 * rowParts;
        String rowsJoinedBy = parts[after].equals("1") ? parts[after + 1] : null;
        int at = after + 2;
        int keyCount = Integer.parseInt(parts[at++]);
        Ties ties = null;
        if (keyCount > 0) {
            List<String> keys = List.of(java.util.Arrays.copyOfRange(parts, at, at + keyCount));
            at += keyCount;
            if (parts[at].equals("T")) {
                ties = new Ties(keys, null, parts[at + 1]);
                at += 2;
            } else {
                int n = Integer.parseInt(parts[at + 1]);
                ties = new Ties(keys, List.of(java.util.Arrays.copyOfRange(parts, at + 2, at + 2 + n)), null);
                at += 2 + n;
            }
        }
        List<PrintTail> tail = new ArrayList<>();
        for (int i = at; i < parts.length; ) {
            switch (parts[i]) {
                case "R" -> {
                    tail.add(new PrintTail.Replace(parts[i + 1], parts[i + 2]));
                    i += 3;
                }
                case "M" -> {
                    tail.add(new PrintTail.Trim());
                    i += 1;
                }
                case "N" -> {
                    tail.add(new PrintTail.Length());
                    i += 1;
                }
                case "S" -> {
                    tail.add(new PrintTail.StartsWith(parts[i + 1]));
                    i += 2;
                }
                case "E" -> {
                    tail.add(new PrintTail.EndsWith(parts[i + 1]));
                    i += 2;
                }
                case "C" -> {
                    tail.add(new PrintTail.Contains(parts[i + 1]));
                    i += 2;
                }
                case "I" -> {
                    tail.add(new PrintTail.IndexOf(parts[i + 1], parts[i + 2].isEmpty() ? null
                            : Long.valueOf(parts[i + 2])));
                    i += 3;
                }
                case "P" -> {
                    tail.add(new PrintTail.Split(parts[i + 1]));
                    i += 2;
                }
                case "J" -> {
                    tail.add(new PrintTail.Joined(parts[i + 1], parts[i + 2]));
                    i += 3;
                }
                default -> throw new IllegalStateException("a print's note names no step: " + parts[i]);
            }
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
