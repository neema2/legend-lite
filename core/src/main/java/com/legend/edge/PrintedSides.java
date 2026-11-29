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
 * the note back here, and this writes upstream's text with the edge's one printer. Nothing is compared here.
 */
public final class PrintedSides {

    private PrintedSides() {
    }

    private static final String SEP = "\u0001";

    /** The note of {@code side}: its print, whether the judge is handed the text's lines, and its tail. */
    static String note(PrintedRelations.Side side, boolean lines) {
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
        List<PrintTail> tail = new ArrayList<>();
        for (int i = after + 2; i < parts.length; ) {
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
        if (form == PureRelationTextWriter.Form.ROW_TEXTS && rowsJoinedBy == null) {
            // the rows' texts, a list: nothing reads one further
            return sortedIf(sorted, PureRelationText.rowTexts(columns, rows, row));
        }
        String text = switch (form) {
            case ROW_TEXTS -> String.join(java.util.Objects.requireNonNull(rowsJoinedBy),
                    sortedIf(sorted, PureRelationText.rowTexts(columns, rows, row)));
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
