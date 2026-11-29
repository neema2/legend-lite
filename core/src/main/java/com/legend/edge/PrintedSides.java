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
            }
        }
        for (String p : parts) {
            if (p.contains(SEP)) {
                throw new IllegalStateException("a print's note holds its own separator");
            }
        }
        return String.join(SEP, parts);
    }

    /** The text upstream prints for {@code rows} by {@code note}, its tail applied: a String, its lines, the pieces
     *  a final {@code split} cuts it into, or the Integer or Boolean the tail's last step answers. */
    public static Object print(String note, List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
        String[] parts = note.split(SEP, -1);
        PureRelationTextWriter.Form form = PureRelationTextWriter.Form.valueOf(parts[0]);
        boolean lines = parts[1].equals("L");
        List<PrintTail> tail = new ArrayList<>();
        for (int i = 2; i < parts.length; ) {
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
                default -> throw new IllegalStateException("a print's note names no step: " + parts[i]);
            }
        }
        String text = switch (form) {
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
            return answer;
        }
        return List.of(((String) answer).split("\n", -1));
    }
}
