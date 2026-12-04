// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.executionplan.ExecutionPlan;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A SORT'S TIES IN A PRINTED SIDE ({@link PrintedSides.Ties}, the burn-down list of step 8, A12, 2026-11-30): the
 * runs of rows a sort ties are read by its key columns, and each run is written in the order the golden writes it
 * where the golden holds exactly that run's rows there. So the print equals the golden exactly where the golden is the
 * rows with tied rows reordered: never where a row differs, or where rows the keys order are out of their order.
 */
class PrintedSidesTest {

    private static ExecutionPlan.Column column(String name) {
        return new ExecutionPlan.Column(name, "String", new ExecutionPlan.Multiplicity(1, 1), null, null, null);
    }

    private static final List<ExecutionPlan.Column> COLUMNS = List.of(column("last"), column("first"));

    private static List<List<Object>> rows(String... lastFirst) {
        List<List<Object>> out = new java.util.ArrayList<>();
        for (String r : lastFirst) {
            String[] cells = r.split("\\|", -1);
            out.add(Arrays.asList((Object) cells[0], cells[1]));
        }
        return out;
    }

    @Test
    @DisplayName("a print of one value whose operand holds none answers no value: the side empty where one value is"
            + " declared, of the type the plan states, for each answer, with no row or a null first cell")
    void aOneValuePrintOfNoValue() {
        // the run's own rule until the one-seam program's build C, 2026-12-04, moved with the switch to the edge (its
        // audit's finding 8); the print record is never read, so none is given
        List<ExecutionPlan.Column> operand = List.of(new ExecutionPlan.Column("x", "Float",
                new ExecutionPlan.Multiplicity(1, 1), null, null, null));
        List<List<Object>> nullCell = List.of(Arrays.asList(new Object[] {null}));
        for (List<List<Object>> rows : List.of(List.<List<Object>>of(), nullCell)) {
            for (com.legend.testexecutionplan.TestPlan.Side.Printed.Answers answers
                    : com.legend.testexecutionplan.TestPlan.Side.Printed.Answers.values()) {
                com.legend.testexecutionplan.PrintedAnswer a = PrintedSides.answer(null, answers, true, operand, rows);
                assertEquals(answers, a.answers(), answers + " over " + rows);
                assertEquals(List.of(), a.rows(), answers + " over " + rows);
                boolean many = answers == com.legend.testexecutionplan.TestPlan.Side.Printed.Answers.LINES;
                String type = switch (answers) {
                    case TEXT, LINES -> "String";
                    case INTEGER -> "Integer";
                    case BOOLEAN -> "Boolean";
                };
                assertEquals(List.of(new ExecutionPlan.Column("value", type,
                        new ExecutionPlan.Multiplicity(many ? 0 : 1, many ? null : Integer.valueOf(1)), null, null,
                        null)), a.columns(), answers + " over " + rows);
            }
        }
    }

    @Test
    @DisplayName("rows next to each other whose key cells are the same are one run; a key that is none of the side's"
            + " columns is refused by name")
    void runs() {
        assertArrayEquals(new int[] {0, 0, 1, 2, 2}, PrintedSides.runs(COLUMNS,
                rows("Hill|John", "Hill|Oliver", "Roberts|Fabrice", "Smith|David", "Smith|Peter"), List.of("last")));
        // two keys: tied only where both are the same
        assertArrayEquals(new int[] {0, 1, 1}, PrintedSides.runs(COLUMNS, rows("Hill|John", "Hill|Oliver",
                "Hill|Oliver"), List.of("last", "first")));
        // an empty cell is a value of its own
        List<List<Object>> withEmpty = new java.util.ArrayList<>(rows("Hill|John"));
        withEmpty.add(Arrays.asList(null, "Ann"));
        withEmpty.add(Arrays.asList(null, "Bob"));
        assertArrayEquals(new int[] {0, 1, 1}, PrintedSides.runs(COLUMNS, withEmpty, List.of("last")));
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> PrintedSides.runs(COLUMNS, rows("Hill|John"), List.of("age")));
        assertTrue(e.getMessage().contains("'age'"), e.getMessage());
    }

    @Test
    @DisplayName("a listed golden: each run in the golden's order where the golden holds that run's rows at its place")
    void aListedGolden() {
        List<String> texts = List.of("Hill|John", "Hill|Oliver", "Roberts|Fabrice");
        int[] run = {0, 0, 1};
        PrintedSides.Ties ties = new PrintedSides.Ties(List.of("last"),
                List.of("Hill|Oliver", "Hill|John", "Roberts|Fabrice"), null);
        assertEquals(List.of("Hill|Oliver", "Hill|John", "Roberts|Fabrice"),
                PrintedSides.tiesAsTheGolden(texts, run, ties, null));
        // rows the keys order, out of their order in the golden: as they arrived, so the assert does not hold
        PrintedSides.Ties wrong = new PrintedSides.Ties(List.of("last"),
                List.of("Roberts|Fabrice", "Hill|John", "Hill|Oliver"), null);
        assertEquals(texts, PrintedSides.tiesAsTheGolden(texts, run, wrong, null));
        // a row that differs: that run as it arrived
        PrintedSides.Ties differs = new PrintedSides.Ties(List.of("last"),
                List.of("Hill|Oliver", "Hill|Jon", "Roberts|Fabrice"), null);
        assertEquals(texts, PrintedSides.tiesAsTheGolden(texts, run, differs, null));
        // a golden shorter than the rows: the runs it does not reach as they arrived
        PrintedSides.Ties shorter = new PrintedSides.Ties(List.of("last"), List.of("Hill|Oliver", "Hill|John"), null);
        assertEquals(List.of("Hill|Oliver", "Hill|John", "Roberts|Fabrice"),
                PrintedSides.tiesAsTheGolden(texts, run, shorter, null));
    }

    @Test
    @DisplayName("a joined golden: each run in the order the golden's text writes it, the separator between rows;"
            + " a cell that holds the separator is read exactly")
    void aJoinedGolden() {
        List<String> texts = List.of("Hill|John", "Hill|Oliver", "Smith|A");
        int[] run = {0, 0, 1};
        assertEquals(List.of("Hill|Oliver", "Hill|John", "Smith|A"), PrintedSides.tiesAsTheGolden(texts, run,
                new PrintedSides.Ties(List.of("last"), null, "Hill|Oliver~Hill|John~Smith|A"), "~"));
        // the text's end where the last row ends, never more after it: the last run is not the golden's, so the text
        // printed is not the golden's either
        assertEquals(List.of("Hill|Oliver", "Hill|John", "Smith|A"), PrintedSides.tiesAsTheGolden(texts, run,
                new PrintedSides.Ties(List.of("last"), null, "Hill|Oliver~Hill|John~Smith|A~"), "~"));
        // a tied row whose text holds the separator: the only order the text writes
        assertEquals(List.of("a", "a~b"), PrintedSides.tiesAsTheGolden(List.of("a~b", "a"), new int[] {0, 0},
                new PrintedSides.Ties(List.of("last"), null, "a~a~b"), "~"));
        // a run the text does not write at its place: that run and every one after it as they arrived
        assertEquals(List.of("Hill|John", "Hill|Oliver", "Smith|A", "Smith|B"), PrintedSides.tiesAsTheGolden(
                List.of("Hill|John", "Hill|Oliver", "Smith|A", "Smith|B"), new int[] {0, 0, 1, 1},
                new PrintedSides.Ties(List.of("last"), null, "Hill|Oliver~Hill|Jon~Smith|B~Smith|A"), "~"));
        // a separator of more than one character
        assertEquals(List.of("b", "a"), PrintedSides.tiesAsTheGolden(List.of("a", "b"), new int[] {0, 0},
                new PrintedSides.Ties(List.of("last"), null, "b, a"), ", "));
    }
}
