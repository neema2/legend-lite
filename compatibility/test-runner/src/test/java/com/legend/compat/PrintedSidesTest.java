// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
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
    @DisplayName("a run is the rows the sort ties, by the key's value as the database compares it: -0.0 and 0.0 are one"
            + " run, and so is a NaN with a NaN and a Decimal with its value at another scale (the burn-down list's G7:"
            + " -0.0 and 0.0 were two runs, so their rows kept the database's order where the golden wrote the other)")
    void aRunIsTheRowsTheSortTiesByValue() {
        List<ExecutionPlan.Column> columns = List.of(
                new ExecutionPlan.Column("x", "Float", new ExecutionPlan.Multiplicity(1, 1), null, null, null),
                column("first"));
        assertArrayEquals(new int[] {0, 0, 1, 1, 2}, PrintedSides.runs(columns, List.of(
                Arrays.asList((Object) 0.0, "a"), Arrays.asList((Object) (-0.0), "b"),
                Arrays.asList((Object) Double.NaN, "c"), Arrays.asList((Object) Double.NaN, "d"),
                Arrays.asList((Object) 1.0, "e")), List.of("x")));
        List<ExecutionPlan.Column> decimals = List.of(
                new ExecutionPlan.Column("d", "Decimal", new ExecutionPlan.Multiplicity(1, 1), null, null, null),
                column("first"));
        assertArrayEquals(new int[] {0, 0, 1}, PrintedSides.runs(decimals, List.of(
                Arrays.asList((Object) new java.math.BigDecimal("1.0"), "a"),
                Arrays.asList((Object) new java.math.BigDecimal("1.00"), "b"),
                Arrays.asList((Object) new java.math.BigDecimal("2"), "c")), List.of("d")));
        // written in the golden's order: the run of -0.0 and 0.0 is one, so the golden's order of its rows is taken
        PrintedSides.Ties ties = new PrintedSides.Ties(List.of("x"), List.of("-0.0,b", "0.0,a", "1.0,e"), null);
        List<List<Object>> rows = List.of(Arrays.asList((Object) 0.0, "a"), Arrays.asList((Object) (-0.0), "b"),
                Arrays.asList((Object) 1.0, "e"));
        assertEquals(List.of("-0.0,b", "0.0,a", "1.0,e"), PrintedSides.tiesAsTheGolden(
                List.of("0.0,a", "-0.0,b", "1.0,e"), PrintedSides.runs(columns, rows, List.of("x")), ties, null));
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

    @Test
    @DisplayName("a printed side answers one column, value, of the type its print answers -- a String, its lines, an"
            + " Integer or a Boolean -- the one mapping the planned shape and the run's print both read (the burn-down"
            + " list's G8)")
    void aPrintedSideAnswersOneColumnOfItsPrintsType() {
        TestPlan.Side operand = new TestPlan.Side.FusedCell(0, 0, List.of(column("last")));
        PrintedSides.Print print = new PrintedSides.Print(com.legend.edge.PureRelationTextWriter.Form.TO_STRING, false,
                false, List.of(), null, null, List.of(), List.of(), null);
        java.util.Map<TestPlan.Side.Printed.Answers, String> expected = java.util.Map.of(
                TestPlan.Side.Printed.Answers.TEXT, "value String [1]",
                TestPlan.Side.Printed.Answers.LINES, "value String [*]",
                TestPlan.Side.Printed.Answers.INTEGER, "value Integer [1]",
                TestPlan.Side.Printed.Answers.BOOLEAN, "value Boolean [1]");
        for (TestPlan.Side.Printed.Answers answers : TestPlan.Side.Printed.Answers.values()) {
            ExecutionPlan.Column value = new TestPlan.Side.Printed(operand, answers, false, print).value();
            assertEquals(expected.get(answers), value.name() + " " + value.type() + " " + value.multiplicity().text(),
                    answers.toString());
        }
    }

    /** A serialize's values as legend-engine's JsonBuilder writes them (step 8's round 2, R1 (a)): one root bare, cut
     *  from the database's array as written (no number spelled again); none or several the array; an object as is. */
    @Test
    void aSerializesValuesWriteOneRootBare_cutAsTheDatabaseWroteIt() {
        assertEquals("{\"a\":1.50,\"b\":[1,2]}", PrintedSides.oneRootBare("[{\"a\":1.50,\"b\":[1,2]}]"));
        assertEquals("{\"a\":1}", PrintedSides.oneRootBare(" [ {\"a\":1} ] "));
        assertEquals("[{\"a\":1},{\"a\":2}]", PrintedSides.oneRootBare("[{\"a\":1},{\"a\":2}]"));
        assertEquals("[]", PrintedSides.oneRootBare("[]"));
        assertEquals("{\"a\":[1]}", PrintedSides.oneRootBare("{\"a\":[1]}"));
        assertEquals("{\"builder\":{\"_type\":\"json\"},\"values\":{\"a\":1}}",
                PrintedSides.jsonBuilder(List.of(column("result")), List.of(List.of("[{\"a\":1}]"))));
    }
}
