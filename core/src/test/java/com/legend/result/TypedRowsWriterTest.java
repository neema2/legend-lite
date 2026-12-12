// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.executionplan.ExecutionPlan;
import com.legend.executionplan.ExecutionPlan.Column;
import com.legend.executionplan.ExecutionPlan.TdsResult.Shape;
import com.legend.json.Json;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LITE'S TYPED ROWS, STREAMED ({@link TypedRowsWriter}; #171's step 1, 2026-12-11, the owner's ruling of 2026-12-09 on
 * #165, one streaming mode for every answer): {@code query/run}'s JSON answer is written as the run makes it -- the
 * frame and the columns when the run announces them, each batch's rows as the batch arrives -- and it is the text the
 * route built until then, a tree of every cell printed once the run ended ({@link Tree}, that build kept here as the
 * reference, as {@code CellTextDirectTest} keeps the node path beside the direct write). The spike that measured the
 * change before it was built: docs/records/json-stream-spike-2026-12-11/README.md.
 */
class TypedRowsWriterTest {

    private static final ExecutionPlan.Multiplicity ONE = new ExecutionPlan.Multiplicity(1, 1);

    @Test
    @DisplayName("each batch's rows are written as the batch arrives, before the run ends")
    void eachBatchIsWrittenAsItArrives() throws IOException {
        StringWriter out = new StringWriter();
        List<Column> columns = List.of(col("ID", "Integer", "BIGINT"), col("S", "String", "VARCHAR"));
        Batcher b = new Batcher(columns, new TypedRowsWriter(out, Shape.RELATION), 2);
        b.start();
        String announced = out.toString();
        b.row(List.of(1L, "a"));
        b.row(List.of(2L, "b"));
        String afterOneBatch = out.toString();
        b.row(List.of(3L, "c"));
        b.end();
        String frame = "{\"shape\":\"RELATION\",\"columns\":[{\"name\":\"ID\",\"type\":\"Integer\"},"
                + "{\"name\":\"S\",\"type\":\"String\"}],\"rows\":[";
        assertEquals(frame, announced, "the frame goes when the columns are announced");
        assertEquals(frame + "[1,\"a\"],[2,\"b\"]", afterOneBatch, "the first batch goes when it is full");
        assertEquals(frame + "[1,\"a\"],[2,\"b\"],[3,\"c\"]]}", out.toString());
    }

    @Test
    @DisplayName("the text is the tree the route built until #171's step 1, for every cell kind, shape and batch size")
    void theTextIsTheTreeTheRouteBuilt() {
        List<Column> columns = List.of(
                col("I", "Integer", "BIGINT"), col("DEC", "Decimal", "DECIMAL(20,3)"), col("F", "Float", "DOUBLE"),
                col("S", "String", "VARCHAR"), col("B", "Boolean", "BOOLEAN"),
                col("D", "StrictDate", "DATE", ExecutionPlan.Precision.DAY),
                col("TS", "DateTime", "TIMESTAMP", ExecutionPlan.Precision.INSTANT),
                col("T", "StrictTime", "TIME"), col("a \"q\" \\ \n name", "String", "VARCHAR"),
                many("L", "Decimal", "DECIMAL(10,2)[]"), many("LI", "Integer", "BIGINT[]"),
                col("P", "meta::pure::functions::collection::Pair<Integer, Decimal>",
                        "STRUCT<first BIGINT, second DECIMAL>"),
                col("O", "model::Thing", "STRUCT<amount DECIMAL>"));
        Map<String, Object> thing = new LinkedHashMap<>();
        thing.put("amount", new BigDecimal("1.50"));
        thing.put("f", 1.0);
        thing.put("__id", "o1");
        List<List<?>> rows = List.of(
                Arrays.asList(9223372036854775807L, new BigDecimal("2.500"), 1.0, "say \"hi\" \\ / \u0001 ü 日本 😀",
                        true, date("2024-01-02"), date("2024-01-02T10:30:00.5"), time("10:30:00"), "x",
                        List.of(new BigDecimal("1.50"), new BigDecimal("2")), List.of(1L, 2L),
                        Map.of("first", 1L, "second", new BigDecimal("3.10")), thing),
                Arrays.asList(new BigInteger("170141183460469231731687303715884105727"), new BigDecimal("-0.000"),
                        -0.0, "", false, date("1970-01-01"), date("1970-01-01T00:00:00"), time("00:00:00"), "",
                        List.of(), List.of(), Map.of("first", 0L, "second", new BigDecimal("0")), Map.of()),
                Arrays.asList(-1L, new BigDecimal("1E+3"), Double.NaN, "\t\n\r", true, null, null, null, null, null,
                        null, null, null),
                Arrays.asList(0L, new BigDecimal("0.001"), Double.POSITIVE_INFINITY, "a", null, null, null, null, null,
                        null, null, null, null),
                Arrays.asList(null, null, Double.NEGATIVE_INFINITY, null, null, null, null, null, null, null, null,
                        null, null),
                Arrays.asList(1L, new BigDecimal("123456789012345678901234567890.123"), 1e15, "b", null, null, null,
                        null, null, null, null, null, null),
                Arrays.asList(2L, new BigDecimal("7"), 2.5e-7, "c", null, null, null, null, null, null, null, null,
                        null),
                Arrays.asList(3L, new BigDecimal("0.1"), 123456789123456789.99, "d", null, null, null, null, null,
                        null, null, null, null),
                Arrays.asList(4L, new BigDecimal("5"), 1.0e-4, "\"x\"", null, null, null, null, null, null, null, null,
                        null),
                // a Float the database carried as text (Batch.Doubles keeps a String beside its doubles)
                Arrays.asList(5L, new BigDecimal("5"), "a text under a Float column", "e", null, null, null, null,
                        null, null, null, null, null));
        List<String> differ = new ArrayList<>();
        int compared = 0;
        for (Shape shape : Shape.values()) {
            for (int capacity : new int[] {1, 2, 1024}) {
                for (int n : new int[] {0, 1, rows.size()}) {
                    compared++;
                    String tree = written(new Tree(shape), null, shape, columns, rows.subList(0, n), capacity);
                    String streamed = written(null, new StringWriter(), shape, columns, rows.subList(0, n), capacity);
                    if (!tree.equals(streamed)) {
                        differ.add(shape + ", batches of " + capacity + ", " + n + " rows\n  tree:     " + tree
                                + "\n  streamed: " + streamed);
                    }
                }
            }
        }
        // each kind alone, a row at a time: a refusal of one kind hides no other's spelling
        for (int i = 0; i < columns.size(); i++) {
            for (List<?> r : rows) {
                compared++;
                List<Column> one = List.of(columns.get(i));
                List<List<?>> cell = List.of(Arrays.asList(r.get(i)));
                String tree = written(new Tree(Shape.RELATION), null, Shape.RELATION, one, cell, 1);
                String streamed = written(null, new StringWriter(), Shape.RELATION, one, cell, 1);
                if (!tree.equals(streamed)) {
                    differ.add(columns.get(i).name() + " " + r.get(i) + "\n  tree:     " + tree + "\n  streamed: "
                            + streamed);
                }
            }
        }
        assertTrue(compared > 100, "compared " + compared);
        assertTrue(differ.isEmpty(), differ.size() + " of " + compared + " differ:\n" + String.join("\n", differ));
    }

    @Test
    @DisplayName("a run that tells a batch, or ends, before its columns is refused by name")
    void aRunThatToldNoColumnsIsRefused() {
        Batch.Builder rows = Batch.builder(List.of(col("ID", "Integer", "BIGINT")), 1);
        rows.add(List.of(1L));
        Batch batch = rows.build();
        assertThrows(IllegalStateException.class,
                () -> new TypedRowsWriter(new StringWriter(), Shape.RELATION).batch(batch));
        IllegalStateException ended = assertThrows(IllegalStateException.class,
                () -> new TypedRowsWriter(new StringWriter(), Shape.RELATION).end());
        assertEquals("the run ended without telling its answer's columns", ended.getMessage());
    }

    /** The answer's text, or its refusal: written by {@code tree}, else streamed into {@code out}. */
    private static String written(@com.legend.base.Nullable Tree tree, @com.legend.base.Nullable StringWriter out,
            Shape shape, List<Column> columns, List<List<?>> rows, int capacity) {
        try {
            Batcher b = new Batcher(columns, tree != null ? tree : new TypedRowsWriter(java.util.Objects.requireNonNull(
                    out), shape), capacity);
            b.start();
            for (List<?> r : rows) {
                b.row(r);
            }
            b.end();
            return tree != null ? tree.json() : java.util.Objects.requireNonNull(out).toString();
        } catch (RuntimeException | IOException e) {
            return "refused: " + e;
        }
    }

    /**
     * THE REFERENCE: the route's whole build of the typed rows until #171's step 1 ({@code LiteV1Planning.Answered},
     * kept here verbatim but for its name) -- a node for every cell, a list for every row, printed once the run ended.
     */
    private static final class Tree implements ResultSink {
        private final Map<String, Object> answer = new LinkedHashMap<>();
        private final List<Column> columns = new ArrayList<>();
        private final List<List<Json.Node>> rows = new ArrayList<>();

        Tree(Shape shape) {
            answer.put("shape", shape.name());
        }

        @Override
        public void columns(List<Column> answered) {
            columns.addAll(answered);
            answer.put("columns", answered.stream().map(c -> {
                Map<String, Object> column = new LinkedHashMap<>();
                column.put("name", c.name());
                column.put("type", c.type());
                return column;
            }).toList());
        }

        @Override
        public void batch(Batch batch) {
            for (int r = 0; r < batch.size(); r++) {
                List<Json.Node> row = new ArrayList<>(columns.size());
                for (int i = 0; i < columns.size(); i++) {
                    Object cell = batch.get(r, i);
                    Column c = columns.get(i);
                    row.add(cell instanceof BigDecimal d && !c.type().equals("Float")
                            ? Json.str(d.toPlainString()) : CellText.pureJson(cell, c));
                }
                rows.add(row);
            }
        }

        @Override
        public void end() {
            answer.put("rows", rows);
        }

        String json() {
            return Json.toCompact(answer);
        }
    }

    private static Column col(String name, String type, String slot) {
        return new Column(name, type, ONE, slot, null, null);
    }

    private static Column col(String name, String type, String slot, ExecutionPlan.Precision precision) {
        return new Column(name, type, ONE, slot, null, precision);
    }

    private static Column many(String name, String type, String slot) {
        return new Column(name, type, new ExecutionPlan.Multiplicity(0, null), slot, null, null);
    }

    private static com.legend.values.PureDateLiteral date(String text) {
        return com.legend.values.PureDateLiteral.parse(text);
    }

    private static com.legend.values.PureTimeLiteral time(String text) {
        return com.legend.values.PureTimeLiteral.parse(text);
    }
}
