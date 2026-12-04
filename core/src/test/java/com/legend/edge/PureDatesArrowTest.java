// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;
import com.legend.result.ArrowWriter;
import com.legend.result.Batch;
import com.legend.result.ResultSink;
import com.legend.values.PureDateLiteral;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PURE/V1 ARROW ROUTE WRITES LEGEND-PURE'S DATE TEXT (W4's audit, 2026-11-16, DoD-2: an edge answer does not move
 * with the product's): a TEMPORAL_TEXT cell and a nested date, in the exact text the route answered before W4
 * ({@link Presenter#legendPureCells}, in front of the product's writer: {@code +0000}, a value at its written precision, a
 * timestamp cell at nine digits), where the product's writer alone writes register S312's six digits and Z. Arrow's
 * utf8 data is the text's bytes, uncompressed, so each is found in the stream as it is. The receiver at the edge since
 * the one-edition program's L7 (census C34, 2026-12-03): a list's dates are re-spelled each, a text passes as it is.
 */
class PureDatesArrowTest {

    private static final ExecutionPlan.Column WRITTEN = new ExecutionPlan.Column("written", "Date",
            new ExecutionPlan.Multiplicity(0, 1), "TEMPORAL_TEXT", null, ExecutionPlan.Precision.WRITTEN);
    private static final ExecutionPlan.Column INSTANT = new ExecutionPlan.Column("instant", "Date",
            new ExecutionPlan.Multiplicity(0, 1), "TEMPORAL_TEXT", null, ExecutionPlan.Precision.INSTANT);
    private static final ExecutionPlan.Column NESTED = new ExecutionPlan.Column("nested", "p::C",
            new ExecutionPlan.Multiplicity(0, 1), null, null, null);

    private static final ExecutionPlan.Column LIST = new ExecutionPlan.Column("list", "List<Date>",
            new ExecutionPlan.Multiplicity(0, 1), "ARRAY<TEMPORAL_TEXT>", null, ExecutionPlan.Precision.WRITTEN);
    private static final ExecutionPlan.Column TEXT = new ExecutionPlan.Column("text", "String",
            new ExecutionPlan.Multiplicity(0, 1), null, null, null);

    private static String arrow(Function<ArrowWriter, ResultSink> front) throws Exception {
        List<ExecutionPlan.Column> columns = List.of(WRITTEN, INSTANT, NESTED, LIST, TEXT);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ResultSink w = front.apply(new ArrowWriter(out, cs -> Map.of()));
        w.columns(columns);
        Batch.Builder b = Batch.builder(columns, 1);
        b.add(List.of(PureDateLiteral.parse("2024-01-02T10:30"), PureDateLiteral.parse("2024-01-02T10:30:00"),
                Map.of("at", PureDateLiteral.parse("2024-01-02T10:30")),
                List.of(PureDateLiteral.parse("2024-01-02T11:45"), PureDateLiteral.parse("2024-01-03T12:15")),
                "a [text], {as=it is}"));
        w.batch(b.build());
        w.end();
        return new String(out.toByteArray(), StandardCharsets.ISO_8859_1);
    }

    @Test
    void theEdgesRouteWritesLegendPuresText() throws Exception {
        String edge = arrow(Presenter::legendPureCells);
        assertTrue(edge.contains("2024-01-02T10:30+0000"), "a written minute, legend-pure's zone");
        assertTrue(edge.contains("2024-01-02T10:30:00.000000000+0000"), "a timestamp cell, nine digits and +0000");
        assertTrue(edge.contains("{\"at\":\"2024-01-02T10:30+0000\"}"), "a nested date, legend-pure's text");
        assertFalse(edge.contains("Z\""), "no product zone in a nested date");
        assertTrue(edge.contains("2024-01-02T11:45+0000") && edge.contains("2024-01-03T12:15+0000"),
                "a list's dates, each legend-pure's text");
        assertTrue(edge.contains("a [text], {as=it is}"), "a String, as it is");
    }

    @Test
    void theProductWritesSixDigitsAndZ() throws Exception {
        String product = arrow(w -> w);
        assertTrue(product.contains("2024-01-02T10:30:00.000000000Z"), "S312's text");
        assertTrue(product.contains("{\"at\":\"2024-01-02T10:30:00.000000000Z\"}"), "a nested date, S312's text");
        assertFalse(product.contains("+0000"), "no legend-pure zone in the product's answer");
        assertTrue(product.contains("2024-01-02T11:45:00.000000000Z"), "a list's date, S312's text");
        assertTrue(product.contains("a [text], {as=it is}"), "a String, as it is");
    }
}
