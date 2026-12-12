// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.executionplan.ExecutionPlan;
import com.legend.json.Json;

import java.io.IOException;
import java.io.Writer;
import java.math.BigDecimal;
import java.util.List;

/**
 * LITE'S TYPED ROWS, {@code query/run}'s JSON answer (lite's API v1 spec section 4), written as the run makes it
 * (#171's step 1, the owner's ruling of 2026-12-09 on #165: one streaming mode for every answer):
 * {@code {"shape":...,"columns":[{"name":...,"type":...}],"rows":[[cell,...],...]}}. The frame and the columns go out
 * when the run announces the columns, each batch's rows as the batch arrives, and the closing brackets at the end. Each
 * cell is lite's JSON token ({@link CellText#writePureJson}), but a Decimal: a {@code BigDecimal} cell of a column that
 * is not a Float is a JSON string of its plain digits (the spec's "a Decimal its exact text"; the route spelled it until
 * #171's step 1, {@code server.LiteV1Planning.Answered}). A graph fetch's object is a text cell, a JSON string. The
 * writer decides nothing: it spells each typed cell it is handed by the column's Pure type.
 */
public final class TypedRowsWriter implements ResultSink {

    private final Writer out;
    private final ExecutionPlan.TdsResult.Shape shape;
    /** The text of what is being written, handed to {@link #out} at the end of each step. */
    private final StringBuilder text = new StringBuilder();
    /** The answer's JSON, one writer for the whole answer, so its commas fall where one text would put them. */
    private final Json.Writer tokens = Json.compactWriter(text);
    /** The columns, once the run announces them. */
    private @com.legend.base.Nullable List<ExecutionPlan.Column> columns;

    public TypedRowsWriter(Writer out, ExecutionPlan.TdsResult.Shape shape) {
        this.out = out;
        this.shape = shape;
    }

    @Override
    public void columns(List<ExecutionPlan.Column> announced) throws IOException {
        columns = List.copyOf(announced);
        tokens.beginObject();
        tokens.name("shape").writeString(shape.name());
        tokens.name("columns").beginArray();
        for (ExecutionPlan.Column c : announced) {
            tokens.beginObject();
            tokens.name("name").writeString(c.name());
            tokens.name("type").writeString(c.type());
            tokens.endObject();
        }
        tokens.endArray();
        tokens.name("rows").beginArray();
        written();
    }

    @Override
    public void batch(Batch batch) throws IOException {
        List<ExecutionPlan.Column> cs = columns;
        if (cs == null) {
            throw new IllegalStateException("the run told a batch before its answer's columns");
        }
        for (int r = 0; r < batch.size(); r++) {
            tokens.beginArray();
            for (int i = 0; i < cs.size(); i++) {
                ExecutionPlan.Column c = cs.get(i);
                Object cell = batch.get(r, i);
                if (cell instanceof BigDecimal d && !c.type().equals("Float")) {
                    tokens.writeString(d.toPlainString());
                } else {
                    CellText.writePureJson(tokens, cell, c);
                }
            }
            tokens.endArray();
        }
        written();
        out.flush();
    }

    @Override
    public void end() throws IOException {
        if (columns == null) {
            // the words the route's whole answer refused it in until #171's step 1 (LiteV1Planning.Answered)
            throw new IllegalStateException("the run ended without telling its answer's columns");
        }
        tokens.endArray();
        tokens.endObject();
        written();
        out.flush();
    }

    /** What the step wrote, handed on. */
    private void written() throws IOException {
        out.write(text.toString());
        text.setLength(0);
    }
}
