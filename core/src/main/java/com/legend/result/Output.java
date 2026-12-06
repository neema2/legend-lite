// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.executionplan.ExecutionPlan;

import java.io.OutputStream;
import java.io.Writer;

/**
 * WHERE A RUN'S ANSWER GOES, as data (2026-11-09, the user's question "why do we have any callbacks, esp dangerous
 * ones that can break our tenet?"): the caller names a format and the stream it is written to, and the result library
 * makes the writer from the answer the plan states -- its shape, its columns, its statement -- before any statement
 * runs, so a format with no form for the answer refuses it untouched (a program's writes never land behind a refused
 * answer). Until then the caller handed the run a factory it called with the plan: the caller's code deciding inside
 * the run. {@link Rows}, the caller's own receiver of the answer, is output only: it is told the answer's shape and
 * handed its columns and rows, and decides nothing the run does. The set is closed: a new format is a new variant here.
 */
public sealed interface Output
        permits Output.JsonRows, Output.Csv, Output.Rows {

    /** lite's JSON rows ({@link JsonRowsWriter}). */
    record JsonRows(Writer out) implements Output {
    }

    /** CSV ({@link CsvWriter}). */
    record Csv(Writer out) implements Output {
    }

    // legend-engine's pure/v1 and Arrow answers are the compatibility edge's receivers (edge.EngineAnswers, W8 of
    // docs/records/d-plan-2026-11-16.md, 2026-11-16), written through Rows: told what the plan states of the answer
    // before any statement runs (ResultSink.answers, Answer.Stated)

    /** The caller's own receiver of the answer, output only ({@link ResultSink#answers}). */
    record Rows(ResultSink sink) implements Output {
    }

    /** The writer of {@code plan}'s answer in this format, made before any of the plan's statements runs -- or after,
     *  from the rows a run collected -- for {@code execution}, the id the run's door minted: a caller's receiver is told
     *  the answer ({@link Answer#of}: its shape, the run, what the plan states of it), once, here (the one-edition
     *  program's L7, census C35, 2026-12-03: until then the run told the receiver the id, and the plan was handed to it
     *  whole). */
    default ResultSink writerFor(ExecutionPlan plan, java.util.UUID execution) {
        Answer answer = Answer.of(plan, execution);
        return switch (this) {
            case JsonRows j -> new JsonRowsWriter(j.out(), answer.shape());
            // Pure's whole Result has no CSV form (piece 2(b), decision 2): refused by name before anything runs
            case Csv c when answer.stated() != null && answer.stated().columns() != null
                    && WholeResults.isOne(answer.stated().columns()) -> throw WholeResults.refused("CSV");
            case Csv c -> new CsvWriter(c.out(), answer.shape());
            case Rows r -> told(r.sink(), answer);
        };
    }

    /** The writer of an answer of {@code shape} that no plan states (a test body's last statement, a host side's
     *  rows), for the run {@code execution}: lite's own formats; the engine's need the plan's statement and columns and
     *  are refused by name. */
    default ResultSink writerFor(ExecutionPlan.TdsResult.Shape shape, java.util.UUID execution) {
        Answer answer = Answer.unstated(shape, execution);
        return switch (this) {
            case JsonRows j -> new JsonRowsWriter(j.out(), shape);
            case Csv c -> new CsvWriter(c.out(), shape);
            case Rows r -> told(r.sink(), answer);
        };
    }

    private static ResultSink told(ResultSink sink, Answer answer) {
        sink.answers(answer);
        return sink;
    }
}
