// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.executionplan.ExecutionPlan;
import com.legend.result.Answer;
import com.legend.result.ArrowWriter;
import com.legend.result.Batch;
import com.legend.result.ResultSink;

import java.io.IOException;
import java.util.List;

/**
 * LEGEND-ENGINE'S ANSWERS OF A RUN, AS RECEIVERS (W8 of docs/records/d-plan-2026-11-16.md, D1.8, 2026-11-16): the
 * {@code pure/v1} execute answer ({@link PureV1Writer}) and its Arrow answer, written by the compatibility edge through
 * the run's {@code Output.Rows}, where the result library's own engine variants made them until then. The receiver is
 * told the answer before any statement runs ({@link ResultSink#answers}: its shape, its execution and what the plan
 * states of it, {@link Answer}; the one-edition program's L7, census C35, 2026-12-03: until then the execution's id
 * and the whole plan, two hooks of their own), so a relation's envelope is made -- and a column with no builder entry,
 * a value whose type the engine's builder has no spelling of, a value or a graph fetch under Arrow refused -- before a
 * write program changes anything, as before. A receiver told an answer no plan states refuses it by name; a test
 * body's answer is never one of these, by construction (no class of the test runner or of compatibility makes one,
 * {@code SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer}; the one-edition program's L7, census C35,
 * 2026-12-03: until then the receiver answered {@code ResultSink#needsAPlan} and the test run refused it). Since step
 * 8's part B (items 8 and 9, 2026-11-30) a value is answered too: a statement's elements in legend-engine's relational
 * frame of a {@code dataTypeBuilder}, and a folded constant bare ({@link PureV1Writer#value},
 * {@link PureV1Writer#bare}); a print at the end of a query is the door's ({@code PureV1Routes.execute}), written by
 * {@link PureV1Writer#printed}.
 */
public final class EngineAnswers {

    private EngineAnswers() {
    }

    /** LEGEND-ENGINE'S DOOR'S ONE CHOICE OF WRITER (build G2, the user's ruling 1 of 2026-12-07: the result writer's
     *  plumbing is the product's own layer, and each door's choice of writer is its presenter's one call site):
     *  {@code query} run on {@code runtime} by the door's {@code runner}, its answer written by {@code presented}, the
     *  receiver the route made (its execute answer, its Arrow answer, a lifted print's rows, a generator's one text).
     *  Every run of this door hands its writer here, and nowhere else (until then each of its four routes handed it). */
    static void run(com.legend.server.LiteV1Api.Runner runner, com.legend.TypedQuery query, String runtime,
            ResultSink presented) throws IOException {
        runner.run(query, runtime, new com.legend.result.Output.Rows(presented));
    }

    /** legend-engine's {@code pure/v1} execute answer onto {@code out}, its relation's envelope from {@code facts}. */
    public static ResultSink engine(java.io.Writer out, PureV1Writer.Facts facts) {
        return new Planned((answer, states) -> switch (answer.shape()) {
            case OBJECTS -> PureV1Writer.objects(out);
            case RELATION -> {
                String sql = statement(states);
                List<ExecutionPlan.Column> stated = states.columns();
                // the envelope from the plan's stated columns BEFORE any statement runs, so a column with no builder
                // entry refuses before a write program changes anything; made from the announced columns only where
                // the plan states none (a dynamic pivot's: the phase 3 audit, 2026-10-27)
                if (stated == null) {
                    yield PureV1Writer.relation(out, columns -> PureV1Writer.envelope(facts, sql, columns),
                            answer.execution());
                }
                PureV1Writer.Envelope made = PureV1Writer.envelope(facts, sql, stated);
                yield PureV1Writer.relation(out, columns -> made, answer.execution());
            }
            // a value (step 8's part B, item 8, 2026-11-30): the elements a statement answered, in legend-engine's
            // relational frame of a dataTypeBuilder; a value the program wrote and the plan answers with nothing sent
            // (a folded String or Boolean, register S199), bare, as legend-engine writes a ConstantResult; a value
            // whose type the engine's builder has no spelling of, refused by name before anything is sent
            case VALUE -> {
                if (states.writes()) {
                    // a program that writes answers its count: what legend-engine's API answers for a write is unasked,
                    // so it is refused here, before anything is sent -- its write never lands behind a refused answer
                    throw new com.legend.error.NotImplementedException("execute: a program that writes answers a "
                            + facts.value().shape() + " count, and legend-engine's answer of a write is unprobed");
                }
                if (!states.sendsTheAnswer()) {
                    yield PureV1Writer.bare(out);
                }
                if (states.columns() == null) {
                    throw new com.legend.error.NotImplementedException("execute: a value whose columns the data names"
                            + " (a raw grid's report) has no legend-engine answer");
                }
                yield PureV1Writer.value(out, PureV1Writer.valueEnvelope(facts.value(), statement(states)),
                        answer.execution());
            }
        }, "the engine's answer");
    }

    /** legend-engine's Arrow answer onto {@code out}: a relation under the envelope's metadata, a date's text in
     *  legend-pure's text ({@link Presenter#legendPureCells}); a graph fetch and a value refused. */
    public static ResultSink arrow(java.io.OutputStream out, PureV1Writer.Facts facts) {
        return new Planned((answer, states) -> switch (answer.shape()) {
            case OBJECTS -> {
                // Pure's whole Result of an execute(...) (piece 2(b), decision 2): no Arrow form, refused by name
                if (states.columns() != null && com.legend.result.WholeResults.isOne(states.columns())) {
                    throw com.legend.result.WholeResults.refused("ARROW_IPC");
                }
                throw new IllegalArgumentException("ARROW_IPC answers a relation query; a graph fetch "
                        + "under it is refused (upstream's answer unprobed)");
            }
            case RELATION -> {
                String sql = statement(states);
                List<ExecutionPlan.Column> stated = states.columns();
                // the JSON route's rule (engine above); the metadata's activity names the execution (the door's id)
                java.util.UUID ran = answer.execution();
                if (stated == null) {
                    yield Presenter.legendPureCells(new ArrowWriter(out,
                            columns -> PureV1Writer.arrowMetadata(facts, sql, columns, ran)));
                }
                PureV1Writer.envelope(facts, sql, stated);
                yield Presenter.legendPureCells(new ArrowWriter(out,
                        columns -> PureV1Writer.arrowMetadata(facts, sql, stated, ran)));
            }
            // a value under ARROW_IPC: what legend-engine answers is unasked, so refused by name (answered in JSON)
            case VALUE -> throw new com.legend.error.NotImplementedException("execute: a " + facts.value().shape()
                    + " result's ARROW_IPC serialization is unprobed (it is answered in the default JSON)");
        }, "the engine's Arrow answer");
    }

    /** The statement whose rows answer: a relation's and a sent value's (a constant the plan wrote is answered bare
     *  before this is asked). */
    private static String statement(Answer.Stated stated) {
        String sql = stated.statement();
        if (sql == null) {
            throw new IllegalStateException("not reached: a relation's answer is a statement's rows");
        }
        return sql;
    }

    /** A writer made from the answer and what its plan states of it. */
    @FunctionalInterface
    private interface Maker {
        ResultSink make(Answer answer, Answer.Stated stated);
    }

    /** A receiver that makes its writer when it is told the answer, and passes every call on to it. */
    private static final class Planned implements ResultSink {
        private final Maker maker;
        private final String what;
        private @com.legend.base.Nullable ResultSink writer;

        Planned(Maker maker, String what) {
            this.maker = maker;
            this.what = what;
        }

        @Override
        public void answers(Answer answer) {
            Answer.Stated stated = answer.stated();
            if (stated == null) {
                throw new IllegalArgumentException(what + " needs the statement and columns a plan states: a test "
                        + "body's answer is written in lite's formats");
            }
            writer = maker.make(answer, stated);
            writer.answers(answer);
        }

        private ResultSink writer() {
            if (writer == null) {
                throw new IllegalArgumentException(what + " was told no answer before its columns: it is written from "
                        + "the statement and columns a plan states");
            }
            return writer;
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) throws IOException {
            writer().columns(columns);
        }

        @Override
        public void batch(Batch batch) throws IOException {
            writer().batch(batch);
        }

        @Override
        public void end() throws IOException {
            writer().end();
        }
    }
}
