// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * THE REFUSAL OF legend-engine's RESULT ENVELOPE (Phase 6's B5, 2026-11-17, the orchestrator's ruling, told to the
 * user): an {@code executeLegendQuery}'s relation, serialized or class envelope that no compatibility door printed at
 * the edge is refused at planning by the frame planner, on every door, by this one sentence in the LOWER phase,
 * pointing to the product's result writers. (Until 2026-11-30 the product's form of the planner's
 * {@code ExecutedValues} kind refused a serialized root's and the plan style's {@code lowering.ResultEnvelopes} facet
 * the rest at lowering: both gone, part B's B8a and B8b -- the doors print the envelopes in Java where a test reads
 * them.) In the planner since 2026-12-03 (census C12d: the product's lowering form that held it went with its kind).
 */
class ResultEnvelopeRefusalTest {

    static final String SENTENCE = "executeLegendQuery's result is legend-engine's JSON: a compatibility door prints it"
            + " at the edge where a test reads it by a walk of legend-pure's JSON functions; the product writes a query's"
            + " rows by its result writers (JSON, CSV, Arrow)";

    @Test
    void theRefusalIsOneSentenceInTheLowerPhase() {
        ModelException e = FramePlanner.envelopeRefused();
        assertEquals(LegendCompileException.Phase.LOWER, e.phase());
        assertEquals(SENTENCE, e.getMessage());
    }
}
