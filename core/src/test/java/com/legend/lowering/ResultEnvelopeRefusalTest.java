// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.Compiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.database.PlanStyle;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * THE PRODUCT REFUSES legend-engine's RESULT ENVELOPE (Phase 6's B5, 2026-11-17, the orchestrator's ruling, told to the
 * user): an {@code executeLegendQuery}'s serialized envelope is the compatibility edge's; the product's form of the
 * planner's {@code ExecutedValues} kind refuses it at planning, by name, in the LOWER phase, pointing to its result
 * writers. (A relation's and a class root's envelopes, the plan style's {@code lowering.ResultEnvelopes} facet over a
 * STYLED value and refused here at lowering too: gone 2026-11-30, part B's B8a -- a compatibility door prints a
 * relation's at the edge where a test reads it, and the frame planner refuses any other reading of either by this
 * sentence, on every door.)
 */
class ResultEnvelopeRefusalTest {

    static final String SENTENCE = "executeLegendQuery's result is legend-engine's JSON: a compatibility door prints it"
            + " at the edge where a test reads it by a walk of legend-pure's JSON functions; the product writes a query's"
            + " rows by its result writers (JSON, CSV, Arrow)";

    private static TypedSpec expression(String query) {
        return Compiler.query(Compiler.compileModel(""), query).expression();
    }

    @Test
    void theProductsFormRefusesTheEnvelopeByName() {
        TypedSpec chain = expression("|'x'");
        com.legend.planner.ExecutedValues form = PlanStyle.PRODUCT.twoForm(com.legend.planner.ExecutedValues.class,
                com.legend.planner.RefusedExecutedValues.REFUSED);
        ModelException e = assertThrows(ModelException.class, () -> form.values(chain, Compiler.compileModel("")));
        assertEquals(LegendCompileException.Phase.LOWER, e.phase());
        assertEquals(SENTENCE, e.getMessage());
        assertEquals(SENTENCE, ProductLoweringForms.envelopeRefused().getMessage(), "the one sentence, every door");
    }
}
