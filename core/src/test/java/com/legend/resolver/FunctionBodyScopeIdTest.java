// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A FUNCTION BODY'S ROWS ARE NAMED BY ITS CODE AS WRITTEN (2026-12-07; the door-parity lanes' move on #159): the scope a
 * reflected lambda's rows are registered under ({@link FunctionBodyRows#scopeId}) is the same whatever edition typed the
 * lambda, as its rows are. Before, it hashed the raw typed text, so legend-engine's {@code toOneAsTheDatabase} (B1a's
 * row) named the same lambda apart from lite's {@code toOne}, and the corpus's door-parity lanes found two bodies whose
 * plans differed by that name alone ({@code testAutoInferPKThroughExtend} and its twin). In the edge's tests: it types
 * in legend-engine's edition, whose rows the edge installs.
 */
class FunctionBodyScopeIdTest {

    private static final ModelContext CTX = Compiler.compileModel("""
            ###Pure
            Class t::Marker {}
            """);

    private static final String LAMBDA = "|{x: String[*] | $x->toOne()}";

    private static TypedLambda lambda(com.legend.TypedQuery q) {
        TypedSpec s = q.body().get(0);
        assertTrue(s instanceof TypedLambda, String.valueOf(s));
        return (TypedLambda) s;
    }

    @Test
    void theSameLambdaTypedInLitesEditionAndInLegendEnginesHasOneScope() {
        TypedLambda lites = lambda(Compiler.query(CTX, LAMBDA));
        TypedLambda engines = lambda(com.legend.edge.EngineComparisons.asTheDatabases(Compiler.query(CTX, LAMBDA)));
        // typed apart: legend-engine's edition writes its toOneAsTheDatabase where lite's code calls Pure's toOne
        assertNotEquals(lites.toString(), engines.toString());
        assertEquals(FunctionBodyRows.scopeId(lites), FunctionBodyRows.scopeId(engines));
    }

    @Test
    void litesScopeIsTheRawTypedTextsAsBefore() {
        // lite's code holds no call an edition chose: its scope is byte for byte what it was (the raw text's hash and
        // length), so no plan or golden of lite's moves
        for (String q : java.util.List.of(LAMBDA, "|{a: Integer[1], b: Integer[1] | ($a + $b) == 3}",
                "|{s: String[1] | $s->substring(0, 2)->toUpper()}")) {
            TypedLambda lam = lambda(Compiler.query(CTX, q));
            String text = lam.toString();
            assertEquals("fn:" + Integer.toHexString(text.hashCode()) + ":" + text.length(),
                    FunctionBodyRows.scopeId(lam), q);
        }
    }
}
