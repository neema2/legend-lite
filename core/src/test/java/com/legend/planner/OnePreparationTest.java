// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PLANNER'S ONE PREPARATION OF AN ASSERT'S SIDE ({@link BodyPlanner#side}; the one-seam program's build 2, 2026-12-04),
 * at the planner's own entry: what a side keeps for the resolver, as on the base.
 */
class OnePreparationTest {

    private static final String MODEL = "Class x::Firm { name: String[1]; }";

    private static TypedQuery typed(String body) {
        ModelContext ctx = Compiler.compileModel(MODEL);
        return Compiler.query(ctx, body);
    }

    private static PlanEnv env(TypedQuery q) {
        return ProductStatements.env(q.context(), null, Set.of(), Map.of(), com.legend.database.PlanStyle.PRODUCT);
    }

    /** A side keeps EVERY let its inliner consumed in the body's environment, read or not, as on the base (a statement
     *  keeps the ones it still reads, {@code ProductStatements}): here a let named like the filter's parameter, which
     *  the lambda shadows and the side does not read. That a kept let it does not read moves no answer is
     *  {@code BodyRouterParityTest#aSidesUnreadLetNamedLikeItsLambdasParameterMovesNoAnswer}. */
    @Test
    void aSideKeepsEveryLetItsInlinerConsumed() {
        TypedQuery q = typed("{| let f = 'Bolt'; ['Acme', 'Bolt']->filter(f|$f == 'Acme')->size();}");
        List<TypedSpec> body = q.body();
        PlanEnv env = env(q);
        BodyPlanner.Inlined side = BodyPlanner.side(body.get(1), body.subList(0, 1), q.specs(), env, null);
        assertEquals(Set.of("f"), side.consumed().keySet());
        assertTrue(env.queryLets().containsKey("f"), env.queryLets().toString());
    }
}
