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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PLANNER'S ONE PREPARATION OF AN ASSERT'S SIDE ({@link BodyPlanner#side}; the one-seam program's build 2, 2026-12-04),
 * at the planner's own entry: what a side keeps for the resolver.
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

    /** A side keeps the lets it still reads, as a statement does ({@code BodyPlanner.inlined}; 2A of the one-seam
     *  program's build 2, 2026-12-04: until then a side kept every let its inliner consumed): here a let named like
     *  the filter's parameter, which the lambda shadows and the side does not read, is not kept. */
    @Test
    void aSideKeepsTheLetsItReads() {
        TypedQuery q = typed("{| let f = 'Bolt'; ['Acme', 'Bolt']->filter(f|$f == 'Acme')->size();}");
        List<TypedSpec> body = q.body();
        PlanEnv env = env(q);
        BodyPlanner.side(body.get(1), body.subList(0, 1), q.specs(), env, null);
        assertFalse(env.queryLets().containsKey("f"), env.queryLets().toString());
        TypedQuery read = typed("{| let f = 'Bolt'; ['Acme', 'Bolt']->filter(x|$x == $f)->size();}");
        List<TypedSpec> readBody = read.body();
        PlanEnv readEnv = env(read);
        BodyPlanner.side(readBody.get(1), readBody.subList(0, 1), read.specs(), readEnv, null);
        assertTrue(readEnv.queryLets().containsKey("f"), readEnv.queryLets().toString());
    }
}
