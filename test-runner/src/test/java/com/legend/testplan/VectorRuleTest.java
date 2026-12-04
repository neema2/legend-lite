// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.database.Databases;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * THE VECTOR RULE (the one-seam program's build B, 2026-12-04): a quantified assert whose function holds a call the step
 * after inlining answers -- a plan handle, a plan or DDL text -- is UNROLLED, its element bound where the step meets it,
 * never a vector whose element is a row the step cannot read ({@code testAdjustDateTranslationInMappingAndQuery}: its
 * {@code $db} read unbound); the same assert over a plain predicate keeps the vector forms.
 */
class VectorRuleTest {

    private static final String MODEL = """
            ###Pure
            Class p::A { x: Integer[1]; }
            ###Mapping
            Mapping p::M
            (
              p::A: Pure
              {
                ~src p::A
                x: $src.x
              }
            )
            """;

    private static AssertVerdicts.QuantifiedShape shape(String body) {
        ModelContext ctx = Compiler.compileModel(StorelessRuntime.with(MODEL, Databases.PLATFORM));
        TypedQuery q = Compiler.query(ctx, body);
        TypedSpec root = q.body().get(q.body().size() - 1);
        assertTrue(root instanceof TypedMap, "a quantified assert: " + root.getClass().getSimpleName());
        BodyDriver.ExecEnv env = BodyDriver.ExecEnv.of(ctx, StorelessRuntime.RUNTIME,
                Databases.dialect(Databases.PLATFORM), com.legend.testdoor.ExecuteOptions.NONE.planning());
        AssertVerdicts.QuantifiedShape sh = AssertVerdicts.quantifiedShape((TypedMap) root, List.of(), q.specs(), env,
                null);
        assertNotNull(sh, "a quantified shape");
        return sh;
    }

    @Test
    void aPlainPredicateKeepsTheVectorForm() {
        assertTrue(shape("{| [1, 2]->map(i | assert($i > 0));}").simplePredicate(), "the vector form");
    }

    @Test
    void aPredicateOverACallTheStepAnswersIsUnrolled() {
        AssertVerdicts.QuantifiedShape sh = shape("{| [1, 2]->map(i | assert(meta::pure::executionPlan::executionPlan("
                + "|p::A.all()->project([a|$a.x], ['x']), p::M, " + StorelessRuntime.RUNTIME + ".runtimeValue, [])"
                + ".rootExecutionNode.executionNodes->size() >= $i));}");
        assertTrue(!sh.simplePredicate(), "never the vector form's simple predicate");
        assertNull(sh.vectorPredMap(), "never the vector contract's predicate map");
    }
}
