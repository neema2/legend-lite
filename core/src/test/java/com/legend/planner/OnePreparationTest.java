// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.ResultEnvelopeSplice;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * THE PLANNER'S ONE PREPARATION OF AN ASSERT'S SIDE ({@link BodyPlanner#side}; the one-seam program's build 2, 2026-12-04),
 * at the planner's own entry: what a side keeps for the resolver, and the rule of a second inlining, asked by the
 * preparation of whatever frames it holds.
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
    }

    private static final String FRAMED = """
            Class s::Item { id: Integer[1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY ) )
            """;

    /** THE RULE OF A SECOND INLINING, the program's, counted by the one preparation for every road (2A of the one-seam
     *  program's build 2, 2026-12-04: until then the program's frames counted, and an assert side's answered no): a
     *  frame the first inlining pastes once is not asked about; one it pastes twice is put to the frames it holds
     *  ({@code Frames#readingAsCte}), and the frames they answer are the second inlining's. */
    @Test
    void aFramePastedTwiceIsPutToTheFramesAndTheirAnswerInlinesAgain() {
        ModelContext ctx = Compiler.compileModel(FRAMED);
        TypedQuery q = Compiler.query(ctx, "|#>{s::DB.T}#->select(~[ID])");
        TypedSpec relation = q.body().get(0);
        TypedSpec read = new TypedPropertyAccess(new TypedVariable("r", relation.info()), "values", relation.info());
        PlanEnv env = env(q);
        Asked again = new Asked(relation, null);
        Asked first = new Asked(relation, again);
        BodyPlanner.inlined(List.of(read), null, false, false, first, Map.of(), q.specs(), env);
        assertEquals(List.of(), first.putToThem, "a frame pasted once is not asked about");
        assertEquals(0, again.reads, "nor inlined again");
        TypedSpec twice = new com.legend.compiler.spec.typed.TypedCollection(List.of(read, read), relation.info());
        BodyPlanner.inlined(List.of(twice), null, false, false, first, Map.of(), q.specs(), env);
        assertEquals(List.of(Set.of("r")), first.putToThem, "a frame pasted twice is put to the frames");
        assertEquals(2, again.reads, "and the frames they answer read it in the second inlining");
    }

    /** Frames holding one frame, {@code r}, read as {@code chain}: they record what is put to them, and answer it with
     *  {@code again}. */
    private static final class Asked implements ResultEnvelopeSplice.Frames {
        private final TypedSpec chain;
        private final ResultEnvelopeSplice.@com.legend.base.Nullable Frames again;
        private final List<Set<String>> putToThem = new java.util.ArrayList<>();
        private int reads;

        Asked(TypedSpec chain, ResultEnvelopeSplice.@com.legend.base.Nullable Frames again) {
            this.chain = chain;
            this.again = again;
        }

        @Override
        public ResultEnvelopeSplice.@com.legend.base.Nullable View frame(String name) {
            if (!"r".equals(name)) {
                return null;
            }
            reads++;
            return new ResultEnvelopeSplice.View(chain, true, null);
        }

        @Override
        public ResultEnvelopeSplice.View inlineExecute(TypedNativeCall ec, boolean eager) {
            throw new AssertionError("no inline execute here");
        }

        @Override
        public @com.legend.base.Nullable String relationalActivitySql(String frameName, long activityNumber) {
            return null;
        }

        @Override
        public @com.legend.base.Nullable String relationalActivitySql(TypedNativeCall ec) {
            return null;
        }

        @Override
        public ResultEnvelopeSplice.@com.legend.base.Nullable Frames readingAsCte(Set<String> pastedTwice) {
            putToThem.add(new java.util.LinkedHashSet<>(pastedTwice));
            return again;
        }
    }
}
