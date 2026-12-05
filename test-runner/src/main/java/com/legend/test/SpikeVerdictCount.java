// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.test;

import com.legend.compiler.element.ModelContext;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.testexecutionplan.TestPlan;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * SPIKE MEASURE ONLY (piece 2A's spike, 2026-12-05; never for landing): one row per test body, appended to the file
 * named by the environment variable {@code LEGEND_SPIKE_VERDICTS}, comparing the verdicts the listener reported with
 * the verdicts the plan holds and the assert calls the body's source reaches. Off (nothing written) when the variable
 * is unset.
 *
 * <p>Columns: fqn, status, reported (the listener's verdicts), planned (the verdicts the plan's steps hold; a branch
 * counts its larger arm), rootAsserts (the shape's {@code A} and {@code X} statements: statement-root asserts),
 * direct (assert calls in the test function's own body, lambdas included), reached (direct plus those of the user
 * functions it calls, transitively, each function counted once), shape.
 */
final class SpikeVerdictCount {

    private static final @com.legend.base.Nullable String FILE = System.getenv("LEGEND_SPIKE_VERDICTS");

    private SpikeVerdictCount() {
    }

    static void record(PureTests.TestCase t, ModelContext ctx, String status, int reported,
            @com.legend.base.Nullable TestPlan plan, String shape) {
        String file = FILE;
        if (file == null || file.isEmpty()) {
            return;
        }
        int planned = plan == null ? -1 : planned(plan.steps());
        long roots = shape.chars().filter(c -> c == 'A' || c == 'X').count();
        int direct = asserts(t.fn().body(), null, null);
        int reached = asserts(t.fn().body(), ctx, new HashSet<>());
        // (reached: each user function's own count memoized over the run -- REACH -- a helper called from two places
        // counted twice; a cycle counts its function once)
        String row = t.fqn() + "\t" + status + "\t" + reported + "\t" + planned + "\t" + roots + "\t" + direct + "\t"
                + reached + "\t" + shape + "\n";
        synchronized (SpikeVerdictCount.class) {
            try {
                Files.writeString(Path.of(file), row, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
    }

    private static int planned(List<TestPlan.TestStep> steps) {
        int n = 0;
        for (TestPlan.TestStep s : steps) {
            n += switch (s) {
                case TestPlan.Verdicts v -> v.verdicts().size();
                case TestPlan.Branch b -> Math.max(planned(b.then()), planned(b.otherwise()));
                case TestPlan.Isolated i -> planned(i.host().steps());
                case TestPlan.Run r -> 0;
                case TestPlan.FrameRun f -> 0;
            };
        }
        return n;
    }

    /** Each user function's assert calls, its callees' included (memoized for the run). */
    private static final java.util.Map<String, Integer> REACH = new java.util.concurrent.ConcurrentHashMap<>();

    private static int reach(String name, ModelContext ctx, Set<String> inProgress) {
        Integer known = REACH.get(name);
        if (known != null) {
            return known;
        }
        if (!inProgress.add(name)) {
            return 0;
        }
        int n = 0;
        for (com.legend.model.FunctionDefinition d : ctx.findFunctionDefinitions(name)) {
            n += asserts(d.body(), ctx, inProgress);
        }
        inProgress.remove(name);
        REACH.put(name, n);
        return n;
    }

    /** The assert calls under {@code node} (any record or list holding specs), following user functions through
     *  {@code ctx} where given, each once ({@code seen}). */
    private static int asserts(@com.legend.base.Nullable Object node, @com.legend.base.Nullable ModelContext ctx,
            @com.legend.base.Nullable Set<String> seen) {
        if (node == null) {
            return 0;
        }
        if (node instanceof List<?> l) {
            int n = 0;
            for (Object o : l) {
                n += asserts(o, ctx, seen);
            }
            return n;
        }
        if (!(node instanceof Record r) || !r.getClass().getPackageName().startsWith("com.legend.protocol")) {
            return 0;
        }
        int n = 0;
        if (r instanceof AppliedFunction f) {
            String name = f.function();
            String simple = name.substring(name.lastIndexOf(':') + 1);
            if (simple.startsWith("assert")) {
                n++;
            } else if (ctx != null && seen != null && name.contains("::") && !name.startsWith("meta::pure::")) {
                n += reach(name, ctx, seen);
            }
        }
        for (java.lang.reflect.RecordComponent c : r.getClass().getRecordComponents()) {
            try {
                n += asserts(c.getAccessor().invoke(r), ctx, seen);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
        return n;
    }
}
