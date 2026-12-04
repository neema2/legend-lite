// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.testexecutionplan.HostJudgment;

import java.util.List;

/**
 * THE TEST PLANNER'S PLAN OF AN ASSERT A COMPATIBILITY DOOR HANDED ITS EDGE (the one-seam program's build 1,
 * 2026-12-04): the generic node, {@code TypedJudgedAtEdge}, planned as any assert's sides are -- the planner compares
 * nothing here and knows nothing of what the edge judges (asked by {@code AssertVerdicts.planHost}, whose assert it is).
 */
final class EdgeJudgedPlans {

    private EdgeJudgedPlans() {
    }

    /**
     * AN ASSERT A COMPATIBILITY DOOR HANDED ITS EDGE ({@code TypedJudgedAtEdge}; the one-seam program's build 1,
     * 2026-12-04, from spikes E and E4), planned as any assert's sides are, knowing nothing of what the edge judges: its
     * compared sides as any side (a constant the step's constant, any other read at the step); each carried side on the
     * environment the body's appeals read, after the statement's lets and the node's carried lets, read always; every
     * side under the node's context where it names one. A carried side whose PLANNING fails is handed to the edge as a
     * value, by the base's own partition, class for class (the old arm's {@code SideAhead}): a Java exception is
     * thrown (a defect fails loud), a class the plan's closed list names rides as its record, any other as its simple
     * class name and message; a carried side's RUN failure raises at the step, as any side's read. The door's record
     * rides in the judgment, with the census labels the door wrote and the target the carried sides read.
     */
    static AssertVerdicts.HostAssert plan(com.legend.compiler.spec.typed.TypedJudgedAtEdge j, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env, AssertVerdicts.@com.legend.base.Nullable SpliceHook hook) {
        com.legend.testexecutionplan.Extension record = JudgePlans.edgeRecord(j);
        BodyDriver.ExecEnv sideEnv = underContext(env, j.context());
        List<HostSides.Ask> asks = new java.util.ArrayList<>(j.compared().size() + j.carried().size());
        for (TypedSpec side : j.compared()) {
            // planned where the step plans its asks: a planning failure is the assert's raise at its turn there
            asks.add(new HostSides.Ask(side, false, HostSides.Fold.TOKENS, hook, j.context() == null ? null : sideEnv));
        }
        BodyDriver.ExecEnv at = env.appealOn() != null ? env.appealOn() : env;
        BodyDriver.ExecEnv carriedEnv = underContext(at.withPlan(at.plan().withOwnQueryLets()), j.context());
        List<TypedSpec> lets = new java.util.ArrayList<>(letPrefix);
        lets.addAll(j.carriedLets());
        List<HostJudgment.CarriedRead> reads = new java.util.ArrayList<>(j.carried().size());
        for (TypedSpec carried : j.carried()) {
            try {
                JudgePlans.plannedSide(carried, lets, specs, carriedEnv, false, HostSides.Fold.TOKENS, hook);
            } catch (RuntimeException e) {
                reads.add(carriedFailure(e));
                continue;
            }
            reads.add(new HostJudgment.CarriedRead(asks.size(), null, null, null));
            asks.add(new HostSides.Ask(carried, false, HostSides.Fold.TOKENS, hook, carriedEnv, j.carriedLets()));
        }
        HostJudgment.EdgeJudged judged = new HostJudgment.EdgeJudged(record, j.origin(), j.counted(), reads,
                at.target());
        return new AssertVerdicts.HostAssert(j.name(), j.family(), true, new HostSides.Check(asks, judged));
    }

    /** A carried side whose planning raised {@code e}, as a value: the base's partition ({@link #plan}). */
    private static HostJudgment.CarriedRead carriedFailure(RuntimeException e) {
        if (e.getClass().getName().startsWith("java.")) {
            throw e;
        }
        boolean listed = e instanceof com.legend.error.RecordedAsAFailedAssert
                || com.legend.testexecutionplan.Failure.Kind.named(e.getClass().getName()) != null;
        return listed
                ? new HostJudgment.CarriedRead(null, com.legend.testexecutionplan.Failures.of(e,
                        "EdgeJudgedPlans.plan: a carried side"), null, null)
                : new HostJudgment.CarriedRead(null, null, e.getClass().getSimpleName(), e.getMessage());
    }

    /** {@code env} with {@code context} its frame and the frame's table replaces, as any frame's; itself where there
     *  is none. */
    private static BodyDriver.ExecEnv underContext(BodyDriver.ExecEnv env,
            com.legend.compiler.spec.typed.@com.legend.base.Nullable ExecutionContext context) {
        if (context == null) {
            return env;
        }
        BodyDriver.ExecEnv framed = env.withFrame(context);
        java.util.Map<String, String> tr = framed.postProcessors().tableReplace();
        return tr.isEmpty() ? framed : framed.withTableReplace(tr);
    }
}
