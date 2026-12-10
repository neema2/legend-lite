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
     * compared sides as any side (a constant the step's constant, any other read at the step); each carried side ONCE,
     * on the program's environment, after the statement's lets and the node's carried lets, read always; every side
     * under the node's context where it names one; the caller's message, where the node states one, as any assert's
     * ({@link HostJudge#messaged}: read only where the assert fails). A carried side whose PLANNING raises an error of a
     * class the plan's closed list names ({@code Failure.Kind}) is handed to the edge as that failure's record; any other
     * error raises here, as a compared side's planning failure raises (the build's audit, 2026-12-04: no class name and
     * message carried as a value); a carried side's RUN failure raises at the step, as any side's read. The door's record
     * rides in the judgment, with the target the carried sides read.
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
        BodyDriver.ExecEnv carriedEnv = underContext(env.withPlan(env.plan().withOwnQueryLets()), j.context());
        List<TypedSpec> lets = new java.util.ArrayList<>(letPrefix);
        lets.addAll(j.carriedLets());
        List<HostJudgment.CarriedRead> reads = new java.util.ArrayList<>(j.carried().size());
        for (TypedSpec carried : j.carried()) {
            JudgePlans.PlannedSide planned;
            try {
                planned = JudgePlans.plannedSide(carried, lets, specs, carriedEnv, false, HostSides.Fold.TOKENS, hook);
            } catch (RuntimeException e) {
                reads.add(new HostJudgment.CarriedRead(null, listedFailure(e)));
                continue;
            }
            reads.add(new HostJudgment.CarriedRead(asks.size(), null));
            asks.add(new HostSides.Ask(carried, false, HostSides.Fold.TOKENS, hook, carriedEnv, j.carriedLets(),
                    planned));
        }
        HostJudgment.EdgeJudged judged = new HostJudgment.EdgeJudged(record, reads, env.target());
        HostSides.Check check = new HostSides.Check(asks, judged);
        return new AssertVerdicts.HostAssert(j.name(), null, true,
                j.message() == null ? check : HostJudge.messaged(check, j.message(), hook));
    }

    /** The record of {@code e}, a carried side's planning failure of a class the plan's closed list names; any other
     *  error raised as itself ({@link #plan}). */
    static com.legend.testexecutionplan.Failure listedFailure(RuntimeException e) {
        if (!(e instanceof com.legend.error.RecordedAsAFailedAssert)
                && com.legend.testexecutionplan.Failure.Kind.named(e.getClass().getName()) == null) {
            throw e;
        }
        return com.legend.testexecutionplan.Failures.of(e, "EdgeJudgedPlans.plan: a carried side");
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
