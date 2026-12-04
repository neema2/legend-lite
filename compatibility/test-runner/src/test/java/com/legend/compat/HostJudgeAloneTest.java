// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testexec.EdgeRun;
import com.legend.testexecutionplan.TestPlan;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Compatibility judges by the host judge alone, as a refusal where an edge's hearing is opened (tenet 5 of the six; the
 * one-seam program's build C, 2026-12-04): every compatibility door's hearing ({@link AppealRun}) and a legend-engine
 * project test's ({@link ProjectRun}), each through {@link HostJudgeAlone#required}, open on a plan the host judge
 * planned and refuse, by name, one the database judge planned -- so the database judge's words of a caught error are
 * never an edge's.
 */
class HostJudgeAloneTest {

    private static final List<EdgeRun> EDGE_RUNS = List.of(AppealRun.with(null), ProjectRun.INSTANCE);

    @Test
    void anEdgesHearingOpensOnAPlanTheHostJudgePlanned() {
        for (EdgeRun run : EDGE_RUNS) {
            assertDoesNotThrow(() -> run.open(plan(TestPlan.Judge.HOST), null, UUID.randomUUID()), run.toString());
        }
    }

    @Test
    void anEdgesHearingRefusesAPlanTheDatabaseJudgePlanned() {
        for (EdgeRun run : EDGE_RUNS) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> run.open(plan(TestPlan.Judge.DATABASE), null, UUID.randomUUID()), run.toString());
            assertTrue(e.getMessage().contains("the DATABASE judge planned: compatibility judges by the host judge"
                    + " alone"), e.getMessage());
        }
    }

    /** An agreement of both judges opened WHOLE is refused too. A runner never opens one so: it splits an isolated
     *  pair into its two plans first and opens a hearing on each ({@code TestRunner.run}, {@code IsolatedRun}), the
     *  host's half first, so through a runner the half refused is the database judge's, pinned above. (No door's options
     *  ask for both judges at an edge today: {@code PlanningOptions} refuses them where they are made.) */
    @Test
    void anAgreementOpenedWholeIsRefused() {
        TestPlan agreement = plan(TestPlan.Judge.AGREEMENT, new TestPlan.Isolated(plan(TestPlan.Judge.HOST),
                plan(TestPlan.Judge.DATABASE)));
        for (EdgeRun run : EDGE_RUNS) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> run.open(agreement, null, UUID.randomUUID()), run.toString());
            assertTrue(e.getMessage().contains("the AGREEMENT judge planned"), e.getMessage());
        }
    }

    /** A plan of one verdict step, planned by {@code judge}. */
    private static TestPlan plan(TestPlan.Judge judge) {
        var verdict = new TestPlan.Verdict(1, "assert", "assert", List.of(), null, null, false);
        return plan(judge, new TestPlan.Verdicts(List.of(verdict), null, null));
    }

    private static TestPlan plan(TestPlan.Judge judge, TestPlan.TestStep step) {
        var target = new com.legend.executionplan.ExecutionPlan.Target(
                new com.legend.executionplan.ExecutionPlan.Database.Platform(
                        com.legend.planner.ConnectionPlans.type(com.legend.database.Databases.PLATFORM), null),
                List.of(), List.of(), null, null, null);
        return new TestPlan(List.of(), List.of(step), judge, Map.of(), Map.of(), false, target,
                new com.legend.testexecutionplan.BodyFacts(false, false, true, "A",
                        "meta::pure::functions::boolean::equal_Any_MANY__Any_MANY__Boolean_1_"));
    }
}
