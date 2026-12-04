// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.testexecutionplan.TestPlan;

/**
 * COMPATIBILITY JUDGES BY THE HOST JUDGE ALONE, AS A REFUSAL (tenet 5 of the six: "Two judges in the product, one in
 * compatibility"; the one-seam program's build C, 2026-12-04). The edge's hearings call it when they are opened --
 * every compatibility door's ({@code AppealRun}, in the tests' harness) and a legend-engine project's tests'
 * ({@link ProjectRun}) -- so a plan any other judge planned is refused by name, and the database judge never runs with
 * an edge's hearing: its words of a caught error are lite's own ({@code testexec.LiteWords#caught}), with no second
 * copy and no flag in the test runner. The doors' own options already allow the host judge alone ({@code HarnessDoor},
 * {@link EngineProjectAudience}, refused where the options are made, {@code PlanningOptions}); this makes it the rule
 * where a hearing and a plan meet. The edge's own rule, not a hook's: it implements nothing.
 */
public final class HostJudgeAlone {

    private HostJudgeAlone() {
    }

    /** {@code plan}, refused by name unless the host judge planned it; {@code hearing} names whose hearing refuses. A
     *  runner splits an agreement of both judges into its two plans before it opens a hearing on each, so the half it
     *  would refuse is the database judge's (an agreement opened whole is refused too). */
    public static TestPlan required(TestPlan plan, String hearing) {
        if (plan.judge() != TestPlan.Judge.HOST) {
            throw new IllegalArgumentException(hearing + " opened on a test plan the " + plan.judge()
                    + " judge planned: compatibility judges by the host judge alone (tenet 5 of the six)");
        }
        return plan;
    }
}
