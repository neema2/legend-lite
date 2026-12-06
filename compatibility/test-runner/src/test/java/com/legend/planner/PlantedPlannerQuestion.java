// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * PLANTED, never run: the bite of {@code PlannerQuestionsLedgerTest} (piece 2(b), 2026-12-06). It stands in the
 * planner's package, as the planner's own reads of the program's kinds do, and asks each question the guard counts:
 * one read of {@code ProgramKinds}, one call of each of the test door's entries into the planner and of the inliner's
 * test-verdict mode, and one member named as the deleted test-body question.
 */
public final class PlantedPlannerQuestion {

    private PlantedPlannerQuestion() {
    }

    static boolean answersAsATest(ProgramKinds kinds) {
        return kinds.ownsItsTarget();
    }

    static Object entries(ProgramState state, com.legend.TypedQuery query, com.legend.compiler.spec.SpecCompiler specs) {
        Object program = PlanMaker.program(query, "r", java.util.Set.of(), (p, i, s, l) -> false, false,
                com.legend.database.PlanStyle.PRODUCT);
        Object answer = PlanMaker.answer(state, 0, query.body().get(0), null);
        Object verdict = com.legend.compiler.spec.UserCallInliner.forVerdictSource(specs, null);
        return java.util.List.of(program, java.util.Objects.requireNonNull(answer), verdict);
    }
}
