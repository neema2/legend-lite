// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE ENGINE-TEXT ASSERT'S ARM, a test-planning facet of the plan style (W9's judge half, the orchestrator's ruling of
 * 2026-11-16; docs/records/e-java-w9-judge-half-2026-11-16.md): an assert that compares legend-engine's text (a
 * golden {@code toSQLString} or plan text) with ours is upstream's form, so its planning is the compatibility edge's.
 * The test planner asks the style whether it answers this facet ({@code PlanStyle.answers}; a question of its own,
 * {@code judgesEngineText}, until step 9's S7: the product's style does not, and such an assert takes the ordinary path, its upstream text native refused by name at lowering) and,
 * where it does, asks this facet ({@code compat.EdgeEngineTestText}). A bare hook (C4, 2026-11-17, the orchestrator's
 * ruling): signatures only; its routing gates are the edge's, its records top-level product types.
 */
@com.legend.base.OpenLine("C4") public interface EngineTestText {

    /** The arm planned for {@code ask}: null where the arm does not claim the assert's shape, or declines it (the
     *  test planner's generic path continues). */
    @com.legend.base.Nullable TextPlanned plan(TextAsk ask);

    // (tryArm, tryArmSameSql, tryArmDualGolden and batchTexts -- the arms and the text collector the DATABASE judge
    // asked of this facet -- deleted with the database judge's appeal path, A4 of the compatibility program, stage A
    // ratified by the user 2026-11-19: the host judge is the only judge in compatibility, and it reaches the arms
    // through plan(TextAsk) alone)

    /** Whether {@code fqn} is a ROOT arm's helper: {@code assertSameSQL} or the dual golden. */
    boolean isRoot(String fqn);

    /** Whether an equality's two sides REACH a producer of upstream's text (through the lets, or for
     *  {@code assertEquals} through a helper's body): the shape's own facts, nothing of upstream's text computed. */
    boolean reachesUpstreamText(String name, boolean wantEqual, List<TypedSpec> args, List<TypedSpec> letPrefix,
            SpecCompiler specs);

    /** Whether {@code check} is the arm's answer for a text side that is not a constant of the plan. */
    boolean notAConstant(HostSides.@com.legend.base.Nullable Check check);

    /** The side a {@link #notAConstant} check names: its kind and planned root. */
    String why(HostSides.@com.legend.base.Nullable Check check);

    // (gate, the database judge's gate for the edge's comparison, J41 of 2026-11-18: deleted with the same path, A4 of
    // the compatibility program, stage A ratified by the user 2026-11-19)

    // (recording and siteWords, a test body's recorder of its raise sites' words and the door's one read of it (K10b):
    // deleted 2026-11-20 with stage B's B1 -- a raise is worded after the run from its site's record)

    // (sizeWords, a required side's refusal of no rows as legend-pure words it: deleted with stage B's B1, 2026-11-20, errors as records
    // -- the run raises the refusal as its record, which the edge's formatter words)
}
