// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import java.util.List;

/**
 * THE CLOSED LIST of the plan style's two-form kinds (the orchestrator's condition of 2026-11-16 on the style's hooks:
 * a typed accessor, never an open service locator). Every style answers exactly these kinds and refuses any other by
 * name ({@code PlanStyleFacetsTest} holds every implementer to this list). A new kind is added here, with its reason.
 * (Its list of test-planning facets went 2026-12-03 with {@code PlanStyle.facet}, census C07a and C07b.)
 *
 * <p>The edge's (step 9's S3, 2026-11-30: the test planner's until then, which made the shipped edge depend on it): its
 * only reader is {@link PureText}. The test planner's own kind, {@code testplan.EngineTestText}, left the list with it:
 * the shipped edge's styles judge no engine text, and the tests' harness's styles answer that kind themselves
 * ({@code compat.HarnessText}). No open line: it was census line C4's while it stood in a product package, and the
 * edge is where an open line closes.
 */
public final class PlanStyleFacets {

    private PlanStyleFacets() {
    }

    // (KINDS, the facet kinds -- (the engine-text assert's arm, W9's judge half, 2026-11-16: the harness's since step
    // 9's S3, 2026-11-30); upstream's plan text at planning (W9's planner half, 2026-11-16: planner.UpstreamPlans, gone
    // 2026-12-03 with PlanStyle.facet, census C07a and C07b of the one-edition program: a step after inlining the tests'
    // harness installs, planner.AfterInlining, a shrink); (lowering.RelationTexts: gone 2026-11-25, stage B's B2b S5c);
    // (lowering.PureOnlyTexts: gone 2026-12-02, L4, census C08); (lowering.ResultEnvelopes: gone 2026-11-30, part B's
    // B8a) -- an empty list, deleted with the facet)

    /** The TWO-FORM kinds ({@code PlanStyle.twoForm}, the orchestrator's ruling of 2026-11-17, census B9): each a value
     *  the product answers in its own canonical form and the edge in upstream's. A closed list, each kind added with its
     *  family and its dated reason. (The DateTime's and the list's texts, census C11 and C10, became functions of
     *  legend-pure's and legend-engine's editions and one list text, 2026-12-03.) */
    // A4 of the compatibility program (stage A ratified by the user 2026-11-19; rule 4 of the rules of record: the host
    // judge is the only judge in compatibility): six kinds left the list with the database judge's compatibility arms
    // -- JsonGrammar's planning read, CrossKindNumbers, VerdictNumbers, RenderedTextRule, DateLiteralTexts,
    // GoldenNullWord
    public static final List<Class<?>> TWO_FORMS = List.of();
    // (every kind gone: the last, com.legend.planner.Edition, the door's edition, deleted by the one-seam program's spike
    // A2, 2026-12-03 -- the edition is the type-checker's alone; the style is connection data with no two-form kind)
}
