// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import java.util.List;

/**
 * THE CLOSED LIST of the plan style's two-form kinds ({@link #TWO_FORMS}): each a value the product answers in its own
 * canonical form and the edge in upstream's. The edge's (step 9's S3, 2026-11-30: the test planner's until then); its
 * only reader is {@link PureText}. Its test-planning facets went: the test planner's own kind,
 * {@code testplan.EngineTestText}, is installed in a run's options by the door definition (L8, 2026-12-02, census C09),
 * and the last, legend-engine's plan text ({@code planner.UpstreamPlans}), is the tests' harness's, installed the same
 * way (L7, 2026-12-03, census C07b: {@code KINDS} and {@code PlanStyle.facet} deleted with it).
 */
public final class PlanStyleFacets {

    private PlanStyleFacets() {
    }

    // (KINDS, the facet kinds, in the order they were added: the engine-text assert's arm (W9's judge half, 2026-11-16:
    // the harness's since step 9's S3, 2026-11-30); upstream's plan text at planning (W9's planner half, 2026-11-16:
    // planner.UpstreamPlans, the tests' harness's since 2026-12-03, L7, census C07b); a relation's text at lowering
    // (B17's lowering.RelationTexts, gone 2026-11-25); a text only legend-pure writes (B8 (i)'s lowering.PureOnlyTexts,
    // gone 2026-12-02, L4, census C08); legend-engine's result envelope (Phase 6's B5's lowering.ResultEnvelopes, gone
    // 2026-11-30, part B's B8a). Deleted with its last kind, 2026-12-03: a shrink)

    /** The TWO-FORM kinds ({@code PlanStyle.twoForm}, the orchestrator's ruling of 2026-11-17, census B9): each a value
     *  the product answers in its own canonical form and the edge in upstream's. A closed list, each kind added with its
     *  family and its dated reason: a DateTime's text in a message (census B9, 2026-11-17: {@code lowering.DateTimeTexts},
     *  lite's DATETIME_TO_TEXT in the product; at the edge a literal's written text, as legend-pure prints it, and since
     *  2026-11-26 lite's too for a computed value). (It and the list's text are census C11 and C10, still to become
     *  functions of legend-pure's edition: the one-edition plan of record's item 8, a mid-calculation text faithful as
     *  an edition row.) */
    // A4 of the compatibility program (stage A ratified by the user 2026-11-19; rule 4 of the rules of record: the host
    // judge is the only judge in compatibility): six kinds left the list with the database judge's compatibility arms
    // -- JsonGrammar's planning read, CrossKindNumbers, VerdictNumbers, RenderedTextRule, DateLiteralTexts,
    // GoldenNullWord
    public static final List<Class<?>> TWO_FORMS = List.of(com.legend.lowering.DateTimeTexts.class,
            // a list's text (F's B8, 2026-11-17: TEXT_FORMS left the MIR): the product's JSON array, the edge's [a, b]
            com.legend.lowering.ListTexts.class,
            // (RelationCounting, how a test counts a relation passed to assertSize/assertEmpty/assertNotEmpty, census
            // C1's of 2026-11-17, register S137: left 2026-11-24, B3 step 2 -- the planner refuses it, and upstream's
            // count is a body rewritten by the edge's test-body door before planning, compat.UpstreamTestBodies)
            // (a test-data generator's timestamp text, TestDataPlanner.Printing: left 2026-12-03, C13 of the one-edition
            // program -- a fact of the generator's code's edition; the route's layout passes its own form, ROUTE)
            // (the string entry's value of a serialized root, planner.ExecutedValues, train 17 item 2, the
            // orchestrator's ruling of 2026-11-18: gone 2026-11-30, part B's B8b -- the edge prints legend-engine's
            // json-builder envelope where a test reads it, and the frame planner refuses any other reading; a shrink)
            // an execute's routing activity (J5 of the edge audit, 2026-11-17): the product records none, the edge
            // legend-engine's AggregationAwareActivity, the routed query's print
            com.legend.planner.RoutedQueries.class,
            // (an execute's activity SQL, ActivityTexts: deleted 2026-12-03, C14 of the one-edition program -- every
            // door's activity reports lite's own SQL)
            // the lowering's two-form choices (the audit's K5, the orchestrator's ruling of 2026-11-17: the product
            // branched on edge-only flags): a raise (B7's plain set), a view's nesting and a wire cast -- the product
            // writes every check, lowers a view flat and writes the cast; the edge's forms legend-engine's
            com.legend.lowering.LoweringForms.class,
            // (VerdictWords, the database judge's words of a failure, census J29's: left 2026-11-21, item 3's S3 -- one
            // catalog words every assert failure, and the database judge plans for lite's flow alone)
            // (DatabaseSettingsForm, the settings an H2 database has: the door's connection data since P8 of the
            // one-edition proof, 2026-12-02, no style's kind -- PureText.dialect(H2) on legend-engine's database; a shrink)
            // the door's edition (the edition program's step 2, 2026-11-25;
            // docs/records/edition-plan-to-finish-stage-b-2026-11-25.md sections 2.2 and 2.3): the product's has no
            // row and stamps nothing; a compatibility door's names, per native, the product rule its audience means,
            // and says where its audience's own code runs. The one kind the other lowering forms fold into as the
            // program goes. (2026-11-26: the kind is the planner's Edition, which makes the lowering's table for the
            // statement's database; until then the lowering's table itself, which made the lowering see a database.)
            com.legend.planner.Edition.class);
}
