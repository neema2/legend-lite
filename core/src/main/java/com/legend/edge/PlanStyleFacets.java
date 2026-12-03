// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import java.util.List;

/**
 * THE CLOSED LIST of the plan style's test-planning facets (the orchestrator's condition of 2026-11-16 on
 * {@code PlanStyle.facet}: a typed accessor, never an open service locator). Every style answers exactly these kinds --
 * the product refusing each by name, the edge answering each -- and refuses any other kind by name
 * ({@code PlanStyleFacetsTest} holds every implementer to this list). A new kind is added here, with its reason.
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

    /** The facet kinds, in the order they were added: (the engine-text assert's arm, W9's judge half, 2026-11-16: the
     *  harness's since step 9's S3, 2026-11-30); upstream's plan text at planning (W9's planner half, 2026-11-16: {@code planner.UpstreamPlans}); (a relation's
     *  text at lowering, the separation census's B17's {@code lowering.RelationTexts}: gone 2026-11-25, stage B's B2b
     *  S5c, a shrink); (a text only legend-pure writes at lowering, B8 (i), 2026-11-17: {@code lowering.PureOnlyTexts},
     *  gone 2026-12-02 with L4 of the one-edition program, census C08, a shrink: written on every door, refused in lite's
     *  edition by the type-checker); (legend-engine's result envelope at lowering, Phase 6's B5, 2026-11-17: {@code lowering.ResultEnvelopes}, gone
     *  2026-11-30, part B's B8a, a shrink: printed at the edge where a test reads it). */
    public static final List<Class<?>> KINDS = List.of(com.legend.planner.UpstreamPlans.class);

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
            // a test-data generator's timestamp text (census C1, 2026-11-17, L9): the product's clean form, the
            // edge's legend-engine test-data CSV
            com.legend.testdatagen.TestDataPlanner.Printing.class,
            // (the string entry's value of a serialized root, planner.ExecutedValues, train 17 item 2, the
            // orchestrator's ruling of 2026-11-18: gone 2026-11-30, part B's B8b -- the edge prints legend-engine's
            // json-builder envelope where a test reads it, and the frame planner refuses any other reading; a shrink)
            // an execute's routing activity (J5 of the edge audit, 2026-11-17): the product records none, the edge
            // legend-engine's AggregationAwareActivity, the routed query's print
            com.legend.planner.RoutedQueries.class,
            // an execute's activity SQL (J40.PlanStyle, the orchestrator's ruling of 2026-11-18, as RoutedQueries): the
            // product's lite's own SQL, what runs; the edge's legend-engine's text, its upstream plan facet's
            com.legend.planner.ActivityTexts.class,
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
