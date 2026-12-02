// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;


/**
 * A DOOR'S EDITION, AS THE PLANNER READS IT (the edition program's step 2, 2026-11-26;
 * docs/records/edition-plan-to-finish-stage-b-2026-11-25.md sections 2.2 and 2.3): what a compatibility door's style
 * hands the planner so that a program means what the door's audience means: the edition its code is typed in, whether
 * its programs run whole in the store, and the flags its queries may carry. Until L4 of the one-edition program
 * (2026-12-02) it was also the door's table the lowering asked for each call, made for the statement's database, and
 * the stamp the planner wrote on the typed tree for that table to read; each row is now a function the type-checker
 * chooses ({@code compiler.spec.edition.EditionRows}). The product's edition ({@link LiteEdition}) reads no flag: lite
 * means what its own rules say. Every question here is about the program's shape or the door, never about a value.
 */
public interface Edition {

    // P10 of the one-edition proof (2026-12-02): WHERE CODE RUNS is a fact of the program's shape, worked out for every
    // program (planner.Placement); the door states one fact about its input and no switch (stampsOutsideStore,
    // stampsTestBodies, constraintsOutsideStore and transformsOutsideStore: deleted)

    /** Whether this door's programs run whole in the store: legend-engine's PCT adapters send the whole expression to
     *  the database, so no code of it runs outside a store query. A fact of the door's input, as stripping a print is. */
    boolean programsRunInTheStore();

    /** The legend-engine feature flags a statement runs under when it carries them itself ({@code withFeatureFlags}
     *  calls written in the query), at this door: the ones this edition's table reads. Lite's own doors read none
     *  (register S130: the meaning is chosen by the door, never by a setting in the query). */
    java.util.Set<com.legend.platform.Feature> writtenFlagsRead();

    /** The edition this door types its code in ({@code TypedQuery.inEdition}): what a query planned in this style must
     *  have been typed in ({@code PlanEnv.refuseAnothersEdition}), and what a harness that plans in the style types its
     *  query in. The product's: lite's own. (A comparison setting until the one-edition program's E-2, 2026-12-01; the
     *  check that the two agree goes when the style stops carrying an edition, E-9.) */
    com.legend.compiler.spec.edition.Edition typedIn();
}
