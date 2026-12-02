// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.lowering.EditionTable;
import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * A DOOR'S EDITION, AS THE PLANNER READS IT (the edition program's step 2, 2026-11-26;
 * docs/records/edition-plan-to-finish-stage-b-2026-11-25.md sections 2.2 and 2.3): what a compatibility door's style
 * hands the planner so that a program means what the door's audience means. Two things:
 * <ul>
 *   <li><b>the table</b> the lowering asks for each call ({@link EditionTable}), made for the database the statement
 *       runs on. The planner knows the database; the lowering never does;</li>
 *   <li><b>where the audience's own code runs</b>, which the planner marks on the typed tree (the stamp,
 *       {@code TypedNativeCall.outsideStore}) for the table to read: a store-free {@code let}, and a model-to-model
 *       mapping's transforms.</li>
 * </ul>
 * The product's edition ({@link LiteEdition}) has no row, stamps nothing and reads no flag: lite means what its own
 * rules say. Every question here is about the program's shape or the door, never about a value.
 */
public interface Edition {

    // P10 of the one-edition proof (2026-12-02): WHERE CODE RUNS is a fact of the program's shape, worked out for every
    // program (planner.Placement); the door states one fact about its input and no switch (stampsOutsideStore,
    // stampsTestBodies, constraintsOutsideStore and transformsOutsideStore: deleted)

    /** Whether this door's programs run whole in the store: legend-engine's PCT adapters send the whole expression to
     *  the database, so no code of it runs outside a store query. A fact of the door's input, as stripping a print is. */
    boolean programsRunInTheStore();

    /** Whether the calls outside any store query are marked for the rest of this door's table, the rows not yet made
     *  functions (legend-engine's round, indexOf, dateDiff, ...): goes with the mark, once the last row moves. */
    boolean marksOutsideStore();

    /** The legend-engine feature flags a statement runs under when it carries them itself ({@code withFeatureFlags}
     *  calls written in the query), at this door: the ones this edition's table reads. Lite's own doors read none
     *  (register S130: the meaning is chosen by the door, never by a setting in the query). */
    java.util.Set<com.legend.platform.Feature> writtenFlagsRead();

    /** The edition this door types its code in ({@code TypedQuery.inEdition}): what a query planned in this style must
     *  have been typed in ({@code PlanEnv.refuseAnothersEdition}), and what a harness that plans in the style types its
     *  query in. The product's: lite's own. (A comparison setting until the one-edition program's E-2, 2026-12-01; the
     *  check that the two agree goes when the style stops carrying an edition, E-9.) */
    com.legend.compiler.spec.edition.Edition typedIn();

    /** Whether this edition's rows depend on the database a statement runs on. Where they do not, the planner makes
     *  the table without deciding the runtime's database. */
    boolean rowsByDatabase();

    /** The table for statements that run on {@code database}. The argument is null where the edition's rows do not
     *  depend on the database ({@link #rowsByDatabase}), where the planning names no runtime, and where the runtime
     *  binds model data alone; the answer is never null. */
    EditionTable table(@Nullable DatabaseType database);
}
