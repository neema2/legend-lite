// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.planner.Edition;
import com.legend.platform.Feature;

import java.util.Set;

/**
 * LEGEND-ENGINE'S EDITION, AS ITS DOORS HAND IT TO THE PLANNER ({@link Edition}): the facts of the door's input, and no
 * row. Until L4 of the one-edition program (2026-12-02) this was legend-engine's table ({@code EngineTable}): each row
 * a rule the lowering named by what it wrote, chosen by the call's stamp and the statement's database, and the checks
 * legend-engine's SQL does not write. Each row is now a function the type-checker chooses in the engine edition
 * ({@link EngineEditionRows}): inside a store query the database's own answer, settled per database by the planner
 * ({@code compiler.spec.edition.OfTheDatabase}); outside one, where legend-engine's own Java runs the code with Pure's
 * meaning, Pure's own function ({@code compiler.spec.edition.OutsideAStoreQuery}). Nothing here is asked about a call.
 */
final class EngineEdition implements Edition {

    /** legend-engine's doors whose programs are placed (its API, pure/v1, and its own tests, the relational corpus):
     *  the queries a program sends to a store get legend-engine's meaning, the code around them Pure's
     *  ({@code planner.Placement}). */
    static final EngineEdition DOOR = new EngineEdition(false);

    /** PCT's legend-engine run: a PCT case reaches lite as the one expression legend-engine's own PCT adapter sends to
     *  the database, so all of it is a store query's code. */
    static final EngineEdition PCT = new EngineEdition(true);

    /** Whether the door's programs run whole in the store. */
    private final boolean inTheStore;

    private EngineEdition(boolean inTheStore) {
        this.inTheStore = inTheStore;
    }

    /** P10 (2026-12-02): legend-engine's PCT adapters send the whole expression to the database. */
    @Override
    public boolean programsRunInTheStore() {
        return inTheStore;
    }

    /** legend-engine's plan generation finds a query's {@code withFeatureFlags} calls and adds their flags to its
     *  context ({@code executionPlan_generation.pure}). The one its functions read is the corrected substring's
     *  ({@code OfTheDatabase}); the door reads no other (legend-engine's other flags written in a query are not
     *  honoured here). */
    @Override
    public Set<Feature> writtenFlagsRead() {
        return Set.of(Feature.CORRECT_SQL_SUBSTRING_INDEXING);
    }

    @Override
    public com.legend.compiler.spec.edition.Edition typedIn() {
        return com.legend.compiler.spec.edition.Edition.ENGINE;
    }
}
