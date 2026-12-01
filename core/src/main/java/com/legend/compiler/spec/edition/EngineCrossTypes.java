// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * LEGEND-ENGINE'S COMPARISONS ACROSS TYPES, the {@link Edition#ENGINE} edition's answer to the comparison row of
 * {@link EditionRules#crossTypes} (B3 step 5, the one equality; the user's ruling of 2026-11-24, "Love it": strict typing
 * is lite's alone; the door's setting since the edition program's step 2b, 2026-11-26, moved here from the edge's
 * {@code EngineComparisons} by the one-edition program's E-2, 2026-12-01). legend-engine sends a comparison to the
 * database as written, so {@code 1 == 1.0} is the database's {@code 1 = 1.0} (true) and an enumeration column against a
 * String compares the column's stored value (the lowering's {@code EqEnum}): the answer is the comparison again, the
 * database's -- the call the typer typed, unchanged, in the query and in every body the query reaches.
 */
final class EngineCrossTypes implements CrossTypeRule {

    /** legend-engine's setting. */
    static final EngineCrossTypes RULE = new EngineCrossTypes();

    private EngineCrossTypes() {
    }

    @Override
    public TypedSpec inQuery(TypedCrossTypeComparison crossing) {
        return crossing.comparison();
    }

    @Override
    public boolean readsBodies() {
        return false;
    }

    @Override
    public TypedSpec inBody(TypedCrossTypeComparison crossing) {
        return crossing.comparison();
    }
}
