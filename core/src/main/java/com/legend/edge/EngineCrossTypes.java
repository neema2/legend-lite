// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * LEGEND-ENGINE'S COMPARISONS ACROSS TYPES, the {@code Edition.ENGINE} edition's answer to the comparison row of {@code
 * EditionRules.crossTypes}: a comparison is sent to the database as written ({@code 1 == 1.0} is the database's
 * {@code 1 = 1.0}), in the query and in a body, and no body is read for one. Moved here from the core's
 * {@code CrossTypeRule.AS_WRITTEN} by B1a of the one-edition program (2026-12-06): once the core's last reading with no
 * edition's rule (SpecCompiler.unchecked) was deleted, legend-engine's rows were its one user, so it is theirs, as
 * legend-pure's is ({@link PureCrossTypes}).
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
