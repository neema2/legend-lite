// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.model.FunctionId;

import java.util.Map;

/**
 * P3 (the one-edition program's proof, 2026-12-02): LEGEND-PURE'S EDITION, AS ROWS the compatibility edge contributes
 * and the core finds as a service. Each row names one of the core's functions or rules.
 */
public final class PureEditionRows implements EditionRows {

    /** A service's provider: found by the core, never made by hand. */
    public PureEditionRows() {
    }

    @Override
    public Edition edition() {
        return Edition.PURE;
    }

    /** Two types are never equal: legend-pure's comparison across types (register S127, S169). */
    @Override
    public CrossTypeRule crossTypes() {
        return PureCrossTypes.RULE;
    }

    /** A number by its written type, a date by its written precision (step 6B's slice 7). */
    @Override
    public FunctionId comparisonFunction(FunctionId lites) {
        return com.legend.builtin.Comparisons.asWritten(lites);
    }

    @Override
    public Map<FunctionId, FunctionId> calledFunctions() {
        return Map.of();
    }

    /** A plain sort keeps a tie of value in the order written (UpstreamTies; P5, 2026-12-02). */
    @Override
    public Map<FunctionId, FunctionId> tieFunctions() {
        return UpstreamTies.FUNCTIONS;
    }

    @Override
    public boolean impossibleCastIsTheDatabases() {
        return false;
    }

    @Override
    public Map<FunctionId, DatabaseRow> databaseRows() {
        return Map.of();
    }
}
