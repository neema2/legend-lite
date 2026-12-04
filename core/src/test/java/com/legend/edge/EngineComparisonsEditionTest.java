// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LEGEND-ENGINE'S API DOOR TYPES ITS QUERIES IN LEGEND-ENGINE'S EDITION (the audit of build 4 of the one-edition
 * program, fix 1, 2026-12-04): the pure/v1 routes' entry, {@link EngineComparisons#query}, package-private, so pinned
 * here among the core's edge tests; every other door's admit is pinned by compatibility's {@code DoorEditionsTest}.
 * Until build 4 the planner refused a query planned in a style whose edition was not the one the query was typed in.
 */
class EngineComparisonsEditionTest {

    private static final ModelContext CTX = Compiler.compileModel("Class x::Firm { name: String[1]; }");

    @Test
    void theRoutesEntryTypesAQueryInLegendEnginesEdition() {
        assertEquals(Edition.ENGINE, EngineComparisons.query(CTX, "|1 + 1").specs().edition());
        assertEquals(Edition.ENGINE, EngineComparisons.asTheDatabases(Compiler.query(CTX, "|1 + 1")).specs().edition());
    }
}
