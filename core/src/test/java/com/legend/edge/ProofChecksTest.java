// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The one-edition proof's open checks (2026-12-02): an impossible cast around an aggregate at legend-engine's door
 * (the audit's B6), where the cast is legend-engine's own function inside a store query.
 */
class ProofChecksTest {

    private static final ModelContext MODELLED = Compiler.compileModel(EngineTablePlacementTest.MODEL);

    private static String engines(String query) {
        return PureV1Routes.asLegendEngine(Compiler.query(MODELLED, query)).plan("t::RT", PureText.PURE_V1).sql();
    }

    @Test
    @DisplayName("an impossible cast around an aggregate at legend-engine's door is the aggregate's value, as"
            + " legend-engine's processCast writes it: the same statement as the aggregate alone")
    void anImpossibleCastAroundAnAggregateIsTheValue() {
        String table = EngineTablePlacementTest.TABLE;
        String bare = engines("|" + table + "->groupBy(~[CODE], ~[n: x|$x.ID : y|$y->sum()])->from(t::RT)");
        String cast = engines("|" + table + "->groupBy(~[CODE], ~[n: x|$x.ID : y|$y->sum()->cast(@Date)])"
                + "->from(t::RT)");
        System.out.println("[proof-check] bare: " + bare);
        System.out.println("[proof-check] cast: " + cast);
        assertTrue(cast.toUpperCase(java.util.Locale.ROOT).contains("SUM("), cast);
        assertEquals(bare, cast);
    }
}
