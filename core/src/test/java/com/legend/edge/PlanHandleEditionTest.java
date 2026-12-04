// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LEGEND-ENGINE'S PLAN HANDLE IS ADMITTED BY THE CODE'S EDITION (build 3 of the one-edition program, 2026-12-04, the
 * orchestrator's commit Y on register S427; RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)): lite's edition refuses {@code executionPlan} by
 * name where the code is typed -- a function's body too, whether or not a query calls it -- with S427's sentence;
 * legend-pure's and legend-engine's admit it ({@code compiler.spec.edition.PlanHandles}). The precedent is
 * {@link PureOnlyTextsEditionTest}.
 */
class PlanHandleEditionTest {

    private static final String MODEL = """
            Class x::P { name: String[1]; }
            ###Relational
            Database x::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(10)) )
            ###Mapping
            Mapping x::M ( x::P: Relational { ~mainTable [x::DB] T name: T.NAME } )
            ###Connection
            RelationalDatabaseConnection x::C { store: x::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ c0: x::C ] ]; }
            ###Pure
            function x::plan(): Any[1]
            {
                meta::pure::executionPlan::executionPlan(|x::P.all()->project([p|$p.name], ['name']), x::M,
                    x::RT.runtimeValue, [])
            }
            """;

    @Test
    @DisplayName("lite's edition refuses executionPlan by name, in a body no query calls")
    void litesEditionRefusesThePlanHandleByName() {
        List<String> errors = Compiler.compileErrors(MODEL);
        assertEquals(1, errors.size(), errors.toString());
        assertTrue(errors.get(0).contains("are not a user's to call"), errors.toString());
    }

    @Test
    @DisplayName("legend-pure's and legend-engine's editions admit it")
    void theOtherEditionsAdmitIt() {
        for (Edition e : List.of(Edition.PURE, Edition.ENGINE)) {
            assertEquals(List.of(), Compiler.compileFailures(MODEL, e), e.name());
        }
    }
}
