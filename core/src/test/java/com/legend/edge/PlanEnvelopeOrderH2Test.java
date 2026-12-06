// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.error.ModelException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A PLAN'S ENVELOPE READ BY PLACE (piece 2A's second audit, MUST-FIX 1, 2026-12-06): the order rule exempts
 * {@code $r.values->at(0)} of a plan's execute only where the plan was built from a relation or TDS query, whose
 * envelope holds its one result; a plan of a class query holds its objects in the order the rows arrive, and a read of
 * one by place is refused. Typed in legend-engine's edition, which this test target installs (lite's refuses
 * {@code executionPlan} at the type-checker).
 */
class PlanEnvelopeOrderH2Test {

    private static final String PLAN_MODEL = """
            ###Pure
            Class model::Employee { name: String[1]; }
            ###Relational
            Database store::EmployeeDb ( Table T_EMPLOYEE (ID INTEGER PRIMARY KEY, NAME VARCHAR(100)) )
            ###Mapping
            Mapping model::EmployeeMapping
            ( model::Employee: Relational { ~mainTable [store::EmployeeDb] T_EMPLOYEE name: T_EMPLOYEE.NAME } )
            ###Connection
            RelationalDatabaseConnection store::C { store: store::EmployeeDb; type: H2;
                specification: LocalH2 { testDataSetupCSV: 'default\\nT_EMPLOYEE\\nID,NAME\\n1,Ann\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime test::TestRuntime { mappings: [model::EmployeeMapping]; connections: [ store::EmployeeDb: [ c0: store::C ] ]; }
            """;

    private static java.util.List<com.legend.compiler.spec.typed.TypedSpec> inEngine(ModelContext ctx, String query) {
        return Compiler.query(ctx, query).inEdition(com.legend.compiler.spec.edition.Edition.ENGINE).body();
    }

    private static String executed(String query, String read) {
        return "|let p = meta::pure::executionPlan::executionPlan(" + query
                + ", model::EmployeeMapping, test::TestRuntime.runtimeValue, []);"
                + " let r = $p->meta::pure::executionPlan::execute([], []); " + read + ";";
    }

    @Test
    @DisplayName("a plan's envelope: one TDS for a TDS query, admitted; a class query's objects by place, refused")
    void aPlansEnvelopeIsExemptOnlyForARelationOrATds() {
        ModelContext ctx = Compiler.compileModel(PLAN_MODEL);
        String tds = executed("|model::Employee.all()->project([e|$e.name], ['col'])",
                "assertSize($r.values->at(0)->cast(@meta::pure::tds::TabularDataSet).rows, 1)");
        // (typed in legend-engine's edition: lite's refuses executionPlan, a plan-text function, at the type-checker)
        assertDoesNotThrow(() -> com.legend.compiler.spec.OrderedAsserts.refuse(inEngine(ctx, tds)), tds);
        // the second audit's MUST-FIX 1, 2026-12-06
        String objects = executed("|model::Employee.all()",
                "assertEquals('Ann', $r.values->at(0)->cast(@model::Employee).name)");
        ModelException e = assertThrows(ModelException.class,
                () -> com.legend.compiler.spec.OrderedAsserts.refuse(inEngine(ctx, objects)), objects);
        assertTrue(e.getMessage().contains("reads one value by its place"), e.getMessage());
    }

}
