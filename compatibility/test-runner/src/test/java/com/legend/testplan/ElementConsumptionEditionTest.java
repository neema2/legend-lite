// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.edition.Edition;
import org.junit.jupiter.api.Test;

/**
 * THE CONSUMPTION OF ELEMENT BINDINGS where legend-engine's {@code executionPlan} types: the checks the test runner's
 * {@code ElementConsumptionTest.aLetHandingTheElementToAPlanningTimeNativeCarriesNothing} held until build 3's commit Y
 * (2026-12-04, RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays)) refused the plan handle in lite's edition, the only edition that module types in.
 * Restored here, in legend-pure's edition, as a compatibility door types such a body (the second audit of build 3's
 * fixes, its item 5, 2026-12-04: the record said BodyRouterParityTest held them, which checks only that the body is not
 * system-routed). The audit's HIGH-1 of M10c item 7b: a let that only HANDS the element's variable to a planning-time
 * native carries nothing -- the plan read as a value is no read of the store.
 */
class ElementConsumptionEditionTest {

    /** ElementConsumptionTest's model, the parts this body reads. */
    private static final String MODEL = """
            Class x::Firm { name: String[1]; }
            function x::rt(db: meta::relational::metamodel::Database[1]): meta::core::runtime::Runtime[1]
            { ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore(element = $db,
                connection = ^meta::external::store::relational::runtime::TestDatabaseConnection(
                  type = meta::relational::runtime::DatabaseType.H2))) }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn { store: x::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            """;
    private static final String QUERY = "|x::Firm.all()->project([f|$f.name], ['name'])";

    @Test
    void aLetHandingTheElementToAPlanningTimeNativeCarriesNothing() {
        String body = "{| let rt = x::rt(x::DB); let plan = meta::pure::executionPlan::executionPlan(" + QUERY
                + ", x::M, $rt, []); assertNotEmpty($plan.rootExecutionNode.executionNodes);}";
        ModelContext ctx = Compiler.compileModel(MODEL);
        TypedQuery q = Compiler.query(ctx, body).inEdition(Edition.PURE);
        ElementConsumption a = new ElementConsumption(q.body(), BodyClass.systemClasses(ctx), ctx, q.specs());
        assertTrue(a.consumedElementLet(0), "rt is consumed by the plan's orchestration argument");
        assertFalse(a.elementOnlyLet(1), "the plan carries no element: it is a value of its own");
        assertFalse(BodyClass.systemRouted(q, "x::RT"), "no system read: " + body);
    }
}
