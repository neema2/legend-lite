// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.error.ModelException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE ORDER RULE'S WALK (B3 step 4 and its review, 2026-11-24): an {@code assertEquals} or {@code assertNotEquals} of rows
 * with no defined order is refused, unless either side holds at most one value; a lambda's parameters are values, never
 * frames; an {@code assertError}'s lambda is not walked.
 */
class OrderedAssertsTest {

    private static final String MODEL = "Class x::A { n: Integer[1]; items: x::B[*]; }\nClass x::B { name: String[1]; }\n"
            + "function x::helper(f: Function<{->x::A[*]}>[1]): x::A[*] { $f->eval() }\n";

    private static void refuse(String query) {
        ModelContext ctx = Compiler.compileModel(MODEL);
        OrderedAsserts.refuse(Compiler.query(ctx, query).body());
    }

    @Test
    @DisplayName("an unsorted store read compared in order with several values: refused, naming the fixes")
    void anUnsortedReadIsRefused() {
        for (String q : List.of("|assertEquals([1, 2], x::A.all().n)", "|assertEquals(x::A.all().n, [1, 2])",
                "|assertNotEquals([1, 2], x::A.all().n)", "|let r = x::A.all(); assertEquals([1, 2], $r.n);")) {
            ModelException e = assertThrows(ModelException.class, () -> refuse(q), q);
            assertTrue(e.getMessage().contains("sort it, or say assertSameElements"), e.getMessage());
        }
    }

    @Test
    @DisplayName("sorted, one value on either side, order-free, a lambda's parameter, an assertError's lambda: admitted")
    void theseAreAdmitted() {
        for (String q : List.of("|assertEquals([1, 2], x::A.all().n->sort())", "|assertEquals([1], x::A.all().n)",
                "|assertEquals(1, x::A.all().n->toOne())", "|assertSameElements([1, 2], x::A.all().n)",
                "|let f = {l: Integer[*] | assertEquals([1, 2], $l)}; true;",
                "|assertError(| assertEquals([1, 2], x::A.all().n), 'no')")) {
            assertDoesNotThrow(() -> refuse(q), q);
        }
    }

    @Test
    @DisplayName("one value read by its place of unsorted rows, in a test body: refused, naming the fixes (ruling 5)")
    void aPositionReadOfUnsortedRowsIsRefused() {
        for (String q : List.of("|assertEquals(1, x::A.all().n->at(0))", "|assertEquals(1, x::A.all()->first().n)",
                "|assert(x::A.all()->at(1).n == 2)", "|let r = x::A.all(); assertEquals(1, $r->at(0).n);",
                "|assertEquals(1, x::A.all().n->head())", "|assertEquals(1, x::A.all().n->last())",
                // a read a let binds (the audit's MUST-FIX 4, 2026-12-06)
                "|let r = x::A.all()->at(0); assertEquals(1, $r.n);",
                // the pick a navigation starts from, a let deeper (the confirming audit's fix 2, 2026-12-06)
                "|let f = x::A.all()->at(0); let e = $f.items->at(0); assertEquals('a', $e.name);")) {
            ModelException e = assertThrows(ModelException.class, () -> refuse(q), q);
            assertTrue(e.getMessage().contains("reads one value by its place")
                    && e.getMessage().contains("sort the rows, or ask whether some row holds the condition"),
                    e.getMessage());
        }
    }

    @Test
    @DisplayName("a place read of sorted rows, of one value, of a written list, outside an assert: admitted")
    void thesePositionReadsAreAdmitted() {
        for (String q : List.of("|assertEquals(1, x::A.all().n->sort()->at(0))", "|assertEquals(1, [1, 2]->at(0))",
                "|assertEquals(1, x::A.all()->sortBy(a | $a.n)->first().n)",
                "|let v = x::A.all().n->at(0); true;",
                "|assertError(| assertEquals(1, x::A.all().n->at(0)), 'no')",
                "|assertEquals(1, x::A.all().n->filter(v | $v == 1)->size())")) {
            assertDoesNotThrow(() -> refuse(q), q);
        }
    }

    @Test
    @DisplayName("a function handed a lambda that reads the store: as ordered as the lambda's answer, INCIDENTAL, as on main")
    void aUserCallHandedAThunkReadsAsItsAnswer() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        List<com.legend.compiler.spec.typed.TypedSpec> body = Compiler.query(ctx, "|x::helper(|x::A.all())").body();
        org.junit.jupiter.api.Assertions.assertEquals(OrderView.INCIDENTAL,
                OrderView.of(body.get(body.size() - 1), List.of()));
    }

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
        assertDoesNotThrow(() -> OrderedAsserts.refuse(inEngine(ctx, tds)), tds);
        // the second audit's MUST-FIX 1, 2026-12-06
        String objects = executed("|model::Employee.all()",
                "assertEquals('Ann', $r.values->at(0)->cast(@model::Employee).name)");
        ModelException e = assertThrows(ModelException.class,
                () -> OrderedAsserts.refuse(inEngine(ctx, objects)), objects);
        assertTrue(e.getMessage().contains("reads one value by its place"), e.getMessage());
    }

    @Test
    @DisplayName("a pick of rows a root assert holds to one, then a navigation from it read by place: admitted")
    void aPickHeldToOneRowIsNoChoice() {
        // (the rows bound once, as the corpus's getter::testGetterTwice binds $result.values: two written x::A.all()
        // are two calls, at two places, which assertedOne does not take for one -- follow-up 10)
        String q = "|let rows = x::A.all(); assertSize($rows, 1); let f = $rows->at(0); let e = $f.items->at(0);"
                + " assertEquals('a', $e.name);";
        assertDoesNotThrow(() -> refuse(q), q);
    }
}
