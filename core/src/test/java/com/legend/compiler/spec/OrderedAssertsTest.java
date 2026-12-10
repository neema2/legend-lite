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

    private static final String MODEL = "Class x::A { n: Integer[1]; items: x::B[*]; }\nClass x::B { name: String[1]; }\n";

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
        // the helper takes a function-typed parameter, legend-pure's grammar and not legend-engine's: it is a
        // resource, not a string of this class, so the parser-equivalence corpus (which reads core's test strings as
        // legend-engine's text) does not read it, as tools/equality-measure's models are files for the same reason
        ModelContext ctx = Compiler.compileModel(MODEL + resource("ordered-asserts-thunk.txt"));
        List<com.legend.compiler.spec.typed.TypedSpec> body = Compiler.query(ctx, "|x::helper(|x::A.all())").body();
        org.junit.jupiter.api.Assertions.assertEquals(OrderView.INCIDENTAL,
                OrderView.of(body.get(body.size() - 1), List.of()));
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

    private static String resource(String name) {
        try (java.io.InputStream in = OrderedAssertsTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("no test resource " + name + " beside OrderedAssertsTest");
            }
            return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
