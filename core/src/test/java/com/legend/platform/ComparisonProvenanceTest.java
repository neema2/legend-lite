// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.platform;

import com.legend.Compiler;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Where a comparison's code came from, after the query's functions stand in it (heavy failures A1, option c2,
 * 2026-12-10): a comparison written in a function's body keeps its position and names the function
 * ({@link TypedNativeCall#bodyOf}); the query's own names none and is {@link TypedNativeCall#theQuerysOwn}. Until
 * 2026-12-10 a body's comparison lost its position instead.
 */
class ComparisonProvenanceTest {

    private static final String MODEL = """
            function x::isOne(a: Integer[1]): Boolean[1] { $a == 1 }
            function x::same(a: Number[1], b: Number[1]): Boolean[1] { $a == $b }
            """;

    /** Functions over relations, two generic: lite's own grammar (legend-engine's grammar refuses a function's type
     *  parameters, so the parser-equivalence oracle rejects this block, kept apart from {@link #MODEL} so the rest still
     *  matches). */
    private static final String GENERIC = """
            function x::twos<T>(r: Relation<T>[1]): Relation<T>[1] { $r->filter(x | $x.n == 2) }
            function x::keep<T>(r: Relation<T>[1], f: Function<{T[1]->Boolean[1]}>[1]): Relation<T>[1] { $r->filter($f) }
            function x::outer(r: meta::pure::metamodel::relation::Relation<(n:Integer)>[1]): meta::pure::metamodel::relation::Relation<(n:Integer)>[1] { $r->x::keep(x | $x.n == 2) }
            """;

    /** The comparison calls ({@code ==}) in {@code query}'s body (a parameter's sides: no fold reads them) once every function it calls stands in it. */
    private static List<TypedNativeCall> comparisons(String query) {
        var ctx = Compiler.buildModel(com.legend.testing.Platform.model(MODEL + GENERIC));
        var specs = new SpecCompiler(ctx);
        List<TypedSpec> body = specs.typeQueryBodyMarked(
                com.legend.compiler.NameResolver.resolveQuery(com.legend.testing.Platform.spec(query)));
        body = new UserCallInliner(specs).inlineBody(body);
        List<TypedNativeCall> out = new ArrayList<>();
        body.forEach(s -> collect(s, out));
        return out;
    }

    private static void collect(TypedSpec n, List<TypedNativeCall> out) {
        if (n instanceof TypedNativeCall c && c.writtenName().endsWith("::equal")) {
            out.add(c);
        }
        n.children().forEach(k -> collect(k, out));
    }

    @Test
    @DisplayName("a comparison written in a function's body keeps its position and names the function")
    void aBodysComparisonNamesItsFunction() {
        for (var q : java.util.Map.of("{n: Integer[1]|x::isOne($n)}", "x::isOne", "{n: Number[1]|x::same($n, 1.5)}",
                "x::same").entrySet()) {
            List<TypedNativeCall> found = comparisons(q.getKey());
            assertEquals(1, found.size(), q + ": " + found);
            TypedNativeCall c = found.get(0);
            assertNotNull(c.pos(), q + ": a body's comparison keeps its position");
            assertEquals(q.getValue(), c.bodyOf(), q.getKey());
            assertFalse(c.theQuerysOwn(), q.getKey());
        }
    }

    @Test
    @DisplayName("the query's own comparison names no function and keeps its position")
    void theQuerysOwnNamesNone() {
        // over a known type and over an open one (Number)
        for (String q : List.of("{n: Integer[1]|$n == 1}", "{n: Number[1]|$n == 1.5}")) {
            List<TypedNativeCall> found = comparisons(q);
            assertEquals(1, found.size(), q + ": " + found);
            TypedNativeCall c = found.get(0);
            assertNotNull(c.pos(), q + ": the query's own comparison keeps its position");
            assertNull(c.bodyOf(), q);
            assertTrue(c.theQuerysOwn(), q);
        }
    }

    @Test
    @DisplayName("the query's own comparison kept for its call (an upcast side) names no function and keeps its position")
    void theQuerysOwnKeptForItsCallNamesNone() {
        // kept for its call (a side upcast to Number), it reaches UserCallInliner.atTheCall naming no function: the
        // query's own, answered as the record (a side that can raise is still evaluated), never as a plain call whose
        // provenance would be guessed (atTheCall throws then); its comparison keeps its position
        String q = "|[1, 2]->at(5)->cast(@Number) == 1.5";
        List<TypedNativeCall> found = comparisons(q);
        assertEquals(1, found.size(), q + ": " + found);
        TypedNativeCall c = found.get(0);
        assertNotNull(c.pos(), q + ": the query's own comparison keeps its position");
        assertNull(c.bodyOf(), q);
        assertTrue(c.theQuerysOwn(), q);
    }

    /** A mapped class, for a query the store resolver (phase H) rewrites. */
    private static final String STORED = """
            Class m::Person { name: String[1]; age: Integer[1]; }
            function m::isThirty(a: Integer[1]): Boolean[1] { $a == 30 }
            ###Relational
            Database s::DB ( Table T (NAME VARCHAR(50), AGE INTEGER) )
            ###Mapping
            Mapping m::M ( *m::Person: Relational { ~mainTable [s::DB] T
              name: T.NAME, age: T.AGE } )
            ###Runtime
            Runtime m::RT { mappings: [m::M]; }
            """;

    @Test
    @DisplayName("a body's comparison still names its function once the store resolver has rewritten the query (phase H)")
    void provenanceSurvivesTheStoreResolver() {
        // every rebuild of the call after it is marked (the inliner's substitutions, the store resolver's rewrite onto
        // the table's columns) goes through TypedNativeCall's with/withChildren/calling/asWritten/withInfo, which carry
        // bodyOf; a rebuild by a narrower constructor would drop it, and only this sees that past the inliner
        var ctx = Compiler.compileModel(STORED);
        var specs = new SpecCompiler(ctx);
        List<TypedSpec> body = specs.typeQueryBodyMarked(com.legend.compiler.NameResolver.resolveQuery(
                com.legend.testing.Own.spec("m::Person.all()->filter(p|m::isThirty($p.age))->project(~[name: p|$p.name])"
                        + "->from(m::RT)")));
        body = new UserCallInliner(specs).inlineBody(body);
        body = new com.legend.resolver.StoreResolver(ctx, specs).resolve(body, null);
        List<TypedNativeCall> found = new ArrayList<>();
        body.forEach(s -> collect(s, found));
        assertEquals(1, found.size(), String.valueOf(found));
        TypedNativeCall c = found.get(0);
        assertNotNull(c.pos(), "a body's comparison keeps its position past phase H");
        assertEquals("m::isThirty", c.bodyOf());
        assertFalse(c.theQuerysOwn());
    }

    @Test
    @DisplayName("a comparison in a body typed into its call over the caller's columns (a generic body) names that function")
    void aGenericBodysComparisonNamesItsFunction() {
        // x::twos is generic over the relation: its body is typed into the call, over the caller's own columns
        // (Typer.Compared.GENERIC_BODY, Overloads), as x::twos's code
        String q = "|#TDS\nn\n1\n2\n#->x::twos()";
        List<TypedNativeCall> found = comparisons(q);
        assertEquals(1, found.size(), q + ": " + found);
        assertNotNull(found.get(0).pos(), q);
        assertEquals("x::twos", found.get(0).bodyOf(), q);
    }

    @Test
    @DisplayName("a lambda a function's body hands a generic function is that body's code: its comparison names the body's"
            + " function, not the generic one")
    void aBodysLambdaInAGenericFunctionNamesTheBody() {
        // x::outer's lambda is met again where x::keep's body is typed into its call (Typer.callerLambdas): its author
        // is x::outer, so its comparison is x::outer's
        String q = "|#TDS\nn\n1\n2\n#->x::outer()";
        List<TypedNativeCall> found = comparisons(q);
        assertEquals(1, found.size(), q + ": " + found);
        assertNotNull(found.get(0).pos(), q);
        assertEquals("x::outer", found.get(0).bodyOf(), q);
    }

    @Test
    @DisplayName("each of TypedNativeCall's rebuilds keeps its provenance: with, withChildren, calling, asWritten, withInfo")
    void everyRebuildCarriesTheProvenance() {
        // TypedSpecChildrenTest's equals ignores bodyOf (as it ignores pos), so each rebuild is read here
        TypedNativeCall c = comparisons("{n: Integer[1]|x::isOne($n)}").get(0);
        assertEquals("x::isOne", c.bodyOf());
        assertEquals("x::isOne", c.with(c.args(), c.info(), c.pos()).bodyOf(), "with");
        assertEquals("x::isOne", ((TypedNativeCall) c.withChildren(c.args())).bodyOf(), "withChildren");
        assertEquals("x::isOne", c.calling(c.callee()).bodyOf(), "calling");
        assertEquals("x::isOne", ((TypedNativeCall) c.withInfo(c.info())).bodyOf(), "withInfo");
        TypedNativeCall swapped = new TypedNativeCall(c.callee(), c.args(), c.info(), c.pos(),
                new TypedNativeCall.Written(c.callee(), c.args().size()), c.bodyOf());
        assertEquals("x::isOne", swapped.asWritten().bodyOf(), "asWritten");
    }
}
