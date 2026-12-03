// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.builtin.Pure;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.compiler.spec.edition.EditionRules;
import com.legend.model.FunctionId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * P3 (the one-edition program's proof, 2026-12-02): LEGEND-PURE'S AND LEGEND-ENGINE'S EDITIONS ARE ROWS THE EDGE
 * CONTRIBUTES. The core holds lite's edition alone; with the edge on the class path the core finds the other two as a
 * service, and each row names one of the core's functions.
 */
class EditionRowsTest {

    private static final String MODEL = """
            function x::loose(a: Integer[1]): Boolean[1] { $a == 1.5 }
            """;

    @Test
    @DisplayName("parseDecimal is Pure's exact parse in every edition: no edition's rows name it (S365, re-ruled)")
    void parseDecimalIsPuresInEveryEdition() {
        // the user, 2026-12-02: "Agree with fixing parseDecimal in engine mode using option A" -- legend-engine's
        // one-argument parseDecimal drops digits (H2's decimal(5, 2), every other database's bare decimal); lite's
        // answer is Pure's at every door, so neither edge edition maps the function to one of its own
        FunctionId parseDecimal = FunctionId.of(Pure.PARSE_DECIMAL__STRING_1);
        for (EditionRows rows : EditionRules.installedRows()) {
            assertTrue(!rows.calledFunctions().containsKey(parseDecimal), rows.edition() + " maps parseDecimal");
        }
    }

    @Test
    @DisplayName("with the edge on the class path, the core finds legend-pure's and legend-engine's rows, one each")
    void theEdgeInstallsTwoEditions() {
        Map<Edition, String> found = EditionRules.installedRows().stream()
                .collect(Collectors.toMap(EditionRows::edition, r -> r.getClass().getSimpleName()));
        assertEquals(Map.of(Edition.PURE, "PureEditionRows", Edition.ENGINE, "EngineEditionRows"), found);
    }

    @Test
    @DisplayName("a model's compile check is its edition's: lite's refuses a comparison across types in a body;"
            + " legend-engine's sends it as written (CrossTypeRuleTest's half that needs the edge)")
    void theCompileCheckIsTheEditions() {
        assertTrue(Compiler.compileErrors(MODEL).stream().anyMatch(m -> m.contains("compares Integer with Float")),
                Compiler.compileErrors(MODEL).toString());
        assertEquals(List.of(), Compiler.compileFailures(MODEL, Edition.ENGINE));
    }

    @Test
    @DisplayName("every 'as the database' function legend-engine's rows name has Pure's own function to stand for"
            + " outside a store query")
    void everyAsTheDatabaseFunctionHasPuresOwn() {
        for (var e : new EngineEditionRows().calledFunctions().entrySet()) {
            assertEquals(e.getKey(), EditionRules.puresOwn(e.getValue()), e.getValue().qualified());
        }
        assertEquals(EditionRules.CAST, EditionRules.puresOwn(Pure.AT_LEGEND_LITE_CAST_AS_THE_DATABASE.get(0)));
        assertEquals(null, EditionRules.puresOwn(FunctionId.of(Pure.TRIM__STRING_1)));
    }

    @Test
    @DisplayName("P5: a plain sort is the core's sortKeepingTies in legend-pure's and legend-engine's editions, only"
            + " where its list can hold a tie of value; lite's sort is its own")
    void aPlainSortKeepsItsTiesAsWrittenWhereItsListCanHoldOne() {
        var ctx = Compiler.compileModel(MODEL);
        String ties = Pure.Lite.SORT_KEEPING_TIES;
        String sort = "meta::pure::functions::collection::sort";
        for (Edition e : List.of(Edition.PURE, Edition.ENGINE)) {
            assertEquals(List.of(ties), called(Compiler.query(ctx, "|[3.0, 3, 1]->sort()").inEdition(e), ties, sort));
            assertEquals(List.of(ties), called(Compiler.query(ctx, "|[3.0, 'a', 3]->sort()").inEdition(e), ties, sort));
            // a list of one type keeps the plain sort, and so does a sort by a key
            assertEquals(List.of(sort), called(Compiler.query(ctx, "|[3, 1, 2]->sort()").inEdition(e), ties, sort));
            assertEquals(List.of(sort), called(Compiler.query(ctx, "|['b', 'a']->sort()").inEdition(e), ties, sort));
            assertEquals(List.of(sort),
                    called(Compiler.query(ctx, "|[3.0, 3, 1]->sort({a, b | $a->compare($b)})").inEdition(e), ties, sort));
        }
        assertEquals(List.of(sort), called(Compiler.query(ctx, "|[3.0, 3, 1]->sort()"), ties, sort));
    }

    @Test
    @DisplayName("a call its edition swaps keeps what its code wrote (the reference lane's measurement); a call no"
            + " edition swaps keeps nothing; equality ignores it")
    void aSwappedCallKeepsWhatItsCodeWrote() {
        // 2026-12-03, the user: "Yes add the original when we swap function but make sure nothing uses it for any real
        // decision" -- read here, by a test, and by the reference lane; by no main class
        // (ArchitectureTest.nothingDecidesByWhatAnEditionSwapped)
        var ctx = Compiler.compileModel(MODEL);
        String ties = Pure.Lite.SORT_KEEPING_TIES;
        String sort = "meta::pure::functions::collection::sort";
        var swapped = callsOf(Compiler.query(ctx, "|[3.0, 3, 1]->sort()").inEdition(Edition.PURE), ties);
        assertEquals(1, swapped.size());
        var c = swapped.get(0);
        assertEquals(sort, c.written().callee().qualifiedName());
        assertEquals(1, c.written().args());
        assertEquals(new com.legend.compiler.spec.typed.TypedNativeCall(c.callee(), c.args(), c.info(), c.pos()), c);
        var plain = callsOf(Compiler.query(ctx, "|[3.0, 3, 1]->sort()"), sort);
        assertEquals(1, plain.size());
        assertEquals(null, plain.get(0).written());
    }

    private static List<com.legend.compiler.spec.typed.TypedNativeCall> callsOf(com.legend.TypedQuery q, String fqn) {
        List<com.legend.compiler.spec.typed.TypedNativeCall> found = new java.util.ArrayList<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(q.body());
        while (!todo.isEmpty()) {
            var n = todo.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c && c.callee().qualifiedName().equals(fqn)) {
                found.add(c);
            }
            n.children().forEach(todo::push);
        }
        return found;
    }

    /** The calls in {@code q}'s typed body of the functions named {@code fqns}, by name, in the order met. */
    static List<String> calledIn(com.legend.TypedQuery q, String... fqns) {
        return called(q, fqns);
    }

    private static List<String> called(com.legend.TypedQuery q, String... fqns) {
        List<String> found = new java.util.ArrayList<>();
        java.util.Set<String> wanted = java.util.Set.of(fqns);
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(q.body());
        while (!todo.isEmpty()) {
            var n = todo.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c
                    && wanted.contains(c.callee().qualifiedName())) {
                found.add(c.callee().qualifiedName());
            }
            n.children().forEach(todo::push);
        }
        return found;
    }

    @Test
    @DisplayName("every database row settles a function the edition's calls name, into one of the core's functions")
    void everyDatabaseRowSettlesANamedFunction() {
        var rows = new EngineEditionRows();
        for (var e : rows.databaseRows().entrySet()) {
            // named by a call's function, or by a fact of its types (a Float's and a DateTime's text, toOne of an
            // operand always empty: written where the operand's type says so)
            assertTrue(rows.calledFunctions().containsValue(e.getKey()) || rows.typedFunctions().values().stream()
                    .flatMap(java.util.List::stream).anyMatch(w -> w.becomes().equals(e.getKey())),
                    e.getKey().qualified());
            assertTrue(!e.getValue().ofs().isEmpty(), e.getKey().qualified() + ": a row names the databases it settles on");
            for (var of : e.getValue().ofs()) {
                // one of the compiler's own functions, or the internal desugar a toOne with no check is (trustOne)
                assertTrue(Pure.COMPILER_OWN_IDS.containsKey(of.databases().qualified())
                        || Pure.AT_LEGEND_LITE_TRUST_ONE.contains(of.databases()), of.databases().qualified());
            }
            if (e.getValue().pures() != null) {
                // Pure's own function, where the row names one: a platform function, never one of the compiler's own
                assertTrue(e.getValue().pures().qualified().startsWith("meta::pure::functions::")
                        && !Pure.COMPILER_OWN_IDS.containsKey(e.getValue().pures().qualified()),
                        e.getValue().pures().qualified());
            }
        }
    }
}
