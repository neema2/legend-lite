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
    @DisplayName("a raw grid's rows read by place are no position read in any edition: the behaviour pinned (the final"
            + " audit of the setup-SQL build, 2026-12-06)")
    void aRawGridReadByPlaceIsNoPositionReadInEveryEdition() {
        // a PIN of the behaviour, not a bite: OrderedAsserts.readsARawGrid keys executeInDb by its effect now, as
        // BodyDriver, Overloads and BodyPlanner.isLiteralSelect do, but the change reaches nothing -- a literal
        // single-SELECT executeInDb is a TypedRawSqlRelation before the type-checker swaps legend-engine's function in
        // (Overloads.rawGridOrSelf, ahead of Typer.doorsOwn), and a non-literal one is DEFINED in OrderView, never refused
        // or rewritten; so this passes on the code before the change too (the second audit of the fix batch, 2026-12-06)
        var ctx = Compiler.compileModel(MODEL);
        String q = "|let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType.H2); "
                + "let rs = meta::relational::metamodel::execute::executeInDb('select 1 as N', $c, 0, 1000); "
                + "assertEquals(1, $rs.rows->at(0).getInteger('N'));";
        for (Edition e : List.of(Edition.LITE, Edition.PURE, Edition.ENGINE)) {
            List<com.legend.compiler.spec.typed.TypedSpec> body = Compiler.query(ctx, q).inEdition(e).body();
            com.legend.compiler.spec.typed.TypedSpec last = body.get(body.size() - 1);
            com.legend.compiler.spec.typed.TypedNativeCall assertion = (com.legend.compiler.spec.typed.TypedNativeCall) last;
            assertEquals(null, com.legend.compiler.spec.OrderedAsserts.positionRead(assertion.args().get(1),
                    body.subList(0, body.size() - 1)), e.name());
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
            // one exception, named: ruling 7's executeInDb (the user, 2026-12-05) is never in a store query and means
            // legend-engine's own wherever it is called, so outside one it stands for itself (the setup-SQL build's
            // part 8; the gate of the confirming audit's fixes, 2026-12-06)
            FunctionId outside = Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.contains(e.getValue())
                    ? e.getValue() : e.getKey();
            assertEquals(outside, EditionRules.puresOwn(e.getValue()), e.getValue().qualified());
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

    @Test
    @DisplayName("what a call's code wrote is read from the call alone, and survives inlining: a function's body swapped"
            + " by its edition reads as the function its code wrote, its word arguments dropped")
    void whatTheCodeWroteSurvivesInlining() {
        // 2026-12-03, the user: "ideally merges into one way of writing", then "Okay agree with all" -- the catalogue's
        // table (builtin.WrittenAs) deleted; the call's own record is the one record, kept by every rewrite of the call
        var ctx = Compiler.compileModel("""
                function x::sorted(l: Number[*]): Number[*] { $l->sort() }
                function x::one(l: String[0..1]): String[1] { $l->toOne() }
                Class x::P { n: String[0..1]; }
                """);
        String sort = "meta::pure::functions::collection::sort";
        var pures = Compiler.query(ctx, "|x::sorted([3.0, 3, 1])").inEdition(Edition.PURE);
        var sorts = callsIn(new com.legend.compiler.spec.UserCallInliner(pures.specs()).inlineBody(pures.body()),
                Pure.Lite.SORT_KEEPING_TIES);
        assertEquals(1, sorts.size());
        assertEquals(sort, sorts.get(0).writtenName());
        assertEquals(1, sorts.get(0).writtenArgs().size());
        // a value that may be missing (a written one is the value itself, and its toOne is folded away)
        var engines = Compiler.query(ctx, "|x::P.all()->map(p | x::one($p.n))").inEdition(Edition.ENGINE);
        var ones = callsIn(new com.legend.compiler.spec.UserCallInliner(engines.specs()).inlineBody(engines.body()),
                Pure.TO_ONE_AS_THE_DATABASE__T_MANY.qualifiedName());
        assertEquals(1, ones.size());
        assertEquals(FunctionId.of(Pure.TO_ONE__T_MANY), ones.get(0).writtenId());
        assertEquals("meta::pure::functions::multiplicity::toOne", ones.get(0).writtenName());
        // a call no edition swapped reads as itself
        var lites = Compiler.query(ctx, "|x::sorted([3.0, 3, 1])");
        var plain = callsIn(new com.legend.compiler.spec.UserCallInliner(lites.specs()).inlineBody(lites.body()), sort);
        assertEquals(1, plain.size());
        assertEquals(plain.get(0).callee().id(), plain.get(0).writtenId());
        assertEquals(plain.get(0).args(), plain.get(0).writtenArgs());
    }

    @Test
    @DisplayName("each function the type-checker writes only in place of a call is an installed edition's choice for"
            + " one, and a call of it without its record of what the code wrote is refused")
    void aSwappedInFunctionIsAnEditionsChoiceAndKeepsItsRecord() {
        java.util.Set<String> chosen = new java.util.HashSet<>();
        for (EditionRows rows : EditionRules.installedRows()) {
            rows.calledFunctions().values().forEach(f -> chosen.add(nameOf(f)));
            rows.typedFunctions().values().forEach(l -> l.forEach(w -> chosen.add(nameOf(w.becomes()))));
        }
        for (String f : Pure.WRITTEN_IN_PLACE_OF_A_CALL) {
            assertTrue(chosen.contains(f), f + " is no installed edition's function for a call");
        }
        var ctx = Compiler.compileModel("""
                function x::one(l: String[0..1]): String[1] { $l->toOne() }
                Class x::P { n: String[0..1]; }
                """);
        var engines = Compiler.query(ctx, "|x::P.all()->map(p | x::one($p.n))").inEdition(Edition.ENGINE);
        var one = callsIn(new com.legend.compiler.spec.UserCallInliner(engines.specs()).inlineBody(engines.body()),
                Pure.TO_ONE_AS_THE_DATABASE__T_MANY.qualifiedName()).get(0);
        var lost = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> new com.legend.compiler.spec.typed.TypedNativeCall(one.callee(), one.args(), one.info()));
        assertTrue(lost.getMessage().contains("a rewrite lost it"), lost.getMessage());
    }

    private static String nameOf(FunctionId f) {
        return java.util.Objects.requireNonNull(Pure.nativeFunctionById(f.qualified()), f.toString()).qualifiedName();
    }

    private static List<com.legend.compiler.spec.typed.TypedNativeCall> callsIn(
            List<com.legend.compiler.spec.typed.TypedSpec> body, String fqn) {
        List<com.legend.compiler.spec.typed.TypedNativeCall> found = new java.util.ArrayList<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(body);
        while (!todo.isEmpty()) {
            var n = todo.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c && c.callee().qualifiedName().equals(fqn)) {
                found.add(c);
            }
            n.children().forEach(todo::push);
        }
        return found;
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
                // Pure's own function, where the row names one: a platform function, never one of the compiler's own,
                // or the function legend-pure's edition writes in a platform function's place (a written DateTime's
                // text, dateTimeTextAsPure: census C11, 2026-12-03)
                var pures = e.getValue().pures();
                assertTrue(pures.qualified().startsWith("meta::pure::functions::")
                        && !Pure.COMPILER_OWN_IDS.containsKey(pures.qualified())
                        || new PureEditionRows().typedFunctions().values().stream().flatMap(java.util.List::stream)
                                .anyMatch(w -> w.becomes().equals(pures)),
                        pures.qualified());
            }
        }
    }
}
