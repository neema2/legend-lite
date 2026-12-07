// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compat.UpstreamTestBodies;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.builtin.Pure;
import com.legend.compiler.element.ModelContext;
import com.legend.database.Databases;
import com.legend.model.ConnectionData;
import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.executionplan.ExecutionPlan;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.TestSessions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WHERE EQUAL NUMBERS OF DIFFERENT TYPES LAND, AT EACH DOOR (the edition program's step 6, slice 6.2; the user's
 * rulings of 2026-11-26 ~23:10: lite's rule in lite's mode, upstream's in the other two). Each expression is planned
 * and run at lite's own door, at legend-pure's and at legend-engine's two, and its answer is read as typed values: an
 * Integer 3 and a Float 3.0 are different answers here, though both print as a three.
 *
 * <p>Upstream's answers are not recalled. Each is taken from
 * {@code docs/records/edition-homework/upstream-step6/answers.md}, groups B and E, where interpreted legend-pure,
 * compiled legend-pure and legend-engine's own Java were each RUN on 2026-11-26 and agree on every row; the
 * two-argument {@code min} alone is READ, in the pinned source, and says so where it is held. Lite's own answers are
 * its rule: equal numbers are placed by their type (Integer, Float, Decimal), and two written values of two types
 * are never compared.
 */
class UpstreamTiesTest {

    /** A table with an Integer and a Float column, on the platform's own engine. */
    private static final String MODEL = """
            ###Pure
            function u::same(a: Number[1], b: Number[1]): Boolean[1] { $a == $b }
            function u::less(a: Number[1], b: Number[1]): Boolean[1] { $a < $b }
            function u::amongWholes(a: Number[1]): Boolean[1] { $a->in([0, 1]) }
            function u::amongFloats(a: Number[1]): Boolean[1] { $a->in([0.0, 1.0]) }
            function u::alike(a: Any[1], b: Any[1]): Boolean[1] { $a == $b }
            function u::holds(a: Any[*], b: Any[1]): Boolean[1] { $a->contains($b) }
            function u::firstsMeet(a: Integer[*], b: Float[*]): Boolean[1] { $a->first() == $b->first() }
            function u::textMeetsNumber(a: String[*], b: Integer[*]): Boolean[1] { $a->first() == $b->first() }
            function u::computedMeet(): Boolean[1] { [1, 2]->filter(x|$x * 2 > 3)->first() == [2.0]->filter(x|$x * 2.0 > 3.0)->first() }
            function u::computedEmpty(): Boolean[1] { [1]->filter(x|$x > 5)->first() == [1.0]->filter(x|$x > 5.0)->first() }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, I INTEGER, F FLOAT ) )
            ###Connection
            RelationalDatabaseConnection s::Conn
            {
                store: s::DB;
                type: %s;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime s::RT { mappings: []; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """.formatted(Databases.PLATFORM.name());

    private static final ModelContext CONTEXT = Compiler.compileModel(MODEL);

    /** A door: the style its plans are made in, and how it admits a typed query (each compatibility door answers a
     *  comparison across types its own way before anything is planned). */
    private enum Door {
        LITE(null) {
            @Override
            TypedQuery admitted(TypedQuery typed) {
                return typed;
            }
        },
        /** PCT's legend-pure run. */
        LEGEND_PURE(PureText.ENGINE_CONNECTION_DATA) {
            @Override
            TypedQuery admitted(TypedQuery typed) {
                return PureComparisons.asPures(typed);
            }
        },
        /** legend-engine's API, where a statement that reads no store is stamped as its own Java's. */
        LEGEND_ENGINE(PureText.ENGINE_CONNECTION_DATA) {
            @Override
            TypedQuery admitted(TypedQuery typed) {
                return com.legend.edge.EngineComparisons.asTheDatabases(typed);
            }
        },
        /** PCT's legend-engine run: the case under {@code ->from(runtime)}, as legend-engine's own PCT adapter sends it
         *  (the door's part, {@code HarnessDoor.sent}; the one-edition program's L5, 2026-12-03: until then a style of
         *  its own whose edition said its programs all ran in the store). */
        LEGEND_ENGINE_PCT(PureText.ENGINE_CONNECTION_DATA) {
            @Override
            TypedQuery admitted(TypedQuery typed) {
                return com.legend.compat.HarnessDoor.ENGINE.sent(EngineComparisons.asTheDatabases(typed),
                        com.legend.compat.Harness.PCT_CASES, "s::RT");
            }
        };

        /** The connection data the door overlays on the query's connections: none at lite's own door. */
        final com.legend.model.@com.legend.base.Nullable ConnectionData style;

        Door(com.legend.model.@com.legend.base.Nullable ConnectionData style) {
            this.style = style;
        }

        TypedQuery onItsConnections(TypedQuery typed) {
            return style == null ? typed : typed.withConnectionData(style);
        }

        com.legend.model.ConnectionData opens() {
            return style == null ? ConnectionData.PRODUCT : style;
        }

        abstract TypedQuery admitted(TypedQuery typed);
    }

    private static final List<Door> UPSTREAMS = List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE, Door.LEGEND_ENGINE_PCT);

    private static ExecutionPlan plan(Door door, String query) {
        return door.onItsConnections(door.admitted(Compiler.query(CONTEXT, query))).executionPlan("s::RT", java.util.Set.of());
    }

    /** {@code query}'s answer at {@code door}, each value with its type. */
    private static List<String> answer(Door door, String query) throws Exception {
        ExecutionPlan plan = plan(door, query);
        try (Connection c = TestBackends.platform().open(door.opens())) {
            List<String> out = new ArrayList<>();
            for (List<Object> row : com.legend.testexec.Rows.of(plan, Map.of(), plan.sendsTheAnswer()
                    ? PlanSessions.acquired(TestSessions.over(c), plan.answerSql().target())
                    : PlanSessions.of(TestSessions.over(c)), java.util.UUID.randomUUID()).rows()) {
                assertEquals(1, row.size(), query);
                out.add(typed(row.get(0)));
            }
            return out;
        }
    }

    /** A value with its type's name: the carrier the typed seam hands says which number type it is. */
    private static String typed(Object cell) {
        Object value = cell instanceof com.legend.result.TaggedCell t ? t.value() : cell;
        if (value instanceof Long whole) {
            return "Integer " + whole;
        }
        if (value instanceof Double d) {
            return "Float " + d;
        }
        if (value instanceof BigDecimal exact) {
            return "Decimal " + exact.stripTrailingZeros().toPlainString();
        }
        if (value instanceof String text) {
            return "String " + text;
        }
        if (value instanceof Boolean truth) {
            return "Boolean " + truth;
        }
        throw new AssertionError("a value of a kind this test reads none of: " + value.getClass().getName());
    }

    /** One expression: upstream's answer (answers.md's row {@code id}) and lite's own. */
    private record Case(String id, String query, List<String> upstream, List<String> lite) {
    }

    private static final String I3 = "Integer 3";
    private static final String F3 = "Float 3.0";
    private static final String D3 = "Decimal 3";
    private static final String I1 = "Integer 1";

    /** Group B's list forms: every row, upstream's answer as run on all three runtimes. */
    private static final List<Case> LISTS = List.of(
            new Case("B1", "|[3, 3.0]->max()", List.of(F3), List.of(F3)),
            new Case("B2", "|[3.0, 3]->max()", List.of(I3), List.of(F3)),
            new Case("B3", "|[3, 3.0]->min()", List.of(F3), List.of(I3)),
            new Case("B4", "|[3.0, 3]->min()", List.of(I3), List.of(I3)),
            new Case("B5", "|[3.0, 3, 1]->sort()", List.of(I1, F3, I3), List.of(I1, I3, F3)),
            new Case("B6", "|[3, 3.0, 1]->sort()", List.of(I1, I3, F3), List.of(I1, I3, F3)),
            // (lite: an exact number before a Float, and two equal exact numbers in the order they were written --
            // the user's ruling of 2026-11-27; until then Integer, Float, Decimal)
            new Case("B7", "|[3D, 3.0, 3]->sort()", List.of(D3, F3, I3), List.of(D3, I3, F3)),
            new Case("B9", "|[3.0, 'a', 3]->sort()", List.of(F3, I3, "String a"), List.of(I3, F3, "String a")),
            new Case("B9x", "|['a', 3, 3.0]->sort()", List.of(I3, F3, "String a"), List.of(I3, F3, "String a")));

    /** The forms of several arguments: upstream keeps the left of a tie (B8a and B8b run; {@code min} read in
     *  {@code min.pure:27-30}). */
    private static final Map<String, String> ARGUMENTS = arguments();

    private static Map<String, String> arguments() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("|max(3, 3.0)", I3);
        out.put("|max(3.0, 3)", F3);
        out.put("|min(3, 3.0)", I3);
        out.put("|min(3.0, 3)", F3);
        return out;
    }

    @Test
    @DisplayName("lite's own door places equal numbers of different types by their type, wherever they are written")
    void litesDoorAnswersLitesRule() throws Exception {
        for (Case c : LISTS) {
            assertEquals(c.lite(), answer(Door.LITE, c.query()), c.id() + " " + c.query());
        }
    }

    @Test
    @DisplayName("legend-pure's door and legend-engine's two answer what all three upstream runtimes answered: a sort"
            + " keeps equal numbers as written, a list's max and min keep the last written of a tie")
    void theCompatibilityDoorsAnswerUpstreams() throws Exception {
        for (Door door : UPSTREAMS) {
            for (Case c : LISTS) {
                assertEquals(c.upstream(), answer(door, c.query()), door + " " + c.id() + " " + c.query());
            }
        }
    }

    @Test
    @DisplayName("a sort that is read further keeps its door's order: the sorted list printed and joined")
    void aSortReadFurtherKeepsItsDoorsOrder() throws Exception {
        String query = "|[3.0, 3, 1]->sort()->map(x | $x->toString())->joinStrings(',')";
        assertEquals(List.of("String 1,3,3.0"), answer(Door.LITE, query), "lite");
        for (Door door : UPSTREAMS) {
            assertEquals(List.of("String 1,3.0,3"), answer(door, query), door.toString());
        }
    }

    @Test
    @DisplayName("numbers of different types in a mixed list: lite's two families; the compatibility doors keep three"
            + " types never equal")
    void mixedNumbersKeepThreeTypesAtTheCompatibilityDoors() throws Exception {
        // the user's ruling of 2026-11-27: lite's numbers are of two families (an Integer and a Decimal equal by
        // value), and "legend-pure's and legend-engine's modes keep their own behaviour" -- each door answers what it
        // answered before the ruling, interpreted legend-pure's answer on every row (answers.md, group A: A1, A4,
        // A5, A7; compiled legend-pure says true on the first three and legend-engine on the third, as recorded)
        Map<String, String[]> rows = new java.util.LinkedHashMap<>();
        rows.put("|[3, 'a']->contains(3D)", new String[] {"Boolean true", "Boolean false"});
        rows.put("|3->in([3D, 'a'])", new String[] {"Boolean true", "Boolean false"});
        rows.put("|[3, 'a'] == [3D, 'a']", new String[] {"Boolean true", "Boolean false"});
        rows.put("|[3, 3D]->removeDuplicates()->size()", new String[] {"Integer 1", "Integer 2"});
        // and what no rule moves: an exact number never equals a Float, at any door
        rows.put("|[1, 'a']->contains(1.0)", new String[] {"Boolean false", "Boolean false"});
        rows.put("|[1, 1.0]->removeDuplicates()->size()", new String[] {"Integer 2", "Integer 2"});
        for (Map.Entry<String, String[]> e : rows.entrySet()) {
            assertEquals(List.of(e.getValue()[0]), answer(Door.LITE, e.getKey()), "lite " + e.getKey());
            for (Door door : UPSTREAMS) {
                assertEquals(List.of(e.getValue()[1]), answer(door, e.getKey()), door + " " + e.getKey());
            }
        }
    }

    @Test
    @DisplayName("a function written for Number: legend-pure's door answers by the types its arguments have, as"
            + " legend-pure does")
    void aFunctionWrittenForNumberAtLegendPuresDoor() throws Exception {
        // run 2026-11-26 on interpreted and compiled legend-pure (answers.md, group D: D1 to D6): two types are
        // never equal, a literal written in the function is NOT read as the argument's type, an ordering is by
        // value. Until the edition program's step 6 legend-pure's door sent a function's comparison to the database,
        // which answered same(1, 1.0) true
        Map<String, String> pure = new java.util.LinkedHashMap<>();
        pure.put("|u::same(1, 1.0)", "Boolean false");
        pure.put("|u::same(1, 1)", "Boolean true");
        pure.put("|u::amongWholes(1.0)", "Boolean false");
        pure.put("|u::amongWholes(1)", "Boolean true");
        pure.put("|u::amongFloats(1)", "Boolean false");
        pure.put("|u::amongFloats(1.0)", "Boolean true");
        pure.put("|u::less(1, 1.0)", "Boolean false");
        pure.put("|u::less(1, 2.0)", "Boolean true");
        for (Map.Entry<String, String> e : pure.entrySet()) {
            assertEquals(List.of(e.getValue()), answer(Door.LEGEND_PURE, e.getKey()), e.getKey());
        }
        // lite's own door: by the types too, but a literal the function's author wrote reads as the argument's type
        assertEquals(List.of("Boolean false"), answer(Door.LITE, "|u::same(1, 1.0)"));
        assertEquals(List.of("Boolean true"), answer(Door.LITE, "|u::amongWholes(1.0)"));
    }

    @Test
    @DisplayName("a function written for Any: legend-pure's door and legend-engine's answer by the types its arguments have at the"
            + " call, as legend-pure does")
    void aFunctionWrittenForAnyAnswersByTheCallsTypesAtEachCompatibilityDoor() throws Exception {
        // the placement-pass build's option 2, 2026-12-07: a body typed against Any sees no type, so the call's own types
        // decide it -- at legend-pure's door by legend-pure's rule where the body is typed into the call, and at
        // legend-engine's by lite's own rule, where its own Java runs the body outside any store query (EqualityClasses
        // .neverEqual: two types that can never be equal, a membership across them finds nothing). The two agree here
        // (answers.md, group D, run 2026-11-26). Not legend-engine's PCT door: it writes the program into a store query
        // (->from(runtime)), where the comparison is the database's, legend-engine's meaning there
        Map<String, String> cases = new java.util.LinkedHashMap<>();
        cases.put("|u::alike(1, 1.0)", "Boolean false");
        cases.put("|u::alike(1, 'a')", "Boolean false");
        cases.put("|u::alike(2, 2)", "Boolean true");
        cases.put("|u::holds([1, 2], 2.0)", "Boolean false");
        cases.put("|u::holds([1, 2], 2)", "Boolean true");
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            for (Map.Entry<String, String> e : cases.entrySet()) {
                assertEquals(List.of(e.getValue()), answer(door, e.getKey()), door + " " + e.getKey());
            }
        }
    }

    /** {@code query}'s answer at {@code door}, or the refusal or error it raised, by its class's simple name. */
    private static String answerOrRaised(Door door, String query) {
        try {
            return String.join("; ", answer(door, query));
        } catch (Exception | AssertionError e) {
            return "raised " + e.getClass().getSimpleName();
        }
    }

    @Test
    @DisplayName("outside any store query, an Integer against a computed Decimal answers as it does against a written"
            + " one, by type: in, contains and indexOf find nothing, eq is false, at legend-pure's door and"
            + " legend-engine's")
    void anIntegerAgainstAComputedDecimalOutsideAStore_byTypeAsAgainstAWrittenOne() throws Exception {
        // landing train 1's audit, B1 (2026-12-07): the placement pass's eq question carried lite's literal rule (a
        // whole-number literal written against a Decimal VALUE reads as a Decimal: eq($x.salary, 50000)), so against a
        // COMPUTED Decimal the literal 1 matched by value, true, 0, where a written Decimal list answered by type. Main
        // (2a35b99442) answered all four by type, as legend-pure and legend-engine's own Java do (answers.md, group D;
        // S460); the written list's answers are the control
        String decimals = "[1D, 2D]->filter(x|$x > 0D)";
        Map<String, String> cases = new LinkedHashMap<>();
        cases.put("|" + decimals + "->contains(1)", "Boolean false");
        cases.put("|1->in(" + decimals + ")", "Boolean false");
        cases.put("|" + decimals + "->indexOf(1)", "Integer -1");
        cases.put("|eq(1, " + decimals + "->at(0))", "Boolean false");
        cases.put("|eq(1, 2D - 1D)", "Boolean false");
        cases.put("|1->in([1D, 2D])", "Boolean false");
        cases.put("|[1D, 2D]->indexOf(1)", "Integer -1");
        Map<String, String> expected = new LinkedHashMap<>();
        Map<String, String> answered = new LinkedHashMap<>();
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            for (Map.Entry<String, String> e : cases.entrySet()) {
                expected.put(door + " " + e.getKey(), e.getValue());
                answered.put(door + " " + e.getKey(), answerOrRaised(door, e.getKey()));
            }
        }
        assertEquals(expected, answered);
    }

    @Test
    @DisplayName("outside any store query, two containers whose types differ inside them, and an equality neither of"
            + " whose sides always holds a value, are left to the database's comparison, as before the placement pass")
    void containersAndSidesThatMayBeEmptyOutsideAStore_areTheDatabases() throws Exception {
        // landing train 1's audit, B2 (2026-12-07): the placement pass's option 2 answered these by lite's never-equal
        // rule (false, or true only where both sides are empty); main (2a35b99442) left them to the database's =,
        // legend-pure's rule reading neither inside a container nor an equality whose sides may both be empty
        // (PureCrossTypes.answer: insideAContainer, neverEmpty). Each answer below was measured on main first. The sides
        // are computed: a literal list's first() is its element by the time the comparison is placed (the inliner's
        // unroll), so [1]->first() == [1.0]->first() is 1 == 1.0 and tests nothing here (the audit of 33d72e4f).
        // legend-pure's door refuses such an equality written in the query itself (PureComparisons.asPures), so its
        // cases are written in a function's body
        Map<String, String> pure = new LinkedHashMap<>();
        Map<String, String> engine = new LinkedHashMap<>();
        // (a) a pair and a list whose types differ only inside them
        for (String q : List.of("|pair(1, 'a') == pair(1.0, 'a')", "|list([1, 2]) == list([1.0, 2.0])")) {
            pure.put(q, "Boolean true");
            engine.put(q, "Boolean true");
        }
        // (b) two types, each side computed and possibly empty: the database's null-safe =
        engine.put("|[1, 2]->filter(x|$x * 2 > 3)->first() == [2.0]->filter(x|$x * 2.0 > 3.0)->first()", "Boolean true");
        engine.put("|['2', 'a']->filter(x|$x->startsWith('2'))->first() == [1, 2]->filter(x|$x > 1)->first()",
                "Boolean true");
        engine.put("|[1]->filter(x|$x > 5)->first() == [1.0]->filter(x|$x > 5.0)->first()", "Boolean true");
        engine.put("|u::computedMeet()", "Boolean true");
        pure.put("|u::computedMeet()", "Boolean true");
        pure.put("|u::computedEmpty()", "Boolean true");
        pure.put("|u::firstsMeet([1, 2]->filter(x|$x > 1), [2.0]->filter(x|$x > 1.0))", "Boolean true");
        pure.put("|u::textMeetsNumber(['2']->filter(x|$x->length() > 0), [2]->filter(x|$x > 1))", "Boolean true");
        // and a side that always holds a value: answered by the types
        pure.put("|1 == [1.0]->first()", "Boolean false");
        engine.put("|1 == [1.0]->first()", "Boolean false");
        Map<String, String> expected = new LinkedHashMap<>();
        Map<String, String> answered = new LinkedHashMap<>();
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            for (Map.Entry<String, String> e : (door == Door.LEGEND_PURE ? pure : engine).entrySet()) {
                expected.put(door + " " + e.getKey(), e.getValue());
                answered.put(door + " " + e.getKey(), answerOrRaised(door, e.getKey()));
            }
        }
        assertEquals(expected, answered);
    }

    @Test
    @DisplayName("of several arguments the compatibility doors keep the first of a tie: max(3, 3.0) is the Integer")
    void ofSeveralArgumentsTheCompatibilityDoorsKeepTheFirst() throws Exception {
        for (Door door : UPSTREAMS) {
            for (Map.Entry<String, String> e : ARGUMENTS.entrySet()) {
                assertEquals(List.of(e.getValue()), answer(door, e.getKey()), door + " " + e.getKey());
            }
        }
    }

    /** Group E (run on all three runtimes the same day, after this session read the functions' bodies in the pinned
     *  source): {@code greatest} and {@code least} are the generic {@code max} and {@code min} over a list, a sort's
     *  last and a sort's first ({@code core_functions_standard/collection/max.pure:22-35}, {@code min.pure:22-35}).
     *  The sort keeps equal numbers as written, so {@code greatest} keeps the LAST written of a tie and
     *  {@code least}, with the generic {@code min} of a list that is not all numbers, the FIRST. Only the number
     *  {@code min} is the fold that keeps the last (B3, B4). */
    private static final List<Case> BY_THE_SORT = List.of(
            new Case("E1", "|[3, 3.0]->least()", List.of(I3), List.of(I3)),
            new Case("E2", "|[3.0, 3]->least()", List.of(F3), List.of(I3)),
            new Case("E3", "|[3, 3.0]->greatest()", List.of(F3), List.of(F3)),
            new Case("E4", "|[3.0, 3]->greatest()", List.of(I3), List.of(F3)),
            new Case("E5", "|[3, 3.0, 'a']->min()", List.of(I3), List.of(I3)),
            new Case("E6", "|[3.0, 3, 'a']->min()", List.of(F3), List.of(I3)),
            new Case("E7", "|[3, 3.0, 'a']->max()", List.of("String a"), List.of("String a")),
            new Case("E8", "|[3.0, 3, 'a']->max()", List.of("String a"), List.of("String a")));

    @Test
    @DisplayName("greatest keeps the last written of a tie and least the first at the compatibility doors, as the"
            + " sort they are written with does; lite's door keeps the one its type orders so")
    void greatestAndLeastFollowTheSort() throws Exception {
        for (Case c : BY_THE_SORT) {
            for (Door door : UPSTREAMS) {
                assertEquals(c.upstream(), answer(door, c.query()), door + " " + c.id() + " " + c.query());
            }
            assertEquals(c.lite(), answer(Door.LITE, c.query()), c.id() + " " + c.query());
        }
    }

    @Test
    @DisplayName("lite's own door refuses max and min of two numbers of different types where it compiles them: two"
            + " types never compare")
    void litesDoorRefusesSeveralArgumentsOfTwoTypes() {
        for (String query : ARGUMENTS.keySet()) {
            com.legend.error.ModelException refused = assertThrows(com.legend.error.ModelException.class,
                    () -> plan(Door.LITE, query), query);
            assertTrue(refused.getMessage().contains(" compares Integer with Float")
                    || refused.getMessage().contains(" compares Float with Integer"), refused.getMessage());
        }
    }

    // ---- legend-engine's own tests' door (the relational corpus) --------------------------------------------------

    /** A test plan's run, its body's equality fact left out: each door's code compares by its own edition's equality
     *  function, which the plan names and the host judge implements (P7, reworked in the one-edition program's L3,
     *  2026-12-02) -- legend-pure's {@code equalAsWritten}, legend-engine's {@code equalAsWrittenInPlace}; what is
     *  compared here is what the plan runs. */
    private static String run(String plan) {
        return plan.replaceFirst("\"equality\":\"[^\"]*\"", "\"equality\":\"\"");
    }

    /** A test body as written. */
    private static TypedQuery body(String body) {
        return Compiler.query(CONTEXT, body);
    }

    /** The functions the editions' rows write for these calls: the ties functions ({@code UpstreamTies}), and
     *  legend-engine's max and min of two numbers, its own row over the same calls (the database's CASE inside a store
     *  query, the ties function outside one, where the planner places the call). What a door's typed call is where its
     *  row applied; lite's edition writes none of them. */
    private static final java.util.Set<String> TIES = java.util.Set.of(com.legend.builtin.Pure.Lite.SORT_KEEPING_TIES,
            com.legend.builtin.Pure.Lite.MAX_KEEPING_TIES, com.legend.builtin.Pure.Lite.MIN_AS_A_FOLD,
            com.legend.builtin.Pure.Lite.MIN_AS_A_SORT, com.legend.builtin.Pure.Lite.GREATEST_KEEPING_TIES,
            com.legend.builtin.Pure.Lite.LEAST_KEEPING_TIES, com.legend.builtin.Pure.Lite.MAX_OF_TWO_AS_THE_DATABASE,
            com.legend.builtin.Pure.Lite.MIN_OF_TWO_AS_THE_DATABASE);

    /** The ties functions {@code typed}'s code calls, as typed (B1a, 2026-12-06: what a row's effect is read off, where
     *  until then a statement typed with no row at all, TypedQuery.unchecked, an edition of no one's, was compared). */
    private static List<String> tiesCalledIn(TypedQuery typed) {
        List<String> found = new java.util.ArrayList<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(typed.body());
        while (!todo.isEmpty()) {
            var n = todo.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c && TIES.contains(c.callee().qualifiedName())) {
                found.add(c.callee().qualifiedName());
            }
            n.children().forEach(todo::push);
        }
        return found;
    }

    /** {@code typed}'s test plan with {@code style}'s connection data, as text: the body admitted by its door first
     *  (legend-pure's tests' {@code admittedForPure}, legend-engine's runners' {@code admitted}). Build 4, 2026-12-04: until then the
     *  admit was chosen by the style's edition, which a style no longer carries. */
    private static String planned(TypedQuery typed, com.legend.model.ConnectionData style) {
        return com.legend.testexecutionplan.TestPlanJson.write(com.legend.testdoor.TestExecution.planBody(
                typed.withConnectionData(style), "s::RT", com.legend.testdoor.ExecuteOptions.NONE
                        .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST)));
    }

    @Test
    @DisplayName("legend-engine's own tests' door: a test's own code, which that door stamps as outside any store"
            + " query, keeps upstream's ties, as legend-pure's door does")
    void theCorpussOwnCodeKeepsUpstreamsTies() {
        for (String body : List.of("{|[3.0, 3, 1]->sort();}", "{|[3.0, 3]->max();}", "{|max(3, 3.0);}")) {
            assertEquals(run(planned(UpstreamTestBodies.admittedForPure(body(body)), PureText.ENGINE_CONNECTION_DATA)),
                    run(planned(UpstreamTestBodies.admitted(body(body)), PureText.ENGINE_CONNECTION_DATA)), body);
            // the edition's ties function is the door's typed call, and lite's own code calls none
            assertFalse(tiesCalledIn(UpstreamTestBodies.admitted(body(body))).isEmpty(),
                    body + ": the edition's ties functions apply to the test's own code");
            assertEquals(List.of(), tiesCalledIn(body(body)), body + ": lite's code");
        }
    }

    /** Two properties declared {@code Number}, one over an INTEGER column and one over a FLOAT: their types are the
     *  columns', known only where the query is planned. */
    private static final ModelContext LOOSE = Compiler.compileModel("""
            ###Pure
            Class u::Loose { n: Number[1]; m: Number[1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, I INTEGER, F FLOAT ) )
            ###Mapping
            Mapping u::M ( u::Loose: Relational { ~mainTable [s::DB] T n: T.I, m: T.F } )
            ###Connection
            RelationalDatabaseConnection s::Conn { store: s::DB; type: %s; specification: LocalH2 { };
                auth: DefaultH2; }
            ###Runtime
            Runtime s::RT { mappings: [u::M]; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """.formatted(Databases.PLATFORM.name()));

    /**
     * EVERY COMPARISON THE PRODUCT REFUSES OVER TWO COLUMNS' TYPES IS THE DOOR'S OWN AT A DOOR (the closing batch of
     * the edition program's step 6, 2026-11-27; its design note, 5.2). The product's own rule for a comparison holds
     * more than the comparison: the refusal of two column types that are never equal ({@code lowering.HeldKinds})
     * and the plan of two whole sides. A door's row REPLACES that rule ({@code EditionTable.lowersAs}), so the
     * product's refusal never reaches a compatibility door -- as long as every door has a row for every comparison
     * the refusal reads. Each of them here: refused at lite's own door, planned at each of the three upstream doors.
     * These eight are the comparisons written; {@link #everyFunctionTheProductsRefusalReadsHasARowAtTheDoors} holds
     * the list itself to the doors' rows.
     */
    @Test
    @DisplayName("a comparison lite refuses over two columns' types is planned at every compatibility door")
    void everyComparisonTheProductRefusesOverColumnsIsTheDoorsOwnAtADoor() {
        for (String compared : List.of("$x.n == $x.m", "eq($x.n, $x.m)", "$x.n->in([1.5, 2.5])",
                "[1.5, 2.5]->contains($x.n)", "$x.n < $x.m", "$x.n <= $x.m", "$x.n > $x.m", "$x.n >= $x.m")) {
            String query = "|u::Loose.all()->filter(x|" + compared + ")->project(~[n: x|$x.n])";
            RuntimeException refused = assertThrows(RuntimeException.class, () -> Door.LITE.onItsConnections(Door.LITE.admitted(
                    Compiler.query(LOOSE, query))).executionPlan("s::RT", java.util.Set.of()), query);
            assertTrue(String.valueOf(refused.getMessage()).contains("the types of the columns its two sides read"),
                    query + ": " + refused.getMessage());
            for (Door door : UPSTREAMS) {
                org.junit.jupiter.api.Assertions.assertNotNull(door.onItsConnections(door.admitted(Compiler.query(LOOSE, query)))
                        .executionPlan("s::RT", java.util.Set.of()), door + ": " + query);
            }
        }
    }

    /**
     * EVERY FUNCTION THE PRODUCT'S REFUSAL READS HAS A DOOR'S FUNCTION BESIDE IT (the final review of step 6's closing
     * batch, X2: the test above runs eight written comparisons and never read the product's list, so a function added
     * to it and still lite's own at a door stayed green). The list is the product's own, {@code
     * lowering.HeldKinds.READ}, read here by reflection (a private table of the lowering's, which no product code
     * outside it may read). Each of its functions must be one a door reads its own way ({@code
     * builtin.Comparisons.readByADoor}): the type-checker then calls the door's function for it in a door's code, and
     * the refusal, which reads lite's functions alone, never meets it. Until step 6B's slice 7 (2026-11-28) the same
     * was held by a row in the table both doors asked ({@code UpstreamTies.rule}); the rows are gone, a door's
     * comparison being a function of its own. A function added to the refusal with none beside it fails here.
     */
    @Test
    @DisplayName("every function lite's column-type refusal reads has a door's function beside it")
    void everyFunctionTheProductsRefusalReadsHasADoorsFunctionBesideIt() throws Exception {
        java.lang.reflect.Field read = Class.forName("com.legend.lowering.HeldKinds").getDeclaredField("READ");
        read.setAccessible(true);
        Map<?, ?> functions = (Map<?, ?>) read.get(null);
        assertTrue(functions.size() >= 8, "the refusal reads ==, eq, in, contains and the four orderings at least: "
                + functions.keySet());
        List<String> without = new ArrayList<>();
        for (Object function : functions.keySet()) {
            com.legend.model.FunctionId id = (com.legend.model.FunctionId) function;
            if (!com.legend.builtin.Comparisons.readByADoor(id)
                    || !com.legend.builtin.Comparisons.doors().contains(com.legend.builtin.Comparisons.asWritten(id))) {
                // (that the doors' table names no rule for the function, UpstreamTies.rule, the edge's package-private
                // table: checked by the core's own edge tests since step 9's S11, 2026-11-30,
                // EngineTablePlacementTest.noDoorsTableNamesARuleForAFunctionTheProductsRefusalReads)
                without.add(String.valueOf(function));
            }
        }
        assertEquals(List.of(), without, "a function lite refuses over two columns' types has no door's function"
                + " beside it (or the doors' table names a rule for that function, which the lowering would take in"
                + " place of the function's own): there the product's refusal would run for legend-pure's and"
                + " legend-engine's code");
    }

    @Test
    @DisplayName("a date built to the hour against a date-time: upstream reads the written precision as part of the"
            + " value, lite compares the two by their instant")
    void aDateBuiltToTheHourIsComparedByItsWrittenPrecisionAtTheDoors() {
        // run 2026-11-27 on interpreted and compiled legend-pure and legend-engine's own Java
        // (docs/records/edition-homework/upstream-step6/answers-request-3-2026-11-27.md, group D): against a full
        // date-time false, against a date written to the same hour true
        String full = "|date(2015, 4, 16, 14) == %2015-04-16T14:00:00";
        String sameHour = "|date(2015, 4, 16, 14) == %2015-04-16T14";
        java.util.function.BiFunction<Door, String, Boolean> never = (door, query) -> {
            String text = sql(door, query).toLowerCase(java.util.Locale.ROOT);
            return text.contains("concat('l'") && text.contains("concat('r'");
        };
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            assertTrue(never.apply(door, full), door + ": never equal, both sides read");
            assertTrue(sql(door, sameHour).contains("= '2015-04-16T14'"),
                    door + ": the same where the two are written alike: " + sql(door, sameHour));
            // a date built to the hour against one written to the MINUTE: two written precisions, never equal
            assertTrue(never.apply(door, "|date(2015, 4, 16, 14) == %2015-04-16T14:00"), door + ": two precisions");
            // a date built with a fraction of a second is a FULL date-time, carried as text only for its digits: by
            // the instant, as before (the code audit of the closing batch, B2: read by its carrier it was "never
            // equal" to a literal of its own precision)
            assertFalse(never.apply(door, "|date(2015, 4, 16, 14, 30, 15.5) == %2015-04-16T14:30:15.5"),
                    door + ": a full date-time is compared by its instant");
        }
        // lite's own rule: by the instant (register S399), no mark of never-equal
        assertFalse(never.apply(Door.LITE, full));
    }

    /** A class whose to-many property is mapped through a join to a date-time column; a class milestoned by a
     *  business snapshot date held in a date-time column; and a class whose mapping's primary key is a column that
     *  may be empty (after the model legend-engine was asked these questions over, 2026-11-28:
     *  docs/records/edition-homework/step-6b/slice-7-engine-answers-2026-11-28.md on the research's branch; lite
     *  refuses a key of two columns by name at every door, so the key here is one). */
    private static final ModelContext MAPPED = Compiler.compileModel("""
            ###Pure
            Class m::Person { name: String[1]; events: m::Event[*]; }
            Class m::Event { at: DateTime[1]; }
            Class <<meta::pure::profiles::temporal.businesstemporal>> m::Prod { id: Integer[1]; name: String[1]; }
            Class m::One { k1: Integer[0..1]; label: String[1]; }
            ###Relational
            Database m::DB (
                Table P ( ID INTEGER PRIMARY KEY, NAME VARCHAR(100) )
                Table E ( ID INTEGER PRIMARY KEY, PID INTEGER, AT TIMESTAMP )
                Table PROD ( milestoning( business(BUS_SNAPSHOT_DATE = SNAP) )
                    ID INTEGER PRIMARY KEY, NAME VARCHAR(100), SNAP TIMESTAMP )
                Table TH ( K1 INTEGER, K2 INTEGER, LABEL VARCHAR(100) )
                Join PE ( P.ID = E.PID )
            )
            ###Mapping
            Mapping m::M (
                m::Person: Relational { name: [m::DB]P.NAME, events: [m::DB]@PE }
                m::Event: Relational { at: [m::DB]E.AT }
                m::Prod: Relational { ~mainTable [m::DB]PROD id: [m::DB]PROD.ID, name: [m::DB]PROD.NAME }
                m::One: Relational { ~primaryKey ( [m::DB]TH.K1 ) ~mainTable [m::DB]TH
                    k1: [m::DB]TH.K1, label: [m::DB]TH.LABEL }
            )
            ###Connection
            RelationalDatabaseConnection m::Conn
            {
                store: m::DB;
                type: %s;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime m::RT { mappings: [ m::M ]; connections: [ m::DB: [ c1: m::Conn ] ]; }
            """.formatted(Databases.PLATFORM.name()));

    @Test
    @DisplayName("a membership the store resolver writes out as an EXISTS keeps the equality it is defined by: a date"
            + " built to the hour is never among full date-times at the doors, and is by its instant at lite's")
    void aMembershipOverAMappedColumnKeepsItsDoorsEquality() {
        // slice 7 research, 2026-11-28 (the adversarial audit's first finding): the resolver built the equality of
        // such an EXISTS with lite's function; once a door's comparison is a function of its own, that equality was
        // lite's at every door, and compared the date built to the hour by its instant
        String query = "|m::Person.all()->filter(p | $p.events.at->contains(date(2015, 4, 16, 14)))"
                + "->project([p | $p.name], ['name'])";
        java.util.function.Function<Door, String> sql = door ->
                door.onItsConnections(door.admitted(Compiler.query(MAPPED, query))).plan("m::RT").sql();
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            String text = sql.apply(door).toLowerCase(java.util.Locale.ROOT);
            assertTrue(text.contains("concat('l'") && text.contains("concat('r'"),
                    door + ": never equal, both sides read, inside the membership's sub-query: " + text);
        }
        String lites = sql.apply(Door.LITE).toLowerCase(java.util.Locale.ROOT);
        assertFalse(lites.contains("concat('l'"), "lite's own: by the instant: " + lites);
    }

    @Test
    @DisplayName("tdsContains, which the store resolver writes out as an EXISTS too, keeps the equality it is defined"
            + " by: a date built to the hour is never among full date-times at the doors, and is by its instant at"
            + " lite's")
    void aTdsContainsOverAMappedColumnKeepsItsDoorsEquality() {
        // the same hole in a third place (the research's note of 2026-11-28, item 3): the equality derived from a
        // program's tdsContains was built with lite's function at every door
        String query = "|m::Event.all()->filter(e | $e->tdsContains([e | date(2015, 4, 16, 14)],"
                + " m::Event.all()->project([y | $y.at], ['at'])))->project([e | $e.at], ['at'])";
        java.util.function.Function<Door, String> sql = door ->
                door.onItsConnections(door.admitted(Compiler.query(MAPPED, query))).plan("m::RT").sql();
        for (Door door : List.of(Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            String text = sql.apply(door).toLowerCase(java.util.Locale.ROOT);
            assertTrue(text.contains("concat('l'") && text.contains("concat('r'"),
                    door + ": never equal, both sides read, inside tdsContains' sub-query: " + text);
        }
        String lites = sql.apply(Door.LITE).toLowerCase(java.util.Locale.ROOT);
        assertFalse(lites.contains("concat('l'"), "lite's own: by the instant: " + lites);
    }

    /** {@code query} over {@link #MAPPED}, planned at {@code door}: its statement in lower case. */
    private static String mapped(Door door, String query) {
        return door.onItsConnections(door.admitted(Compiler.query(MAPPED, query))).plan("m::RT").sql()
                .toLowerCase(java.util.Locale.ROOT);
    }

    @Test
    @DisplayName("a milestoning snapshot fetched with a date built to the hour is compared by its instant at every"
            + " door (register S434: until step 6B's slice 7 the compatibility doors answered 'never equal')")
    void aSnapshotFetchedWithADateBuiltToTheHourIsComparedByItsInstantAtEveryDoor() {
        // the store builds this equality for itself, with lite's own function at every door; RUN on the landed base
        // and on the slice, 2026-11-28 (docs/records/edition-homework/step-6b/slice-7-door-shapes-run-2026-11-28.md):
        // the one statement of those asked that moved at a door. legend-engine compares with midnight
        String built = "{|let d = date(2015, 4, 16, 14); m::Prod.all($d)->project([p | $p.name], ['name']);}";
        String literal = "|m::Prod.all(%2015-04-16T14)->project([p | $p.name], ['name'])";
        for (Door door : List.of(Door.LITE, Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            assertFalse(mapped(door, built).contains("concat('l'"), door + ": by the instant: " + mapped(door, built));
            assertTrue(mapped(door, literal).contains("snap = timestamp '2015-04-16t14:00:00'"),
                    door + ": the hour literal is that hour: " + mapped(door, literal));
        }
    }

    @Test
    @DisplayName("an hour literal sought in a store is compared by its instant at every door (legend-engine: midnight)")
    void anHourLiteralSoughtInAStoreIsComparedByItsInstantAtEveryDoor() {
        // listed since 2026-11-27 as to be checked; RUN 2026-11-28, the same on the landed base and on the slice
        for (String query : List.of(
                "|m::Person.all()->filter(p | $p.events.at->contains(%2015-04-16T14))->project([p | $p.name], ['name'])",
                "|m::Person.all()->filter(p | %2015-04-16T14->in($p.events.at))->project([p | $p.name], ['name'])")) {
            for (Door door : List.of(Door.LITE, Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
                assertTrue(mapped(door, query).contains("= timestamp '2015-04-16t14:00:00'"),
                        door + " " + query + ": " + mapped(door, query));
            }
        }
    }

    /** An object reference to the instance of {@code m::One} whose key is 1 (legend-engine's framed text, as its
     *  relational object references are written). */
    private static final String ONES_REFERENCE = "ASOR:MDAxOjAxMDowMDAwMDAwMDEwOlJlbGF0aW9uYWw6MDAwMDAwMDAwNDptOjpNOjAwMDAwMDAwMDU6bV9PbmU6MDAwMDAwMDAwNTptX09uZTowMDAwMDAwMjI3OnsiX3R5cGUiOiJSZWxhdGlvbmFsRGF0YWJhc2VDb25uZWN0aW9uIiwiYXV0aGVudGljYXRpb25TdHJhdGVneSI6eyJfdHlwZSI6ImgyRGVmYXVsdCJ9LCJkYXRhc291cmNlU3BlY2lmaWNhdGlvbiI6eyJfdHlwZSI6ImgyTG9jYWwifSwiZWxlbWVudCI6IiIsInBvc3RQcm9jZXNzb3JXaXRoUGFyYW1ldGVyIjpbXSwicG9zdFByb2Nlc3NvcnMiOltdLCJ0aW1lWm9uZSI6IkdNVCIsInR5cGUiOiJIMiJ9OjAwMDAwMDAwMTE6eyJwayRfMCI6MX0=";

    @Test
    @DisplayName("objectReferenceIn keeps a row whose key is empty under !, and answers as a value, the same at"
            + " every door")
    void aKeyMembershipKeepsARowWhoseKeyIsEmptyAtEveryDoor() {
        // read in lite's code as a shape slice 7 might move at legend-engine's door; RUN 2026-11-28 on the landed
        // base and on the slice: one statement at every door, before and after. legend-engine keeps the row too
        // (its answers' C2); kept as a value it answers false for every row, its own defect (C3), which lite does not
        // share
        String negated = "|m::One.all()->filter(t | !$t->objectReferenceIn('" + ONES_REFERENCE + "'))"
                + "->project([t | $t.label], ['label'])";
        String asAValue = "|m::One.all()->project([t | $t.label, t | $t->objectReferenceIn('" + ONES_REFERENCE
                + "')], ['label', 'isIn'])";
        for (Door door : List.of(Door.LITE, Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            assertTrue(mapped(door, negated).contains("where not coalesce(t0.k1 in (1), false)"),
                    door + ": " + mapped(door, negated));
            assertTrue(mapped(door, asAValue).contains("coalesce(t0.k1 in (1), false) as isin"),
                    door + ": " + mapped(door, asAValue));
        }
    }

    @Test
    @DisplayName("the equality a membership is defined by is its own function's: lite's for lite's, a door's for a"
            + " door's, and no answer for a function that is no membership")
    void theEqualityAMembershipIsDefinedByIsItsOwnFunctions() {
        var comparisons = com.legend.builtin.Comparisons.class;
        com.legend.model.FunctionId lites = com.legend.model.FunctionId.of(Pure.EQUAL__ANY_MANY__ANY_MANY);
        com.legend.model.FunctionId written = com.legend.model.FunctionId.of(Pure.EQUAL_AS_WRITTEN__ANY_MANY__ANY_MANY);
        com.legend.model.FunctionId inPlace =
                com.legend.model.FunctionId.of(Pure.EQUAL_AS_WRITTEN_IN_PLACE__ANY_MANY__ANY_MANY);
        // every membership the store resolver writes out as an EXISTS: contains, in, tdsContains, relation::in (the
        // last has no shape lite plans through that code today, so it is held here: the second audit's H-B)
        for (List<com.legend.model.FunctionId> family : List.of(com.legend.builtin.Comparisons.CONTAINS,
                com.legend.builtin.Comparisons.IN, com.legend.builtin.Comparisons.TDS_CONTAINS,
                com.legend.builtin.Comparisons.IN_RELATION)) {
            for (com.legend.model.FunctionId member : family) {
                com.legend.model.FunctionId own = com.legend.builtin.Comparisons.lites(member);
                com.legend.model.FunctionId expected = own.equals(member) ? lites
                        : member.equals(com.legend.builtin.Comparisons.asWrittenInPlace(own))
                                && !member.equals(com.legend.builtin.Comparisons.asWritten(own)) ? inPlace : written;
                assertEquals(expected, com.legend.builtin.Comparisons.equalityOf(member), member.qualified());
            }
        }
        assertEquals(lites, com.legend.builtin.Comparisons.equalityOf(Pure.AT_STRING_CONTAINS.get(0)));
        assertThrows(IllegalStateException.class,
                () -> com.legend.builtin.Comparisons.equalityOf(Pure.AT_COLLECTION_SIZE.get(0)), comparisons.getName());
    }

    // ---- the rows add nothing where no two number types meet ------------------------------------------------------

    /** {@code query}'s SQL with the door's connection data, typed in lite's edition, which has no row: the same door's
     *  plan with no row at all, for a query of one number type (B1a, 2026-12-06: until then typed with no check,
     *  TypedQuery.unchecked, an edition of no one's, deleted; build 4, 2026-12-04: until then a style with the product's
     *  edition in the door's place, withNoRow). */
    private static String sqlWithNoRow(Door door, String query) {
        return door.onItsConnections(Compiler.query(CONTEXT, query)).plan("s::RT").sql();
    }

    /** {@code query}'s SQL at {@code door}: admitted by the door, planned on its connection data. */
    private static String sql(Door door, String query) {
        return door.onItsConnections(door.admitted(Compiler.query(CONTEXT, query))).plan("s::RT").sql();
    }

    /** Calls of the rows' functions where no two number types meet: a list of one number type, a sort of texts, a
     *  sort by a key and by a comparator, an extreme of whole numbers or of texts. */
    private static final List<String> ONE_TYPE = List.of(
            "|[3, 1, 2]->sort()",
            "|[2.5, 1.5]->sort()",
            "|['b', 'a', 'c']->sort()",
            "|['b', 'a', 'c']->sort({x, y | $y->compare($x)})",
            "|['bb', 'a', 'ccc']->sort(x | $x->length(), {x, y | $x->compare($y)})",
            "|[3, 1, 2]->max()",
            "|[3, 1, 2]->min()",
            "|[2.5, 1.5]->max()",
            "|max(1, 2)",
            "|min(1.5, 2.5)",
            "|[3, 1, 2]->greatest()",
            "|[3, 1, 2]->least()",
            "|['b', 'a']->greatest()");

    @Test
    @DisplayName("a list of one number type and a sort of non-numbers are the same SQL, byte for byte, with the rows"
            + " and without them")
    void theRowsAddNothingWhereNoTwoNumberTypesMeet() {
        for (Door door : UPSTREAMS) {
            for (String query : ONE_TYPE) {
                assertEquals(sqlWithNoRow(door, query), sql(door, query),
                        door + " " + query);
            }
        }
    }

    @Test
    @DisplayName("the same calls are one SQL text at lite's door, legend-pure's and legend-engine's")
    void oneTextAtTheThreeDoors() {
        for (String query : ONE_TYPE) {
            String lites = sql(Door.LITE, query);
            for (Door door : UPSTREAMS) {
                assertEquals(lites, sql(door, query), door + " " + query);
            }
        }
    }

    // ---- inside a store query, and on any database ----------------------------------------------------------------

    /** A mixed extreme over a row's two columns, printed (a mixed extreme is returned, compared or printed: a
     *  product limit at every door, so a column of one is not planned). */
    private static final String IN_A_STORE = "|#>{s::DB.T}#->extend(~m: r | [$r.F->toOne(), $r.I->toOne()]->max()"
            + "->toString())->select(~[m])->from(s::RT)";

    @Test
    @DisplayName("the rows answer inside a store query too: legend-engine's door reads them before the stamp, and"
            + " the three compatibility doors write one statement")
    void theRowsAnswerInsideAStoreQuery() {
        for (Door door : UPSTREAMS) {
            // the row applied: the door's typed call is the edition's ties function (B1a, 2026-12-06: until then read
            // off a statement typed with no row at all, an edition of no one's)
            assertFalse(tiesCalledIn(door.admitted(Compiler.query(CONTEXT, IN_A_STORE))).isEmpty(),
                    door + ": the row applies to a store query's call");
        }
        assertEquals(List.of(), tiesCalledIn(Compiler.query(CONTEXT, IN_A_STORE)), "lite's code");
        assertEquals(sql(Door.LEGEND_PURE, IN_A_STORE),
                sql(Door.LEGEND_ENGINE, IN_A_STORE));
        assertEquals(sql(Door.LEGEND_PURE, IN_A_STORE),
                sql(Door.LEGEND_ENGINE_PCT, IN_A_STORE));
    }

    /** {@code max} and {@code min} of an Integer column and a Float column inside a store query (the user,
     *  2026-11-27: "great to match engine but only if not too complex and costly"): legend-engine writes the
     *  database's own CASE over the two there, so the answer is a Float whichever wins -- (3, 3.0) answers 3.0 and
     *  {@code min} of (2, 2.5) answers 2.0, RUN on legend-engine 2026-11-26 (answers.md rows S9b and K5). Lite's
     *  door for legend-engine's API writes the database's GREATEST or LEAST over the Integer converted and the Float;
     *  outside a store query, and at the two doors that do not tell inside from outside, the winner keeps its type. */
    @Test
    @DisplayName("max and min of an Integer and a Float column at legend-engine's API door: a Float, the database's"
            + " type for the two")
    void anIntegerAndAFloatColumnsExtremeIsAFloatAtLegendEnginesApi() {
        String max = "|#>{s::DB.T}#->extend(~m: r | max($r.I->toOne(), $r.F->toOne()))->select(~[m])->from(s::RT)";
        String min = "|#>{s::DB.T}#->extend(~m: r | min($r.F->toOne(), $r.I->toOne()))->select(~[m])->from(s::RT)";
        // legend-engine's own CASE (max: when l < r then r else l; min: when r < l then r else l), the Integer converted
        String engines = sql(Door.LEGEND_ENGINE, max);
        assertTrue(engines.contains("CASE WHEN CAST(t0.I AS DOUBLE) < t0.F THEN t0.F ELSE CAST(t0.I AS DOUBLE) END"),
                engines);
        String least = sql(Door.LEGEND_ENGINE, min);
        assertTrue(least.contains("CASE WHEN CAST(t0.I AS DOUBLE) < t0.F THEN CAST(t0.I AS DOUBLE) ELSE t0.F END"),
                least);
        // legend-engine's PCT door sends a case to the database whole, so the extreme is inside a store query there
        // too and writes legend-engine's CASE (the one-edition program's L4, 2026-12-03: legend-engine's rows are
        // placed by the program's shape, and the PCT door's programs are all inside one; until then that door told no
        // inside from outside and the winner kept its type, a move toward legend-engine's own PCT answer)
        String pcts = sql(Door.LEGEND_ENGINE_PCT, max);
        assertTrue(pcts.contains("CASE WHEN CAST(t0.I AS DOUBLE) < t0.F THEN t0.F ELSE CAST(t0.I AS DOUBLE) END"), pcts);
        // legend-pure's has no such rule: the winner keeps its type there, as before, and a column of such a value is
        // the product's limit it was (measured 2026-11-27)
        RuntimeException limit = assertThrows(RuntimeException.class,
                () -> sql(Door.LEGEND_PURE, max));
        assertTrue(String.valueOf(limit.getMessage()).contains("a tagged value reached the renderer"),
                Door.LEGEND_PURE + ": " + limit.getMessage());
        // two written values keep the winner's type, outside any store query (ARGUMENTS holds the answer) and inside
        // one (run on legend-engine's H2 2026-11-27: max(3, 3.0) there is 3): never this rule's statement
        for (String written : List.of("|max(3, 3.0)",
                "|#>{s::DB.T}#->extend(~m: r | max(3, 3.0)->toString())->select(~[m])->from(s::RT)")) {
            assertFalse(sql(Door.LEGEND_ENGINE, written).contains("CASE WHEN CAST(3 AS DOUBLE) < 3.0"),
                    written);
        }
        // two columns of one type: the call's own rule, no conversion
        assertFalse(sql(Door.LEGEND_ENGINE, "|#>{s::DB.T}#->extend(~m: r | max($r.I->toOne(), $r.ID->toOne()))->select(~[m])->from(s::RT)")
                .contains("AS DOUBLE)"));
    }

    @Test
    @DisplayName("an equality one side of which may be empty: lite and legend-pure answer false there; legend-engine"
            + " as it does, by where the comparison runs")
    void anEmptySideIsAnsweredAsEachAudienceAnswersIt() {
        // run 2026-11-27 (docs/records/edition-homework/upstream-step6/answers-request-3-2026-11-27.md): inside its
        // store query legend-engine writes a plain '=' for a column against a value (no value where the column is
        // empty), and outside any store query its own Java answers false, as Pure does
        // (the guard is one COALESCE, spelled in the database's case)
        java.util.function.BiFunction<Door, String, Boolean> guarded =
                (door, query) -> sql(door, query).toUpperCase(java.util.Locale.ROOT).contains("COALESCE(");
        String inside = "|#>{s::DB.T}#->extend(~e: r | $r.I == 1)->select(~[e])->from(s::RT)";
        String outside = "|[1, 2]->filter(x | $x > 5)->first() == 1";
        assertTrue(guarded.apply(Door.LITE, inside), "lite, a column's value");
        assertTrue(guarded.apply(Door.LEGEND_PURE, inside), "legend-pure, the same");
        assertFalse(guarded.apply(Door.LEGEND_ENGINE, inside),
                "legend-engine inside a store query: the database's own answer");
        assertTrue(guarded.apply(Door.LEGEND_ENGINE, outside),
                "legend-engine outside any store query: false, as its own Java answers");
        // a filter is a positive condition at every door: as written
        String filtered = "|#>{s::DB.T}#->filter(r | $r.I == 1)->select(~[ID])->from(s::RT)";
        for (Door door : List.of(Door.LITE, Door.LEGEND_PURE, Door.LEGEND_ENGINE)) {
            assertFalse(guarded.apply(door, filtered), door + ": a filter's condition");
        }
    }

    @Test
    @DisplayName("on a database where legend-engine's own functions are not yet checked, these rows are answered,"
            + " never refused: the answer is lite's own SQL, the same on every database")
    void theRowsAreNeverRefusedByDatabase() {
        ModelContext unchecked = Compiler.compileModel(EngineTablePlacementTest.UNCHECKED);
        for (String query : List.of("|[3.0, 3, 1]->sort()", "|[3.0, 3]->max()", "|max(3, 3.0)",
                "|" + EngineTablePlacementTest.TABLE + "->extend(~m: r | [2.5, $r.ID->toOne()]->max()->toString())"
                        + "->from(t::RT)")) {
            TypedQuery admitted = com.legend.edge.EngineComparisons.asTheDatabases(Compiler.query(unchecked, query));
            // planned in the door's style: a refusal would be raised here, while the statement is planned; and the
            // row applied, the door's typed call is the edition's ties function (B1a, 2026-12-06: until then read off a
            // statement typed with no row at all, an edition of no one's)
            admitted.withConnectionData(PureText.ENGINE_CONNECTION_DATA).plan("t::RT");
            assertFalse(tiesCalledIn(admitted).isEmpty(), query);
        }
    }
}
