// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.testexecutionplan.TestCensus;
import com.legend.compat.RawLedger;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.Execution;
import com.legend.testdoor.TestExecution;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.exec.Sessions;
import com.legend.exec.StatementOrigin;
import com.legend.executionplan.ExecutionPlan;
import com.legend.result.Batch;
import com.legend.result.ResultSink;
import com.legend.compat.RawSqlBoundary;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE BODY ROUTER (the test-is-the-product plan's M5): a body of a moved class is planned whole and runs on the program
 * road, each on a fresh database -- its outcome and message, its verdicts and census, its answer. Until 2026-11-06 each
 * body ran on the walk too and every boundary was compared (the raw-SQL ledger, the statement-origin census, the effects
 * census, the database left); the walk is deleted. A shape no class admits is pinned as such and refused by name.
 */
class BodyRouterParityTest {

    private static final String RT = StorelessRuntime.RUNTIME;
    /** Whether the programs run under backwards-compatibility rules: an engine-text appeal and a rendered text's ruled
     *  comparison after a failed text are compatibility mode's alone (the user, 2026-11-05: after a verdict the harness
     *  may only explain), so the tests of them run their programs, on both roads, under those rules. */
    private static final ThreadLocal<Boolean> COMPAT = ThreadLocal.withInitial(() -> Boolean.FALSE);

    private interface Body {
        void run() throws Exception;
    }

    /** The door whose parts an engine-text program runs with: legend-pure's, for the corpus's harness -- its style in the
     *  tests' harness's dialects and the SQL-text arm (the one-edition program's L8, 2026-12-02: the arm is installed by
     *  the doors' one definition, no longer a facet of HarnessText.HARNESS_CONNECTION). */
    private static final com.legend.compat.HarnessDoor UPSTREAMS = com.legend.compat.HarnessDoor.PURE;

    /** Whether {@code body} runs in the edge's style: under the compatibility rules, or binding legend-engine's result
     *  envelope, which only the edge plans (a plan handle too until build 3 of the one-edition program, 2026-12-04: no
     *  body binds one since, each refused by name, register S427). */
    private static boolean edgeStyle(String body) {
        return COMPAT.get() || body.contains("meta::legend::executeLegendQuery(");
    }

    /** The judge {@code body} runs under for the asked {@code mode}: in the edge's style the host's alone (rule 4 of the
     *  compatibility program's rules of record; A4 of the compatibility program, stage A ratified by the user
     *  2026-11-19: until A4 the asked judge on both roads), the asked one in the product's. */
    private static com.legend.testplan.PlanningOptions.JudgeMode judgeFor(String body,
            com.legend.testplan.PlanningOptions.JudgeMode mode) {
        return edgeStyle(body) ? com.legend.testplan.PlanningOptions.JudgeMode.HOST : mode;
    }

    private static void inCompatibilityMode(Body body) throws Exception {
        COMPAT.set(Boolean.TRUE);
        try {
            body.run();
        } finally {
            COMPAT.remove();
        }
    }
    private static final String EXEC = "meta::relational::metamodel::execute::executeInDb(";

    /** Every database the platform runs in-process that a test's connection can name (Pure's
     *  {@code DatabaseType}): each body runs both ways on each. */
    static List<TestBackend> backends() {
        List<String> named = Compiler.compileModel(TestBackends.platform().withStorelessRuntime(""))
                .findEnum("meta::relational::runtime::DatabaseType").orElseThrow().values();
        return TestBackends.inProcess().stream().filter(b -> named.contains(b.type().name())).toList();
    }

    private static String connection(TestBackend backend) {
        return "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + ");\n";
    }

    private static String effect(String sql) {
        return EXEC + "'" + sql + "', $c, 0, 1000);\n";
    }

    @ParameterizedTest
    @MethodSource("backends")
    void effectsThenALiteral(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + effect("create table p1(i int)")
                + effect("insert into p1 values (1)") + "true;}", "select i from p1");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void anEffectLastAnswersNoValue(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + effect("create table p2(i int)") + "}",
                "select count(*) from p2");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void aPrintLastAnswersNoValue(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + effect("create table p3(i int)") + "print('x', 1);}",
                "select count(*) from p3");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void theConnectionLastAnswersNoValue(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + effect("create table p4(i int)") + "$c;}",
                "select count(*) from p4");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void literalsBeforeAndLetsFoldedIntoAnEffect(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + "let t = 'p5';\n'x';\n"
                + EXEC + "'create table ' + $t + '(i int)', $c, 0, 1000);\n'done';}", "select count(*) from p5");
    }

    /** M10c item 13: a RAW READ bound by a let no later statement reads -- the corpus's setup `let dataInTable =
     *  executeInDb('select ...', $connection)` -- is spliced into no reader on the walk and ridden by the door: nothing
     *  sent on either road, the body an effect program. The walk's, by name: a dead computed value (its reduction could
     *  raise at another turn), a raw read a later lambda's parameter of the same name shadows after an effect (the
     *  walk's LetPlanner stages it), a raw read that IS read (T8). */
    @ParameterizedTest
    @MethodSource("backends")
    void anUnreadLetInAnEffectProgram(TestBackend backend) throws Exception {
        String rawRead = connection(backend) + effect("create table p9(i int)") + "let dead = " + EXEC
                + "'select * from p9', $c, 0, 1000);\n" + effect("insert into p9 values (9)") + "true;}";
        ModelContext ctx = Compiler.compileModel(model(backend, false));
        // the let is unread, so it is the statement it binds (the user's ruling, 2026-11-02): the read runs at its turn
        assertEquals(BodyClass.EFFECT_PROGRAM, BodyClass.of(unreadAsStatements(typed(ctx, rawRead)), RT), rawRead);
        assertParity(backend, rawRead, "select i from p9");
        for (String stays : List.of(
                connection(backend) + effect("create table p8(i int)") + "let dead = 'abc'->toUpper();\n"
                        + effect("insert into p8 values (8)") + "true;}",
                connection(backend) + "let dead = " + EXEC + "'select 1', $c, 0, 1000);\n"
                        + effect("create table p10(i int)") + "let other = [1, 2]->map(dead | $dead + 1);\ntrue;}")) {
            assertNull(BodyClass.of(unreadAsStatements(typed(ctx, stays)), RT), "the walk's: " + stays);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void twoSegments(TestBackend backend) throws Exception {
        assertParity(backend, connection(backend) + effect("create table p6(i int)") + "'between';\n"
                + effect("insert into p6 values (6)") + "true;}", "select i from p6");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void aScriptFailingAtItsSecondStatement(TestBackend backend) throws Exception {
        // a database that names the failing statement applied the first (the ledger records it); one that rolls the
        // script back as a unit applied nothing: the walk's rule, and its message, on both roads
        assertParity(backend, connection(backend) + effect("create table p7(i int)")
                + effect("insert into no_such_table values (1)") + "true;}", "select count(*) from p7");
    }

    @ParameterizedTest
    @MethodSource("backends")
    void queryPrograms(TestBackend backend) throws Exception {
        for (String body : List.of("{| true;}", "{| let x = 1; $x + 1;}", "{| 'abc'->toUpper();}",
                "{| [1, 2, 3]->map(x|$x * 2);}", "{| print('x', 1); 1;}",
                "{| #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 1);}",
                "{| let n = 1; #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > $n)->select(~b);}",
                // the walk's answer contract, held by the router (§9, D30, D46): a required root of no row, a
                // to-one reader of two
                "{| #TDS\n  x:Integer\n  1\n#->filter(r|$r.x > 5)->map(r|$r.x)->toOneMany();}",
                "{| #TDS\na,b\n1,x\n2,y\n#->toOne();}")) {
            assertParity(backend, body, "select 1");
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void assertPrograms(TestBackend backend) throws Exception {
        for (String body : List.of(
                "{| assertEquals(2, 1 + 1);}",
                "{| assertEquals(3, 1 + 1);}",
                "{| assertNotEquals(3, 1 + 1); 'after';}",
                "{| let n = 2; assertEquals(['a', 'b'], ['b', 'a']->sort()); assertEquals($n, 1 + 1);}",
                "{| assertSize([1, 2, 3], 3); assertEmpty([]); assertNotEmpty([1]); assert(1 < 2);"
                        + " assertFalse(1 > 2); true;}",
                "{| assertSameElements([1, 2], [2, 1]); assertContains([1, 2], 2);"
                        + " assertEqWithinTolerance(1.0, 1.05, 0.1);}",
                "{| assertJsonStringsEqual('{\"a\":1}', '{\"a\": 1}');}",
                // a class test by a type reference (M9c: a class reference is a value the class rule admits, as the
                // resolver reads it; the host checks plan the type's name)
                "{| assertInstanceOf(1, Integer); assertInstanceOf('a', String);}",
                "{| assertEquals(#TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 1),"
                        + " #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 1));}",
                "{| assertEquals(1, #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 1)->size());}",
                "{| assertEq(1, 1); assertEq('a', 'a');}",
                // a side the database refuses: the assert reported failed, the data error the body's
                "{| assertEquals(1, 'abc'->parseInteger());}")) {
            assertParity(backend, body, "select 1");
        }
        // asserts, then a query answered: the program road's where the query program's own rule answers the last
        // statement (BodyClass.answersAsTheLastStatement, 2026-11-04, readmitted 2026-11-05)
        String assertsThenAQuery = "{| assertEquals(2, 1 + 1); #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 1);}";
        ModelContext ctx = Compiler.compileModel(model(backend, false));
        assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, assertsThenAQuery), RT, true));
        assertParity(backend, assertsThenAQuery, "select 1");
    }

    /** The cases M6's audit asked for (S4): an assert after a failing one, a let between asserts, the class test,
     *  the TDS equivalence, the rendered text, and a planned raise from a side's planning. */
    @ParameterizedTest
    @MethodSource("backends")
    void assertProgramsTheAuditAsked(TestBackend backend) throws Exception {
        for (String body : List.of(
                // an assert after a failing one: planned, never reached
                "{| assertEquals(3, 1 + 1); assertEquals(2, 1 + 1);}",
                // a let between asserts; a statement that sends nothing last
                "{| assertEquals(1, 1); let x = 2; assertEquals($x, 2); 'done';}",
                "{| assertTdsEquivalent(#TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 0),"
                        + " #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 0), 0.1);}",
                // a side whose planning raises (a computed bound the lowering refuses by name): the body refused at
                // planning, nothing run (the user's ruling of 2026-11-21, "D": until then raised at its turn, after the
                // assert before it ran; REFUSED_AT_PLANNING)
                "{| assertEquals(1, 1); assertEquals(#TDS\na\n1\n2\n#->filter(r|$r.a > 1),"
                        + " #TDS\na\n1\n2\n#->limit('1'->parseInteger()));}",
                // the M8a audit's E: a type identity decided with no side (held, failed with its message), the TDS
                // equivalence with a time delta, the forAll-contains subset (held, refuted), a sorted rendered text
                "{| assertIs(Integer, Integer); assertIs(type(1), Integer);}",
                "{| assertIs(Integer, String);}",
                "{| assertTdsEquivalent(#TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 0),"
                        + " #TDS\na,b\n1,x\n2,y\n#->filter(r|$r.a > 0), 0.1, 1.0);}",
                "{| assert([1, 2]->forAll(e|[1, 2, 3]->contains($e)));}",
                "{| assertFalse([1, 4]->forAll(e|[1, 2]->contains($e)));}")) {
            assertParity(backend, body, "select 1");
        }
        // the rendered text: one side a grid's text, legend-pure's and the compatibility edge's alone (the product
        // refuses a relation's text by name: phase D's D1.3, 2026-11-15), so under the compatibility rules (the CSV
        // form, toCSV, is the relational tests' own function, absent from this model: the corpora measure it)
        for (String body : List.of(
                "{| assertEquals('a,b\\n1,x\\n2,y\\n', #TDS\na,b\n1,x\n2,y\n#->toString());}",
                "{| assertEquals('a,b\\n1,x\\n2,y\\n', #TDS\na,b\n2,y\n1,x\n#->sort(~a->ascending())->toString());}")) {
            inCompatibilityMode(() -> assertParity(backend, body, "select 1"));
        }
    }

    /** The keyed-class pairs (X5: a keyed class compares by its key properties alone; M8a: the key trees, and the
     *  classes a polymorphic key slot's value may carry as its own, are read when the arm is planned): a same-class
     *  pair, a keyless abstract slot holding keyed subclass values (judged by the own class's keys), the multiset
     *  form, the negated form, and a failing pair with the walk's own message. */
    @ParameterizedTest
    @MethodSource("backends")
    void keyedClassPrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(backend.withStorelessRuntime(KEYED));
        // the outcome pinned ABSOLUTELY beside the parity on the platform backend (the M8a audit's S1): both roads
        // run the same judgment, so a key restriction that stopped applying would fail both alike and parity alone
        // would not see it -- the first body holds ONLY through the restriction (two construction sites, two
        // identities); another backend may refuse the construction itself (H2: no list encoding), the same on both
        // roads, so there the parity alone is asserted
        boolean platform = backend.type() == TestBackends.platform().type();
        for (var c : List.of(
                Map.entry("{| assertEquals(^x::Lit(value=1), ^x::Lit(value=1));}", "ok"),
                Map.entry("{| assertEquals(^x::Call(name='f', args=[^x::Lit(value=1), ^x::Lit(value=2)]),"
                        + " ^x::Call(name='f', args=[^x::Lit(value=1), ^x::Lit(value=2)]));}", "ok"),
                Map.entry("{| assertEquals(^x::Call(name='f', args=[^x::Lit(value=1)]),"
                        + " ^x::Call(name='f', args=[^x::Lit(value=2)]));}", "AssertFailed:"),
                Map.entry("{| assertSameElements([^x::Lit(value=1), ^x::Lit(value=2)],"
                        + " [^x::Lit(value=2), ^x::Lit(value=1)]);}", "ok"),
                Map.entry("{| assertNotEquals(^x::Lit(value=1), ^x::Lit(value=2));}", "ok"),
                // the same let-bound instance: decided with no side
                Map.entry("{| let f = ^x::Lit(value=1); assertIs($f, $f);}", "ok"))) {
            Run moved = assertParity(backend, ctx, RT, c.getKey(), "select 1", List.of(),
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST);
            if (platform) {
                assertTrue(moved.outcome.startsWith(c.getValue()), c.getKey() + " -> " + moved.outcome);
            }
        }
        for (String body : List.of(
                // a class wire against the type's accepted classes: itself, its supertype's subtree, a sibling. Today
                // BOTH roads fail the first two ("expected ... to be an instance of Lit, actual: LinkedHashMap": a
                // constructed instance's wire judged by the pure rule, not its classifier) where Pure holds them -- a
                // pre-existing divergence posted as a register question (the plan's §9 "M8a" (f)), parity alone here
                "{| assertInstanceOf(^x::Lit(value=1), x::Lit);}",
                "{| assertInstanceOf(^x::Lit(value=1), x::Node);}",
                "{| assertInstanceOf(^x::Lit(value=1), x::Call);}",
                // a slot declared Any (the prelude's List.values, the universe arm of the planned key trees): today
                // both roads wall on the list's representation (toRepresentation of a list is not modeled), so the
                // arm has no passing witness here -- the corpora's Pair and List stamps measure it
                "{| assertEquals(list([^x::Lit(value=1), 'x']), list([^x::Lit(value=1), 'x']));}",
                "{| assertEquals(list([pair(1, 2), 'x']), list([pair(1, 2), 'x']));}",
                // assertEq over class values: eq's identity rule walls loudly on both roads, with one text
                "{| assertEq(^x::Lit(value=1), ^x::Lit(value=1));}")) {
            assertParity(backend, ctx, RT, body, "select 1", List.of());
        }
    }

    /** Keyed classes: a keyless abstract node, a literal keyed by its value, a call keyed by its name and its
     *  arguments -- a slot declared the keyless node, so an argument is judged by its own class's keys. */
    private static final String KEYED = """
            ###Pure
            Class x::Node { }
            Class x::Lit extends x::Node { <<equality.Key>> value: Integer[1]; }
            Class x::Call extends x::Node { <<equality.Key>> name: String[1]; <<equality.Key>> args: x::Node[*]; }
            """;

    /** A model of a class, a temporal class and a function, for the shapes the query-program rule keeps on the walk
     *  (classified only: none runs). */
    private static final String CLASSES = """
            ###Pure
            Class my::P { name: String[1]; age: Integer[0..1]; }
            Class <<meta::pure::profiles::temporal.businesstemporal>> my::T { name: String[1]; }
            """;

    @Test
    void theQueryShapesTheRuleKeepsOnTheWalk() {
        TestBackend backend = TestBackends.platform();
        ModelContext ctx = Compiler.compileModel(backend.withStorelessRuntime(CLASSES));
        for (String body : List.of(
                // an object answered (M5f's audit B2): a graph on the product's road
                "{| my::P.all();}",
                // a value through a user class's chain (B1): kept 2026-11-03 -- the corpus's
                // otherwiseTestQualifierPropertyConstantExpression, which the store resolver refuses on the program road
                "{| my::P.all()->map(p|$p.name);}",
                // a to-one reader through a let (B4)
                "{| let t = #TDS\na\n1\n2\n#->toOne(); $t;}")) {
            assertNull(BodyClass.of(typed(ctx, body), RT), body);
        }
        // MOVED 2026-11-03 (the core program: core's tests of these shapes -- executeInDb's let-bound grids,
        // InstanceIdentityTest's constructed instances -- run on the program road with the walk closed and pass under
        // both judges): the product's statement answers each
        for (String body : List.of(
                // a relation let before the last (S3): folded into its reader, as the product folds a query's let
                "{| let t = #TDS\na\n1\n2\n#; $t->filter(r|$r.a > 1);}",
                // an object built and answered (MV6's ids)
                "{| ^my::P(name='x');}",
                // a value statement before the last (B3): a CHECK, run for what it raises, its rows dropped, as the
                // walk runs it (MOVED 2026-11-06, the user: "do all including last row" -- an unread let's value is one)
                "{| 'abc'->toUpper(); 'end';}",
                // a temporal class read as the answer (S2, MOVED 2026-11-06 with the stress lanes' service queries):
                // the product's own statement, the exists-join form a frame's query plans
                "{| my::T.all(%2020-01-01)->project(~[n:t|$t.name]);}")) {
            assertEquals(BodyClass.QUERY_PROGRAM, BodyClass.of(typed(ctx, body), RT), body);
        }
    }

    @Test
    void theShapesTheRuleKeepsOnTheWalk() {
        TestBackend backend = TestBackends.platform();
        String c = connection(backend);
        // a computed value (the M5 audit's S3): the product's lowering would answer it
        assertWalked(backend, c + "'abc'->toUpper();\n" + effect("create table w1(i int)") + "true;}", false);
        // print of an effect (S4): its argument holds a test kind
        assertWalked(backend, c + effect("create table w2(i int)") + "print(" + EXEC
                + "'insert into w2 values (1)', $c, 0, 1000), 1);\ntrue;}", false);
        // MOVED 2026-11-04 (the core program): a runtime that declares test data (B1) -- the test door seeds it as the
        // walk does, once per session (TestKinds.seed)
        assertEquals(BodyClass.EFFECT_PROGRAM, BodyClass.of(typed(Compiler.compileModel(model(backend, true)),
                c + effect("insert into seed_t values (9)") + "true;}"), RT));
        // a computed effect argument (T9, M9) -- MOVED 2026-11-04 (the core program; the user's ruling: a SQL text
        // built at run time is a text hole, which lite does not have): an effect program the test door refuses by name
        assertEquals(BodyClass.EFFECT_PROGRAM, BodyClass.of(typed(Compiler.compileModel(model(backend, false)),
                c + EXEC + "'create table w3(i int)'->toUpper(), $c, 0, 1000);\ntrue;}"), RT));
        // MOVED 2026-11-03 (the core program): an executeInDb result read, a raw grid (T8, M9), is the product's keyed
        // result (ExecuteInDbProbeCountTest, ProductStatementsTest on the program road)
        assertEquals(BodyClass.QUERY_PROGRAM, BodyClass.of(typed(Compiler.compileModel(model(backend, false)),
                c + "let r = " + EXEC + "'select 1', $c, 0, 1000);\n$r;}"), RT));
    }

    private static void assertWalked(TestBackend backend, String body, boolean seeded) {
        ModelContext ctx = Compiler.compileModel(model(backend, seeded));
        assertNull(BodyClass.of(typed(ctx, body), RT), body);
    }

    /** A side lite cannot plan REFUSES THE BODY AT PLANNING, whether or not the run would reach it (the user's ruling
     *  of 2026-11-21, "D"; until then a planned raise at its assert's turn, R14, M6's audit S1): nothing runs, the
     *  assert before it reports nothing, the body fails with the refusal itself, under every judge (the BE audit's
     *  findings 1 and 8, 2026-11-21: the database judge's root stayed open, an unrelated IllegalStateException in the
     *  refusal's place, and this test ran the host judge alone). */
    @ParameterizedTest
    @MethodSource("backends")
    void aSideLiteCannotPlanRefusesTheBodyAtPlanning(TestBackend backend) throws Exception {
        String body = "{| assertEquals(1, 1); assertEquals(#TDS\na\n1\n2\n#->filter(r|$r.a > 1),"
                + " #TDS\na\n1\n2\n#->limit('1'->parseInteger()));}";
        ModelContext ctx = Compiler.compileModel(model(backend, false));
        for (PlanningOptions.JudgeMode mode : PlanningOptions.JudgeMode.values()) {
            assertRefusedAtPlanning(run(backend, ctx, RT, body, "select 1", List.of(), mode),
                    "NotImplementedException: dynamic slicing bounds", mode.toString());
        }
    }

    /** A store, a mapping and a runtime with NO test data on {@code backend} (a seeded runtime is left on the walk):
     *  the frames' model, plus a seeded runtime over the same store for the frame-runtime case. The table is the
     *  harness's to create. */
    private static String frameModel(TestBackend backend) {
        return """
                Class x::Firm { name: String[1]; tagged(s: String[1]) { $this.name + $s }: String[1]; }
                Class <<meta::pure::profiles::temporal.businesstemporal>> x::TFirm { name: String[1]; }
                Class x::Key { <<equality.Key>> k: String[1]; v: Integer[1]; }
                // a user-written assert helper (toPostgresModel's assertConversion: lets, then an assert over class
                // values): the walk inlines the call and adjudicates its reduced root; M10c item 4 plans the same
                function x::assertSame(expected: x::Key[1], actual: x::Key[1]): Boolean[1]
                { let a = $actual; assertEquals($expected, $a); }
                function x::firms(): meta::pure::tds::TabularDataSet[1] { x::Firm.all()->project([f|$f.name], ['name']) }
                // the corpus's testRuntime(): a Runtime built in a helper, naming the store element (M10c item 7)
                function x::testRuntime(): meta::core::runtime::Runtime[1]
                { ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore(element = x::DB,
                    connection = ^meta::external::store::relational::runtime::TestDatabaseConnection(
                      type = meta::relational::runtime::DatabaseType.%s))) }
                function x::testRuntimeFor(db: meta::relational::metamodel::Database[1]): meta::core::runtime::Runtime[1]
                { ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore(element = $db,
                    connection = ^meta::external::store::relational::runtime::TestDatabaseConnection(
                      type = meta::relational::runtime::DatabaseType.%s))) }
                // the corpus's setupTestData (modelJoin): the connection picked by the runtime's qualified property, the
                // CSVs spelled as DDL and rows by the seed form, each statement sent through a map over executeInDb --
                // a helper the resolver's statement inliner unfolds into the body (M10c item 7c)
                function x::setupData(csvs: String[*], db: meta::relational::metamodel::Database[1],
                    runtime: meta::core::runtime::Runtime[1]): Boolean[1]
                { let connection = $runtime.connectionByElement($db)->cast(
                    @meta::external::store::relational::runtime::TestDatabaseConnection);
                  let sqls = $csvs->joinStrings('\\n-\\n')->meta::alloy::service::execution::setUpDataSQLs($db);
                  $sqls->map(sql | meta::relational::metamodel::execute::executeInDb($sql, $connection));
                  true; }
                // the same helper ending in the map: unfolded, the map is the body's last statement (its answer)
                function x::seedOnly(csvs: String[*], db: meta::relational::metamodel::Database[1],
                    runtime: meta::core::runtime::Runtime[1]): Any[*]
                { let connection = $runtime.connectionByElement($db)->cast(
                    @meta::external::store::relational::runtime::TestDatabaseConnection);
                  let sqls = $csvs->joinStrings('\\n-\\n')->meta::alloy::service::execution::setUpDataSQLs($db);
                  $sqls->map(sql | meta::relational::metamodel::execute::executeInDb($sql, $connection)); }
                function x::aFirm(): x::Firm[1] { ^x::Firm(name='Cyl') }
                function x::oneExec(): Integer[1] { meta::pure::router::execute(|x::Firm.all()->project([f|$f.name],
                    ['name']), x::M, x::RT.runtimeValue, [])->size() }
                function x::execHelper(): meta::pure::mapping::Result<Any|*>[1] { meta::pure::router::execute(
                    |x::Firm.all()->project([f|$f.name], ['name']), x::M, x::RT.runtimeValue, []) }
                // the engine test library's engine-text asserts, in their own packages (the arms detect them by FQN
                // and splice the envelope's SQL read; the bodies here spell what the library's do: M10b's witnesses)
                function meta::relational::mapping::sqlRemoveFormatting(r: meta::pure::mapping::Result<Any|*>[1]): String[1]
                { $r.activities->at(0)->cast(@meta::relational::mapping::RelationalActivity).sql->toOne() }
                function meta::relational::functions::asserts::assertSameSQL(expected: String[1], actual: String[1]): Boolean[1]
                { assertEquals($expected, $actual) }
                function meta::relational::functions::asserts::assertSameSQL(expected: String[1],
                    r: meta::pure::mapping::Result<Any|*>[1]): Boolean[1]
                { assertEquals($expected, meta::relational::mapping::sqlRemoveFormatting($r)) }
                function meta::relational::functions::asserts::assertSameSQL(expected: String[1],
                    r: meta::relational::functions::sqlstring::SQLResult[1]): Boolean[1]
                { assertEquals($expected, meta::relational::mapping::sqlRemoveFormatting(
                    $r->cast(@meta::pure::mapping::Result<Any|*>))) }
                // the engine's body (h2Extension.pure): the H2 version read through executeInDb -- a raw grid the
                // program road never runs (the arm plans the texts from the arguments); the database planner's static
                // scan reads the arguments (M10c). Two spellings: the Result-actual (the splice of the frame's SQL) and
                // the corpus's String-actual (a plan text, a rendered SQL)
                function meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible(legacy: String[1],
                    upgraded: String[1], r: meta::pure::mapping::Result<Any|*>[1]): Boolean[1]
                { let h2Versions = meta::relational::functions::sqlQueryToString::h2::getH2Versions();
                  assertEquals(1, $h2Versions->size(), 'More than one H2 version found asserting test outputs');
                  if($h2Versions->toOne()->eq('1.4.200'),
                    | assertEquals($legacy, meta::relational::mapping::sqlRemoveFormatting($r)),
                    | assertEquals($upgraded, meta::relational::mapping::sqlRemoveFormatting($r))); }
                function meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible(legacy: String[1],
                    upgraded: String[1], actual: String[1]): Boolean[1]
                { let h2Versions = meta::relational::functions::sqlQueryToString::h2::getH2Versions();
                  assertEquals(1, $h2Versions->size(), 'More than one H2 version found asserting test outputs');
                  if($h2Versions->toOne()->eq('1.4.200'),
                    | assertEquals($legacy, $actual),
                    | assertEquals($upgraded, $actual)); }
                function meta::relational::functions::sqlQueryToString::h2::getH2Versions(): Any[*]
                { let conn = ^meta::external::store::relational::runtime::TestDatabaseConnection(
                    type=meta::relational::runtime::DatabaseType.H2);
                  let results = meta::relational::metamodel::execute::executeInDb('SELECT H2VERSION();', $conn);
                  $results.rows.values; }
                ###Relational
                Database x::DB (
                  Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32))
                  Table TFIRM ( milestoning( business(BUS_FROM=from_z, BUS_THRU=thru_z) )
                    ID INTEGER PRIMARY KEY, NAME VARCHAR(32), from_z DATE, thru_z DATE)
                )
                ###Mapping
                Mapping x::M (
                  *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME }
                  *x::TFirm: Relational { ~mainTable [x::DB] TFIRM name: [x::DB] TFIRM.NAME }
                )
                ###Connection
                RelationalDatabaseConnection x::Conn
                {
                    store: x::DB;
                    type: %s;
                    specification: LocalH2 { };
                    auth: DefaultH2;
                }
                RelationalDatabaseConnection x::ConnSeeded
                {
                    store: x::DB;
                    type: %s;
                    specification: LocalH2 { testDataSetupSqls: ['insert into FIRM values (9, \\'Seed\\')']; };
                    auth: DefaultH2;
                }
                ###Runtime
                Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
                Runtime x::RTSeeded { mappings: [x::M]; connections: [ x::DB: [ env: x::ConnSeeded ] ]; }
                """.formatted(backend.type().name(), backend.type().name(), backend.type().name(),
                        backend.type().name());
    }

    private static final List<String> FIRM_ROWS = List.of(
            "create table FIRM (ID integer primary key, NAME varchar(32))",
            "insert into FIRM values (1, 'Acme'), (2, 'Bolt')",
            "create table TFIRM (ID integer primary key, NAME varchar(32), from_z date, thru_z date)",
            "insert into TFIRM values (1, 'Old', date '2000-01-01', date '2010-01-01'),"
                    + " (2, 'New', date '2010-01-01', date '9999-12-31')");
    /** A frame over a business-temporal class (M9d): its eager run is the product's lowering of the temporal read. */
    private static final String EXECUTE_TEMPORAL = "meta::pure::router::execute(|x::TFirm.all(%2020-06-01)"
            + "->project([t|$t.name], ['name'])->sort('name'), x::M, x::RT.runtimeValue, [])";
    private static final String EXECUTE = "meta::pure::router::execute(|x::Firm.all()->project([f|$f.name], ['name'])"
            + "->sort('name'), x::M, x::RT.runtimeValue, [])";
    /** A class-rooted frame (the M9a audit's S2): the eager run is the product's lowering of an object read. */
    private static final String EXECUTE_CLASS = "meta::pure::router::execute(|x::Firm.all(), x::M, x::RT.runtimeValue,"
            + " [])";

    /**
     * THE SAME BODY PLANNED TWICE IS THE SAME PLAN, byte for byte (G10, the C checkpoint's follow-up, 2026-11-12):
     * planning makes no value of its own. Until then an inline execute's activity comment under the database judge's
     * batch was a UUID minted at planning ({@code ActivityComments}), so each planning of the body wrote another plan.
     * Under every judge: the host's, the database's and the agreement's.
     */
    @ParameterizedTest
    @MethodSource("backends")
    void aBodyPlannedTwiceIsTheSamePlan(TestBackend backend) {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (PlanningOptions.JudgeMode mode : PlanningOptions.JudgeMode.values()) {
            for (String body : List.of(
                    "{| assertSize(" + EXECUTE + ".activities, 1);}",
                    "{| let r = " + EXECUTE + "; assert($r.activities->at(0)->cast(@meta::relational::mapping::"
                            + "RelationalActivity).comment->toOne()->length() == 36);}",
                    "{| let r = " + EXECUTE + "; assertSize($r.values.rows, 2);}",
                    // two executions (the execution id as upstream, 2026-11-12): their stamps in the plan, no id
                    "{| let a = " + EXECUTE + "; let b = " + EXECUTE + "; assert($a.activities->at(0)" + COMMENT
                            + " != $b.activities->at(0)" + COMMENT + ");}",
                    "{| assert(" + EXECUTE + ".activities->at(0)" + COMMENT + " != " + EXECUTE
                            + ".activities->at(0)" + COMMENT + ");}")) {
                ExecuteOptions options = ExecuteOptions.NONE.withJudgeMode(mode);
                String first = com.legend.testexecutionplan.TestPlanJson.write(
                        TestExecution.planBody(typed(ctx, body), "x::RT", options));
                String second = com.legend.testexecutionplan.TestPlanJson.write(
                        TestExecution.planBody(typed(ctx, body), "x::RT", options));
                assertEquals(first, second, backend + " " + mode + ": " + body);
            }
        }
    }

    /**
     * THE PR1 RE-REVIEW'S B9 (2026-11-16, a risk the reviewer could not verify): a frame let's ROWS and its ACTIVITY read
     * by the asserts after it, now that frames do not run at their let -- the rows by a side of its own (a grid read, the
     * root the fused row cannot carry) and the activity by a fused root. Under every judge the body ends as the host
     * judge's run ends, its verdicts told alike.
     */
    @ParameterizedTest
    @MethodSource("backends")
    void aFramesRowsAndActivityReadAfterItsLetAgreeUnderEveryJudge(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String body = "{| let r = " + EXECUTE + "; assertSize($r.values.rows, 2); assert($r.activities->at(0)"
                // the product road's comment is the run's id itself (D1.4; legend-engine's comment around it, the edge's)
                + COMMENT + "->length() == 36);}";
        Run host = run(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", host.outcome(), backend + " HOST: " + host.verdicts());
        for (PlanningOptions.JudgeMode mode : PlanningOptions.JudgeMode.values()) {
            Run r = run(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS, mode);
            assertEquals(host.outcome(), r.outcome(), backend + " " + mode);
            assertEquals(host.verdicts(), r.verdicts(), backend + " " + mode + ": the verdicts told");
        }
    }

    /** An activity's comment, read by the body: its execution's trace comment. */
    private static final String COMMENT = "->cast(@meta::relational::mapping::RelationalActivity).comment->toOne()";

    /** Every execution id an answer holds, in order (an activity's comment is the run's id itself on the product road;
     *  legend-engine's comment around it, the edge's: D1.4, 2026-11-15). */
    private static List<String> traceIds(String answer) {
        List<String> out = new ArrayList<>();
        java.util.regex.Matcher m = java.util.regex.Pattern.compile(
                "([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})").matcher(answer);
        while (m.find()) {
            out.add(m.group(1));
        }
        return out;
    }

    /**
     * ONE EXECUTION ID PER RUN (the user's ruling of 2026-11-12, the simple execution id): every stamp a body's plan reads
     * -- each frame let's, each inline execute's -- binds the run's one id, its door's, as a product query's do; a second
     * run of the same plan has a new id, and the plan itself is byte for byte the same (no id is in it). Under every
     * judge: the host's, the database's and the agreement's.
     */
    @ParameterizedTest
    @MethodSource("backends")
    void aRunsExecutesShareItsId_aSecondRunHasAnotherAndTheSamePlan(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (PlanningOptions.JudgeMode mode : PlanningOptions.JudgeMode.values()) {
            for (String body : List.of(
                    "{| let a = " + EXECUTE + "; let b = " + EXECUTE + "; assert($a.activities->at(0)" + COMMENT
                            + " == $b.activities->at(0)" + COMMENT + ");}",
                    "{| assert(" + EXECUTE + ".activities->at(0)" + COMMENT + " == " + EXECUTE + ".activities->at(0)"
                            + COMMENT + ");}")) {
                Run r = run(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS, mode);
                assertEquals("ok", r.outcome(), backend + " " + mode + ": " + body);
                assertEquals(1, r.verdicts().size(), backend + " " + mode + ": " + body + " -> " + r.verdicts());
                assertTrue(r.verdicts().get(0).contains(" true "), backend + " " + mode + ": two executes, one run, one"
                        + " id: " + body + " -> " + r.verdicts());
            }
            // the ids themselves: the run's one, in each execute's comment; another in a second run of the same plan
            String answer = "{| let a = " + EXECUTE + "; let b = " + EXECUTE + "; $a.activities->at(0)" + COMMENT
                    + " + '|' + $b.activities->at(0)" + COMMENT + ";}";
            List<String> first = traceIds(run(backend, ctx, "x::RT", answer, "select count(*) from FIRM", FIRM_ROWS,
                    mode).answer());
            List<String> second = traceIds(run(backend, ctx, "x::RT", answer, "select count(*) from FIRM", FIRM_ROWS,
                    mode).answer());
            assertEquals(2, first.size(), mode + ": " + first);
            assertEquals(1, new java.util.HashSet<>(first).size(), mode + ": two executes, one run, one id: " + first);
            assertEquals(2, second.size(), mode + ": " + second);
            assertEquals(1, new java.util.HashSet<>(second).size(), mode + ": " + second);
            assertTrue(!first.get(0).equals(second.get(0)), mode + ": the same plan run again, a new id: " + first
                    + " / " + second);
            ExecuteOptions options = ExecuteOptions.NONE.withJudgeMode(mode);
            assertEquals(com.legend.testexecutionplan.TestPlanJson.write(TestExecution.planBody(typed(ctx, answer),
                    "x::RT", options)), com.legend.testexecutionplan.TestPlanJson.write(TestExecution.planBody(
                    typed(ctx, answer), "x::RT", options)), mode + ": the same plan, byte for byte");
        }
    }

    /** The frame programs (M9a): {@code let r = execute(...)} read by the asserts after it -- the corpus's idiom --
     *  run both ways: every statement (the frame's eager run under LET, the asserts' sides), the census, the verdicts,
     *  the answer. */
    @ParameterizedTest
    @MethodSource("backends")
    void framePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (String body : List.of(
                // one frame, one assert over its rows
                "{| let r = " + EXECUTE + "; assertEquals(['Acme', 'Bolt'], $r.values.rows.values);}",
                // a frame read by two asserts, a value let reading it between them, a literal last
                "{| let r = " + EXECUTE + "; assertSize($r.values.rows, 2); let n = $r.values.rows->size();"
                        + " assertEquals(2, $n); true;}",
                // two frames, each read
                "{| let r = " + EXECUTE + "; let s = " + EXECUTE + "; assertEquals($r.values.rows->size(),"
                        + " $s.values.rows->size());}",
                // an assert before the frame, then the frame, then an assert that fails
                "{| assertEquals(1, 1); let r = " + EXECUTE + "; assertEquals(['Acme'], $r.values.rows.values);}",
                // the frame's rows filtered in the side
                "{| let r = " + EXECUTE + "; assertEquals(['Bolt'], $r.values->filter(x|$x.name == 'Bolt').rows"
                        + ".values);}",
                // M9b: an alias of the frame, the same frame under another name
                "{| let r = " + EXECUTE + "; let v = $r.values->at(0); assertSize($v.rows, 2);"
                        + " assertEquals(['Acme', 'Bolt'], $v.rows.values);}",
                // M9b: an inline execute read where it stands (the product's lazy splice)
                "{| assertSize(" + EXECUTE + ".values.rows, 2);}",
                // M9b: a database effect between the frame's let and its reader (the eager run before the effect, the
                // side after it)
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); let r = "
                        + EXECUTE + "; assertSize($r.values.rows, 2); " + EXEC
                        + "'insert into FIRM values (3, \\'Cyl\\')', $c, 0, 1000); assertSize($r.values.rows, 3);}",
                // the M9a audit's S2: a class-rooted frame (the eager run an object read; its values the objects)
                "{| let r = " + EXECUTE_CLASS + "; assertSize($r.values, 2); assertEquals(['Acme', 'Bolt'],"
                        + " $r.values.name->sort());}",
                // the M9a audit's S4: a frame read only through a value let; a failing first assert, then a reader
                "{| let r = " + EXECUTE + "; let n = $r.values.rows->size(); assertEquals(2, $n);}",
                "{| let r = " + EXECUTE + "; assertEquals(['Acme'], $r.values.rows.values); assertSize($r.values.rows,"
                        + " 2);}",
                // the M9b audit's F3: a frame's query through a plain helper (inlined on both roads; the rule's reach
                // into the helper finds no kind planned another way)
                "{| let r = meta::pure::router::execute(|x::firms(), x::M, x::RT.runtimeValue, []);"
                        + " assertSize($r.values.rows, 2);}",
                // F3: an alias of an alias; an alias read by a value let
                "{| let r = " + EXECUTE + "; let v = $r.values->at(0); let w = $v->toOne(); let n = $w.rows->size();"
                        + " assertEquals(2, $n); assertSize($w.rows, 2);}",
                // F3: an effect before the frame's let (the effect's script closed before the eager run)
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); " + EXEC
                        + "'insert into FIRM values (3, \\'Cyl\\')', $c, 0, 1000); let r = " + EXECUTE
                        + "; assertSize($r.values.rows, 3);}",
                // F3: a print of a frame read between the asserts (inert on both roads)
                "{| let r = " + EXECUTE + "; assertSize($r.values.rows, 2); print($r.values.rows->size());"
                        + " assertSize($r.values.rows, 2);}",
                // the M9c audit's F7: a helper-wrapped execute bound by a let is a VALUE let both roads splice lazily
                // (the walk's standing divergence from upstream, which runs it at the let: recorded in the plan's §9)
                "{| let r = x::execHelper(); assertSize($r.values.rows, 2);}",
                "{| let r = " + EXECUTE + "; assertEquals($r.values.rows->size(), x::execHelper().values.rows"
                        + "->size());}",
                // the M9c audit's F8: the side kinds admitted since M9c -- an object literal's property, a temporal
                // class's extent, the activity comment through a tainted value let
                "{| let r = " + EXECUTE + "; assertEquals('Cyl', ^x::Firm(name='Cyl').name);"
                        + " assertSize($r.values.rows, 2);}",
                "{| let r = " + EXECUTE + "; assertEquals(1, x::TFirm.all(%2020-06-01)->from(x::M, x::RT)->size());"
                        + " assertSize($r.values.rows, 2);}",
                "{| let r = " + EXECUTE + "; let cm = $r.activities->at(0)->cast(@meta::relational::mapping::"
                        + "RelationalActivity).comment->toOne(); assert($cm->length() == 36);}",
                // M9d: a frame over a business-temporal class, read by the asserts
                "{| let r = " + EXECUTE_TEMPORAL + "; assertSize($r.values.rows, 1); assertEquals(['New'],"
                        + " $r.values.rows.values);}",
                // (M9d's plan-handle idiom, `let p = executionPlan(...)` and its plan's SQL read from the handle's rows,
                // went with the plan handles' rows: build 3 of the one-edition program, 2026-12-04, the user's "Okay we
                // can delete the second PlanGen"; refused by name since, register S427)
                // M9d: the corpus's value-let idiom over an inline execute (`let tds = execute(...).values->toOne()`)
                "{| let tds = " + EXECUTE + ".values->toOne(); assertEquals(2, $tds.rows->size());"
                        + " assertSameElements(['Acme', 'Bolt'], $tds.rows->map(r|$r.get('name')->toString()));}",
                // M9c: the frame's activities read -- the run's SQL (a planning-time render on both roads), through the
                // corpus's filter-and-cast idiom, through a value let, and inline
                "{| let r = " + EXECUTE + "; assertSize($r.activities, 1); assert($r.activities->at(0)->cast("
                        + "@meta::relational::mapping::RelationalActivity).sql->toOne()->startsWith('select'));}",
                "{| let r = " + EXECUTE + "; assertEquals(1, $r.activities->filter(a|$a->instanceOf("
                        + "meta::relational::mapping::RelationalActivity))->cast(@meta::relational::mapping::"
                        + "RelationalActivity).sql->size());}",
                "{| let r = " + EXECUTE + "; let a = $r.activities; assertSize($a, 1); let s = $r.activities->at(0)"
                        + "->cast(@meta::relational::mapping::RelationalActivity).sql->toOne();"
                        + " assert($s->startsWith('select'));}",
                "{| assertSize(" + EXECUTE + ".activities, 1);}",
                // the M9a audit's S3: the frame's own runtime argument declares test data the body's runtime does not:
                // neither road seeds it (the seeds are a from()'s; the frame's run reads the table as it stands)
                "{| let r = meta::pure::router::execute(|x::Firm.all()->project([f|$f.name], ['name']), x::M,"
                        + " x::RTSeeded.runtimeValue, []); assertSize($r.values.rows, 2);}")) {
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS);
        }
        // MOVED 2026-11-04 (the core program): a body whose own runtime declares test data is a frame program -- the
        // test door seeds the runtime's data as the walk does (TestKinds.seed; JudgesOnPlansTest,
        // ServiceTestProvisionKeyTest, CreateClassTest on the program road with the walk closed)
        assertEquals(BodyClass.FRAME_PROGRAM, BodyClass.of(typed(ctx, "{| let r = " + EXECUTE
                + "; assertSize($r.values.rows, 2);}"), "x::RTSeeded", true));
    }

    /** The frame shapes M9 leaves on the walk, each by name: the eager inline execute, an effect let, a frame reading
     *  a frame, a kind planned another way inside a helper, a computed effect, an effect last. */
    @Test
    void theFrameShapesTheRuleKeepsOnTheWalk() {
        TestBackend backend = TestBackends.platform();
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        // MOVED 2026-11-03 (the core program: ExecuteFrameTest's frames read by their last statement, on the program
        // road with the walk closed): a frame with no assert after it is a frame program answering its last statement
        assertEquals(BodyClass.FRAME_PROGRAM, BodyClass.of(typed(ctx, "{| let r = " + EXECUTE
                + "; $r.values.rows->size();}"), "x::RT", true));
        // MOVED 2026-11-06 (the walk deletion): size(execute(...)) -- the test door runs the execute where it stands as a
        // check step and the splice folds its size to the Result envelope's 1
        assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, "{| assertEquals(1, " + EXECUTE
                + "->size());}"), "x::RT", true));
        // ... and through a helper an assert calls (the test door scans the statement inlined, as the program plans it)
        assertEquals(BodyClass.FRAME_PROGRAM, BodyClass.of(typed(ctx, "{| let r = " + EXECUTE
                + "; assertEquals(1, x::oneExec()); assertSize($r.values.rows, 2);}"), "x::RT", true));
        // ... bound by a let (F3), its run at the let's turn
        assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, "{| let n = " + EXECUTE
                + "->size(); assertEquals(1, $n);}"), "x::RT", true));
        // ... and through a value let (its run at the let's turn)
        assertEquals(BodyClass.FRAME_PROGRAM, BodyClass.of(typed(ctx, "{| let r = " + EXECUTE
                + "; let n = x::oneExec(); assertEquals(1, $n); assertSize($r.values.rows, 2);}"), "x::RT", true));
        for (String body : List.of(
                // an effect let (its value a raw grid)
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); let x = " + EXEC
                        + "'insert into FIRM values (3, \\'Cyl\\')', $c, 0, 1000); let r = " + EXECUTE
                        + "; assertSize($r.values.rows, 3);}",
                // $r.values->at(k>0) over a relation frame: the walk raises it at the let (the M9a audit's S1), so
                // the rule names the shape and leaves it
                "{| let r = " + EXECUTE + "; let v = $r.values->at(1); assertSize($v.rows, 2);}",
                // the M9a audit's N1: a frame's query reading an earlier frame by name (the walk's run chain is
                // resolved with no splice, so the walk raises at the let where the program road would splice it)
                "{| let r = " + EXECUTE + "; let s = meta::pure::router::execute(|x::Firm.all()->filter(f|$f.name"
                        + " != $r.values.rows->size()->toString())->project([f|$f.name], ['name']), x::M,"
                        + " x::RT.runtimeValue, []); assertSize($s.values.rows, 2);}",
                // the M9b audit's F2: the same read through a value let tainted by the frame, and by an inline
                // execute
                "{| let r = " + EXECUTE + "; let n = $r.values.rows->size(); let s = meta::pure::router::execute("
                        + "|x::Firm.all()->filter(f|$f.name != $n->toString())->project([f|$f.name], ['name']), x::M,"
                        + " x::RT.runtimeValue, []); assertSize($s.values.rows, 2);}",
                "{| let n = " + EXECUTE + ".values.rows->size(); let s = meta::pure::router::execute("
                        + "|x::Firm.all()->filter(f|$f.name != $n->toString())->project([f|$f.name], ['name']), x::M,"
                        + " x::RT.runtimeValue, []); assertSize($s.values.rows, 2);}",
                // F2, through an alias and a let of a tainted let
                "{| let r = " + EXECUTE + "; let v = $r.values->at(0); let n = $v.rows->size(); let m = $n + 0;"
                        + " let s = meta::pure::router::execute(|x::Firm.all()->filter(f|$f.name != $m->toString())"
                        + "->project([f|$f.name], ['name']), x::M, x::RT.runtimeValue, []);"
                        + " assertSize($s.values.rows, 2);}",
                // the M9b audit's F1: a kind planned another way, or an execute, inside a helper the frame's query or
                // an assert calls (the rule's reach into the helper is blind to no callee: one memo per predicate)
                "{| let r = meta::pure::router::execute(|x::aFirm(), x::M, x::RT.runtimeValue, []);"
                        + " assertSize($r.values, 1);}",
                // the M9c audit's F2: a store write inside a side runs where its side is planned, inside the walk's
                // transaction; a body it reaches stays on the walk
                "{| let r = " + EXECUTE + "; assertEquals(2, #>{x::DB.FIRM}#->filter(f|$f.ID <= 2)"
                        + "->write(#>{x::DB.FIRM}#)); assertSize($r.values.rows, 2);}",
                "{| assertEquals(2, #>{x::DB.FIRM}#->filter(f|$f.ID <= 2)->write(#>{x::DB.FIRM}#)); assertEquals(1, 2);}",
                // F3: an effect whose String argument reads a frame (not a literal), and an effect as the last
                // statement
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); let r = "
                        + EXECUTE + "; " + EXEC + "'insert into FIRM values (3, \\'' + $r.values.rows->size()"
                        + "->toString() + '\\')', $c, 0, 1000); assertSize($r.values.rows, 3);}",
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); let r = "
                        + EXECUTE + "; assertSize($r.values.rows, 2); " + EXEC
                        + "'insert into FIRM values (3, \\'Cyl\\')', $c, 0, 1000);}")) {
            assertNull(BodyClass.of(typed(ctx, body), "x::RT", true), body);
        }
    }

    /** M7: the assert programs under the DATABASE judge -- each assert's verdict statement deferred, the segment's
     *  fused statement composed at planning and run as one step at the segment's last assert, the rows judged by the
     *  batch's own root loop -- run both ways: the statements (the fused statement under BODY, a split-rung wrapper
     *  under FALLBACK), the verdict census, the verdicts, the answer. */
    @ParameterizedTest
    @MethodSource("backends")
    void assertProgramsUnderTheDatabaseJudge(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(model(backend, false));
        for (String body : List.of(
                // the M8b audit's should-fix 2: a FAILING negated family (the statement's constant message) and the
                // builder-folded polarities that fail (the statement's own expected/actual text), so the
                // double-negation regression class has a witness on every in-process backend
                "{| assertNotEquals(2, 1 + 1);}",
                "{| assertEmpty([1]);}",
                "{| assertFalse(1 < 2);}",
                "{| assertEquals(2, 1 + 1);}",
                "{| assertEquals(3, 1 + 1);}",
                "{| assertNotEquals(3, 1 + 1); 'after';}",
                "{| let n = 2; assertEquals(['a', 'b'], ['b', 'a']->sort()); assertEquals($n, 1 + 1);}",
                "{| assertSize([1, 2, 3], 3); assertEmpty([]); assertNotEmpty([1]); assert(1 < 2);"
                        + " assertFalse(1 > 2); true;}",
                "{| assertSameElements([1, 2], [2, 1]); assertContains([1, 2], 2);"
                        + " assertEqWithinTolerance(1.0, 1.05, 0.1);}",
                // an assert after a failing one: planned, judged after the first failure raised -- never
                "{| assertEquals(3, 1 + 1); assertEquals(2, 1 + 1);}",
                "{| assertEquals(1, 1); let x = 2; assertEquals($x, 2); 'done';}")) {
            assertParity(backend, ctx, RT, body, "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
        }
        // a relation's toString against a literal: a string equality the database judges (not the rendered form the
        // host reads: that is toCSV's, pinned walked below) -- legend-pure's text, the edge's alone (D1.3, 2026-11-15)
        inCompatibilityMode(() -> assertParity(backend, ctx, RT, "{| assertEquals('a\n1\n', #TDS\na\n1\n#->toString());}",
                "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.DATABASE));
    }

    /** M7: the assert shapes whose DATABASE arm reads a side on the host at the assert's turn ({@code assertEq} over
     *  a class-kind side; since M10c item 2 a grid pair whose declared schemas differ -- in a width, a column's name
     *  or a column's declared kind -- which the host grid owner judges from the grids where the SQL form compares the
     *  row canons alone): the class admits the body and the database planner leaves it on the walk by its static
     *  gate, before any side is read; the grid owner's verdicts pinned. */
    @ParameterizedTest
    @MethodSource("backends")
    void theAssertShapesTheDatabasePlannerLeavesOnTheWalk(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        // MOVED 2026-11-04 (the core program): assertEq over two KEYLESS instances is the database's identity canon
        // (AssertVerdicts.keylessInstances; InstanceIdentityTest#eqIdentity under the database judge alone)
        for (String body : List.of(
                // equal cells under another column name: the names decide (false)
                "{| assertEquals(#TDS\na\n1\n#, #TDS\nb\n1\n#);}",
                // two empty grids of different widths: the widths decide (false)
                "{| assertEquals(#TDS\na\n1\n#->filter(r|$r.a > 5), #TDS\na,b\n1,x\n#->filter(r|$r.a > 5));}",
                // a Float-declared expected against an Integer-declared actual: the expected's kinds type both
                "{| assertEquals(#TDS\na\n1.5\n#, #TDS\na\n1\n#);}")) {
            assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, body), "x::RT", true), body);
            Run routed = run(backend, ctx, "x::RT", body, "select 1", List.of(),
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
            // MOVED 2026-11-04 (the core program): the database planner plans these grid pairs -- names or widths
            // that differ decide false at planning, kinds that differ are spelled in the expected's
            assertMoved(backend, body, routed, 1, "the router moved the body: " + body + " -> " + routed.outcome);
            if (body.contains("#TDS")) {
                assertTrue(routed.outcome.startsWith("AssertFailed"), "the grid owner's verdict: " + body + " -> "
                        + routed.outcome);
            }
        }
    }

    /** M10c item 2: the GRID PAIR (two relation-typed sides) and the RENDERED TEXT (a toCSV render of a grid against
     *  its golden) under the DATABASE judge are rows of the fused statement -- the grid pair {@code VerdictSql.gridPair}
     *  over the two planned grids (a row multiset unless the actual side is sorted: the host grid owner's own rule),
     *  the rendered text the golden brought to rows -- so the database planner admits a body whose grids' schemas are
     *  declared at planning; the outcomes pinned absolutely, the same on both roads. */
    @ParameterizedTest
    @MethodSource("backends")
    void gridPairsAndRenderedTextsUnderTheDatabaseJudge(TestBackend backend) throws Exception {
        inCompatibilityMode(() -> gridPairsAndRenderedTextsUnderTheDatabaseJudgeBody(backend));
    }

    private void gridPairsAndRenderedTextsUnderTheDatabaseJudgeBody(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String grid = "#TDS\na,b\n1,x\n2,y\n#";
        String csv = "->meta::relational::tests::csv::toCSV()";
        for (var c : List.of(
                java.util.Map.entry("{| assertEquals(" + grid + "->filter(r|$r.a > 1), " + grid
                        + "->filter(r|$r.a > 1));}", "ok"),
                java.util.Map.entry("{| assertEquals(" + grid + "->filter(r|$r.a > 1), " + grid
                        + "->filter(r|$r.a > 0));}", "AssertFailed"),
                java.util.Map.entry("{| assertNotEquals(" + grid + "->filter(r|$r.a > 1), " + grid
                        + "->filter(r|$r.a > 0));}", "ok"),
                // a defined order on both sides, two literal grids in different orders: in order an AssertFailed (B3 step 4's review, M4, 2026-11-24),
                // as a multiset of rows a pass (M5)
                java.util.Map.entry("{| assertEquals(#TDS\na,b\n2,y\n1,x\n#, " + grid + ");}", "AssertFailed"),
                java.util.Map.entry("{| assertSameElements(#TDS\na,b\n2,y\n1,x\n#, " + grid + ");}", "ok"),
                // the actual side sorted: the rows compared in order
                java.util.Map.entry("{| assertEquals(#TDS\na,b\n2,y\n1,x\n#, " + grid + "->sort(asc('a')));}",
                        "AssertFailed"),
                // the rendered text against its golden, equal and not
                java.util.Map.entry("{| assertEquals('a\n1\n', #TDS\na\n1\n#" + csv + ");}", "ok"),
                java.util.Map.entry("{| assertEquals('a\n2\n', #TDS\na\n1\n#" + csv + ");}", "AssertFailed"),
                // a frame's grid rendered
                java.util.Map.entry("{| let r = " + EXECUTE + "; assertEquals('name\nAcme\nBolt\n',"
                        + " $r.values->toOne()" + csv + ");}", "ok"),
                // the rendered text under assertSameElements: two Strings, compared as the two one-element lists they
                // are, as legend-pure compares them (B3 step 2b, 2026-11-24: the compatibility rules' rendered-text
                // multiset of lines, S131's, deleted with the run hook's renderedTexts -- an unordered printed table is an
                // explicit assertSameElements of its lines at the door, compat.UpstreamPrints)
                java.util.Map.entry("{| assertSameElements('a\n2\n1\n', #TDS\na\n1\n2\n#" + csv + ");}",
                        "AssertFailed"))) {
            Run moved = assertParity(backend, ctx, "x::RT", c.getKey(), "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
            assertTrue(moved.outcome.startsWith(c.getValue()), c.getKey() + " -> " + moved.outcome);
        }
    }


    /** A {@code data:} source's rows as a relation of the frame model's runtime: two elements. */
    private static final String DATA_SOURCE = "sourceUrl('data:application/json,[{\"ID\":1},{\"ID\":2}]')"
            + "->extend(~[ID: r|cast(get($r.data, 'ID'), @meta::pure::metamodel::type::Integer)])->select(~[ID])"
            + "->from(x::RT)";

    /**
     * A test body reading a {@code data:} source (B2a and its audit, 2026-11-11; the JSON pass, the same day: the payload
     * is its statement's own, bound or inline, so no load, no session table and no release), under both judges, on every
     * in-process backend: an engine-text appeal held before it is still decided (recognised at the corpus's door since
     * the one-seam program's build 1, its golden a fixed text since the one-edition program's build 3); a failing body
     * fails as its assert says; and a system-routed body reads its payload on the process's catalog, its plan holding no
     * load of a payload's.
     */
    @ParameterizedTest
    @MethodSource("backends")
    void dataSourcePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                    + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
            // the appeal held at the first assert, the payload's read after it -- decided, MATCH; the golden a text of its
            // own with the firms' rows, so the referee replays it after the run (built from our own text until build 3 of
            // the one-edition program, 2026-12-04, the user's ruling "Okay we can delete the second PlanGen": no door
            // writes our text since, register S427, and the door's rows decide)
            String sameRows = "SELECT * FROM (" + GOLDEN + ") AS q";
            String appealThenData = "{| meta::relational::functions::asserts::assertSameSQL('" + pure(sameRows)
                    + "', " + producer + "); assertEquals(2, " + DATA_SOURCE + "->size());}";
            Run[] decided = new Run[1];
            com.legend.testplan.PlanningOptions.JudgeMode m = mode;
            // (through the corpus's door since the one-seam program's build 1: the SQL-text assert recognised there)
            inCompatibilityMode(() -> decided[0] = run(backend, ctx, "x::RT", appealThenData,
                    "select count(*) from FIRM", FIRM_ROWS, m, SQL_TEXT_DOOR));
            assertEquals("ok", decided[0].outcome, mode + ": the appeal before a payload's read is decided: "
                    + decided[0].verdicts);
            assertTrue(oursRead(decided[0]) >= 1,
                    mode + ": the appeal's rows leg ran: " + decided[0].statements);
            assertTrue(decided[0].statements.stream().noneMatch(st -> st.toLowerCase(java.util.Locale.ROOT)
                    .contains("legend_data_")), mode + ": no session table: " + decided[0].statements);
            Run failed = run(backend, ctx, "x::RT", "{| assertEquals(3, " + DATA_SOURCE + "->size());}",
                    "select count(*) from FIRM", FIRM_ROWS, mode);
            assertTrue(failed.outcome.startsWith("AssertFailed"), mode + ": " + failed.outcome);
            // a system-routed body reads its payload on the process's catalog, in the catalog's dialect
            String systemAndData = "{| assertEquals('M', x::M.name); assertEquals(2, "
                    + DATA_SOURCE.replace("->from(x::RT)", "") + "->size());}";
            assertTrue(BodyClass.systemRouted(typed(ctx, systemAndData), "x::RT"), "system-routed: " + systemAndData);
            Run routed = run(backend, ctx, "x::RT", systemAndData, "select count(*) from FIRM", FIRM_ROWS, mode);
            assertEquals("ok", routed.outcome, mode + ": " + routed.verdicts);
            com.legend.testexecutionplan.TestPlan routedPlan = com.legend.testdoor.TestExecution.planBody(typed(ctx,
                    systemAndData), "x::RT", com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(mode));
            assertTrue(routedPlan.steps().stream().noneMatch(st -> st instanceof com.legend.testexecutionplan.TestPlan.Run r
                    && r.node() instanceof com.legend.executionplan.ExecutionPlan.Load l
                    && !(l.cadence() == com.legend.executionplan.ExecutionPlan.Load.Cadence.PER_TRANSACTION)),
                    mode + ": no load of a payload's: " + routedPlan.steps());
            // and the catalog intact after: the next system-routed run registers the model again
            Run again = run(backend, ctx, "x::RT", "{| assertEquals('M', x::M.name);}", "select count(*) from FIRM",
                    FIRM_ROWS, mode);
            assertEquals("ok", again.outcome, mode + ": " + again.verdicts);
        }
    }

    /** M10c item 3: a LINEAGE TREE PRINT against its golden ({@code $scan->relationTreeAsString()} under
     *  {@code assertEquals}) is judged as LINES on both roads (the golden's lines a String collection, ours the prelude's
     *  rows over the scan's handle); the scan is a read of the system store, so a body whose only store read is the scan
     *  is system-routed and its program runs on the graph's system database under both judges. The golden is read off
     *  a body answering the print. */
    @ParameterizedTest
    @MethodSource("backends")
    void lineagePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        // the system database seeded once per graph (systemRoutedPrograms)
        run(backend, ctx, "x::RT", "{| assertEquals('M', x::M.name);}", "select count(*) from FIRM", FIRM_ROWS);
        String scan = "let s = meta::pure::lineage::scanRelations::scanRelations({|x::Firm.all()->project([f|$f.name],"
                + " ['name'])}, x::M, []);";
        String print = "$s->meta::pure::lineage::scanRelations::relationTreeAsString()";
        String golden = actualOf(backend, ctx, "x::RT", scan, print, FIRM_ROWS);
        assertTrue(golden.startsWith("root\n") && golden.contains("------> (t) FIRM"), golden);
        String held = "{| " + scan + " assertEquals('" + pure(golden) + "', " + print + ");}";
        String failed = "{| " + scan + " assertEquals('" + pure(golden.replace("FIRM", "FIRMS")) + "', " + print + ");}";
        // an ordinary equality over the scan's rows (no print): the corpus's scanColumns bodies' shape
        String rows = "{| " + scan + " assertEquals(['FIRM'], $s.nodes->filter(n|$n.kind == 't').name);}";
        // the corpus's scanColumns chain (scanColumnsTests.pure: scanProperties -> buildPropertyTree -> scanColumns),
        // its golden read off a run
        String columns = "let p = {|x::Firm.all()->project([f|$f.name], ['name'])}.expressionSequence->at(0)"
                + "->evaluateAndDeactivate()->meta::pure::lineage::scanProperties::scanProperties("
                + "^meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>(), [], []);"
                + " let tree = $p.result->meta::pure::lineage::scanProperties::propertyTree::buildPropertyTree();"
                + " let f = $tree->meta::pure::lineage::scanColumns::scanColumns(x::M)->removeDuplicates();";
        String columnTexts = "$f->map(t|$t.column.owner->cast(@meta::relational::metamodel::relation::Table).name->toOne()"
                + " + '.' + $t.column.name->toOne() + ' <' + $t.context + '>')->sort()";
        String columnGolden = actualOf(backend, ctx, "x::RT", columns, columnTexts + "->joinStrings(', ')", FIRM_ROWS);
        assertTrue(columnGolden.contains("FIRM.NAME"), columnGolden);
        StringBuilder goldenList = new StringBuilder("[");
        for (String one : columnGolden.split(", ")) {
            goldenList.append(goldenList.length() > 1 ? ", '" : "'").append(pure(one)).append("'");
        }
        String scanColumns = "{| " + columns + " assertEquals(" + goldenList + "], " + columnTexts + ");}";
        assertTrue(BodyClass.systemRouted(typed(ctx, held), "x::RT"), "system-routed: " + held);
        assertTrue(BodyClass.systemRouted(typed(ctx, scanColumns), "x::RT"), "system-routed: " + scanColumns);
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            for (var c : List.of(java.util.Map.entry(held, "ok"), java.util.Map.entry(failed, "AssertFailed"),
                    java.util.Map.entry(rows, "ok"), java.util.Map.entry(scanColumns, "ok"))) {
                // the program has ONE target, the system database (M10a; systemRoutedPrograms' store-free case)
                Run moved = run(backend, ctx, "x::RT", c.getKey(), "select count(*) from FIRM", FIRM_ROWS, mode);
                assertTrue(moved.outcome.startsWith(c.getValue()), c.getKey() + " -> " + moved.outcome);
                assertMoved(backend, c.getKey(), moved, 1, "the router moved the body: " + c.getKey() + " -> "
                        + moved.outcome);
            }
        }
    }

    /** A malformed date pattern in a scanned query is refused BY NAME, the body failing with it: an unterminated quote
     *  is refused with a ModelException (b915e2940, F-M3-1), which the column-lineage scan's catch -- of the lowering's
     *  NotImplementedException alone since C5-J item 4 (2026-11-15; until then its IllegalStateException too) -- does not
     *  hold: until then a bare IllegalStateException, which the catch read as "no rows", the scan's handle left
     *  symbolic. The same holds at the plan scan's (NotImplementedException, DialectCapability and the lowering's
     *  isolation walls), an execute's activity SQL's (DialectCapability) and HostAsserts' catches; the relation-lineage
     *  scan catches nothing since C5-J item 4. Kept as the new behaviour by the
     *  C4 final fix round's ruling of B3 (2026-11-14), which corrected b915e2940's claim that no caller relied on the
     *  class. Its words are legend-pure's since C5-J item 5 (2026-11-15, register S342): pure finds the pattern's end as
     *  {@code FormatTools.findEndOfDateFormatString} does, so a quote left open swallows the brace, and it refuses a
     *  literal format string's unended pattern when it compiles it (FormatValidator), "Could not find end of date format
     *  starting at index 2 of: %t{yyyy"P}". (The first reading of upstream's answer, DateFormatPattern's "Missing closing
     *  quote ... when the format runs", was wrong: that is pure's pattern parser's, never reached through %t.) */
    @ParameterizedTest
    @MethodSource("backends")
    void aMalformedDatePatternInAScannedQueryIsRefusedByName(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String columns = "let p = {|x::Firm.all()->project([f|$f.name, f|format('%t{yyyy\"P}', [%2014-03-05])],"
                + " ['name', 'd'])}.expressionSequence->at(0)->evaluateAndDeactivate()"
                + "->meta::pure::lineage::scanProperties::scanProperties("
                + "^meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>(), [], []);"
                + " let tree = $p.result->meta::pure::lineage::scanProperties::propertyTree::buildPropertyTree();"
                + " let f = $tree->meta::pure::lineage::scanColumns::scanColumns(x::M)->removeDuplicates();";
        for (var mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            Run r = run(backend, ctx, "x::RT", "{| " + columns + " assertEquals(1, $f->size());}",
                    "select count(*) from FIRM", FIRM_ROWS, mode);
            assertTrue(r.outcome.startsWith("ModelException: ") && r.outcome.contains(
                    "Could not find end of date format starting at index 2 of: %t{yyyy\"P}"), mode + ": " + r.outcome);
        }
    }

    /** The column-lineage scan -- the plan handles' one scan that lowers its query through the root's
     *  Compiler.lowerResolved -- over a query holding an executeInDb read: the raw-SQL refusal
     *  ({@code com.legend.error.RawSqlRefusal}) reaches the body's failure as itself, under both judges, never answered
     *  "no rows" by the scan's catch ({@code PlanAllocations.noLineageRows}; the final audit of 9af16fbe58's J7; the C4
     *  final fix round's nit, 2026-11-14: until then ArchitectureTest proved only that each catch asks, and the refusal
     *  was told apart by its words). The relation-lineage scan (scanRelations) over the same query raises no refusal
     *  (measured that day: it does not lower through lowerResolved; nor did the plan scan, executionPlan's, until it
     *  went with build 3 of the one-edition program, 2026-12-04); their catches ask too
     *  (ArchitectureTest.thePlanHandlesScansLetTheRawSqlRefusalThrough), so the refusal would pass them as well. */
    @ParameterizedTest
    @MethodSource("backends")
    void theColumnLineageScanLetsTheRawSqlRefusalThroughAsItself(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String read = "meta::relational::metamodel::execute::executeInDb('select ID as A from FIRM', ^meta::external::"
                + "store::relational::runtime::TestDatabaseConnection(type=meta::relational::runtime::DatabaseType."
                + backend.type().name() + "), 0, 1000)";
        String query = "{|let n = " + read + ".columnNames; x::Firm.all()->project([f|$f.name], ['name']);}";
        String body = "{| let p = " + query + ".expressionSequence->at(0)->evaluateAndDeactivate()"
                + "->meta::pure::lineage::scanProperties::scanProperties("
                + "^meta::pure::functions::collection::List<meta::pure::lineage::scanProperties::PropertyPathNode>(), [], []);"
                + " let tree = $p.result->meta::pure::lineage::scanProperties::propertyTree::buildPropertyTree();"
                + " let f = $tree->meta::pure::lineage::scanColumns::scanColumns(x::M)->removeDuplicates();"
                + " assertEquals(1, $f->size());}";
        for (var mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            Run r = run(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS, mode);
            assertTrue(r.outcome.startsWith("RawSqlRefusal: an executeInDb's SQL in a query"), mode + ": " + r.outcome);
        }
    }

    /** M10c item 4: a USER-WRITTEN ASSERT HELPER at the root ({@code x::assertSame(expected, actual)}: lets, then an
     *  assert over class values, as toPostgresModel's {@code assertConversion}) is inlined and its reduced root planned
     *  as the assert it is on both roads, under that assert's name -- the walk's own rule (a class value asserted or a
     *  string entry read); the outcomes pinned absolutely under both judges. */
    @ParameterizedTest
    @MethodSource("backends")
    void helperAssertPrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            for (var c : List.of(
                    // the keys agree (v is no key): held
                    java.util.Map.entry("{| x::assertSame(^x::Key(k='a', v=1), ^x::Key(k='a', v=2));}", "ok"),
                    java.util.Map.entry("{| x::assertSame(^x::Key(k='a', v=1), ^x::Key(k='b', v=1));}", "AssertFailed"),
                    // after a let the helper reads
                    java.util.Map.entry("{| let e = ^x::Key(k='c', v=3); x::assertSame($e, ^x::Key(k='c', v=4));}",
                            "ok"))) {
                assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, c.getKey()), "x::RT", true), c.getKey());
                Run moved = assertParity(backend, ctx, "x::RT", c.getKey(), "select count(*) from FIRM", FIRM_ROWS,
                        mode);
                if (moved.outcome.startsWith("DialectCapability")) {
                    // a keyed instance's canon needs the dialect's struct and list encodings: a dialect without them
                    // walls the pair, raised by the root loop. Under the DATABASE judge the planning pass defers the row
                    // (nothing rendered: PLANNED, the family counted), the segment's close finds no member the dialect
                    // spells (VerdictBatch.plan's split rung catches the DialectCapability) and carries the segment as a
                    // step with no statement, whose root loop raises the dialect's refusal at the member's place
                    // (2026-11-03, the database judge on par with the host)
                    continue;
                }
                assertTrue(moved.outcome.startsWith(c.getValue()), c.getKey() + " -> " + moved.outcome);
            }
        }
    }

    /** M10c item 5: the QUANTIFIED asserts on both roads -- the UNROLL form ({@code xs->map(x| ...asserts...)} over a
     *  literal collection, lets in the lambda or any assert family; {@code forAll} the same) one verdict step per
     *  element at the statement's place, each the walk's reduced statement planned as a root; the VECTOR forms
     *  ({@code xs->map(x|assert(pred, 'msg'))}: the predicate vector the database computes, every row the wanted
     *  truth) one step over all rows; under both judges, the outcomes pinned absolutely. */
    @ParameterizedTest
    @MethodSource("backends")
    void quantifiedPrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(model(backend, false));
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            for (var c : List.of(
                    // the unroll: an assert family that is no simple predicate
                    java.util.Map.entry("{| [1, 2]->map(x|assertEquals($x, $x)); true;}", "ok"),
                    // the unroll with lets in the lambda
                    java.util.Map.entry("{| ['a', 'b']->map(s| let u = $s->toUpper(); assertEquals($u, $s->toUpper()););"
                            + " true;}", "ok"),
                    // the corpus's pairs (testCbrt, testPad): the element a pair, its sides read through the lambda
                    java.util.Map.entry("{| [pair('a', 'A'), pair('b', 'B')]->map(p| assertEquals($p.second,"
                            + " $p.first->toUpper()));}", "ok"),
                    java.util.Map.entry("{| [pair('a', 'A'), pair('b', 'X')]->map(p| assertEquals($p.second,"
                            + " $p.first->toUpper()));}", "AssertFailed"),
                    // forAll over asserts is the same unroll
                    java.util.Map.entry("{| [1, 2]->forAll(x| assertEquals($x, $x));}", "ok"),
                    // the vector form: the simple predicate with a literal message, judged over every row
                    java.util.Map.entry("{| [1, 2, 3]->map(x| assert($x > 0, 'positive'));}", "ok"),
                    java.util.Map.entry("{| [1, -2]->map(x| assert($x > 0, 'positive'));}", "AssertFailed"),
                    java.util.Map.entry("{| [1, 2]->map(x| assertFalse($x > 5, 'small'));}", "ok"),
                    // the forAll spelling of the simple predicate: the vector form too (the audit: it walled before)
                    java.util.Map.entry("{| [1, 2]->forAll(x| assert($x > 0, 'positive'));}", "ok"),
                    java.util.Map.entry("{| [1, -2]->forAll(x| assert($x > 0, 'positive'));}", "AssertFailed"),
                    // the vector contract over a row source, assertFalse: the vector carries the polarity (the audit:
                    // the host's own arm inverted it)
                    java.util.Map.entry("{| #TDS\nx\n1\n2\n#.rows->forAll(r| assertFalse($r.getInteger('x') > 5,"
                            + " 'small'));}", "ok"),
                    java.util.Map.entry("{| #TDS\nx\n1\n9\n#.rows->forAll(r| assertFalse($r.getInteger('x') > 5,"
                            + " 'small'));}", "AssertFailed"),
                    java.util.Map.entry("{| #TDS\nx\n1\n9\n#.rows->forAll(r| assert($r.getInteger('x') > 0,"
                            + " 'positive'));}", "ok"))) {
                assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, c.getKey()), RT, true), c.getKey());
                Run moved = assertParity(backend, ctx, RT, c.getKey(), "select 1", List.of(), mode);
                if (moved.outcome.startsWith("DialectCapability")) {
                    // the vector form's predicate vector unnests the collection: a dialect without an unnest placement
                    // walls it, the raise carried as a step (moved): the host's at the assert's turn; the database
                    // judge's arm raises at planning as the first root of its segment, which closes as a decided step
                    // whose root loop raises it (2026-11-03, the database judge on par with the host)
                    continue;
                }
                assertTrue(moved.outcome.startsWith(c.getValue()), c.getKey() + " -> " + moved.outcome);
            }
        }
    }

    /** M10c item 7: a let whose only reads of the system store are ELEMENT REFERENCES (the corpus's
     *  {@code let runtime = testRuntime()}: a store named inside a Runtime construction the helper builds; an inline
     *  literal; the mapping as a let too), consumed by the execute's orchestration argument, is no read: the body is
     *  not system-routed, it moves (the corpus's {@code .values} shape an assert program, the frame shape a frame
     *  program) and sends nothing to the system session on either road. A body with no user read is not system-routed
     *  by such a let either. A NAVIGATION of the element bound ({@code x::DB.schemas.tables.name}: a read of its row)
     *  is a system read even when the let is consumed inside the frame's lambda -- a system read beside a user read,
     *  the walk's (two targets; the audit's find). */
    @ParameterizedTest
    @MethodSource("backends")
    void consumedElementReferencePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String query = "|x::Firm.all()->project([f|$f.name], ['name'])->sort('name')";
        String inlineRuntime = "^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore("
                + "element = x::DB, connection = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type = meta::relational::runtime::DatabaseType." + backend.type().name() + ")))";
        // the corpus's shape: the result's values bound (an assert program's value let)
        List<String> valueShapes = List.of(
                "{| let runtime = x::testRuntime(); let result = meta::pure::router::execute(" + query + ", x::M,"
                        + " $runtime, []).values; assertEquals(['Acme', 'Bolt'], $result.rows.values);}",
                "{| let runtime = " + inlineRuntime + "; let result = meta::pure::router::execute(" + query + ", x::M,"
                        + " $runtime, []).values; assertEquals(['Acme', 'Bolt'], $result.rows.values);}",
                // the mapping as a let too, as the corpus spells it
                "{| let mapping = x::M; let runtime = x::testRuntime(); let result = meta::pure::router::execute(" + query
                        + ", $mapping, $runtime, []).values; assertEquals(2, $result.rows->size());}",
                // item 7b: the runtime COPIED through a chain of lets (the XStore tests' idiom): a let read only by a
                // consumed let is consumed
                "{| let r0 = x::testRuntime(); let r = ^$r0(connectionStores = $r0.connectionStores);"
                        + " let result = meta::pure::router::execute(" + query + ", x::M, $r, []).values;"
                        + " assertEquals(['Acme', 'Bolt'], $result.rows.values);}",
                // the post-processor tests' idiom: the connection navigated out of the runtime and copied back in
                "{| let r0 = x::testRuntime(); let cs = $r0.connectionStores->at(0); let c = $cs.connection->cast("
                        + "@meta::external::store::relational::runtime::TestDatabaseConnection);"
                        + " let r = ^$r0(connectionStores = ^$cs(connection = $c));"
                        + " let result = meta::pure::router::execute(" + query + ", x::M, $r, []).values;"
                        + " assertEquals(['Acme', 'Bolt'], $result.rows.values);}");
        // the frame shape (a frame program)
        List<String> frameShapes = List.of(
                "{| let runtime = x::testRuntime(); let r = meta::pure::router::execute(" + query + ", x::M, $runtime,"
                        + " []); assertEquals(['Acme', 'Bolt'], $r.values.rows.values);}");
        for (BodyClass expected : List.of(BodyClass.ASSERT_PROGRAM, BodyClass.FRAME_PROGRAM)) {
            for (String body : expected == BodyClass.ASSERT_PROGRAM ? valueShapes : frameShapes) {
                assertFalse(BodyClass.systemRouted(typed(ctx, body), "x::RT"), "no system read: " + body);
                assertEquals(expected, BodyClass.of(typed(ctx, body), "x::RT", true), body);
                for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                        com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
                    Run moved = assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS, mode);
                    assertEquals("ok", moved.outcome, body);
                    assertEquals(0, origin(moved.origins, "SYSTEM"),
                            "nothing sent to the system session: " + body);
                }
            }
        }
        // no user read at all: the element references alone read nothing, so the let routes the body nowhere
        String none = "{| let runtime = x::testRuntime(); assertEquals(true, true);}";
        assertFalse(BodyClass.systemRouted(typed(ctx, none), "x::RT"), "an element reference routes nothing: " + none);
        // the chain's end read as a VALUE: the chain is evaluated, so the element it carries is a read (item 7b)
        String valued = "{| let r0 = x::testRuntime(); let r = ^$r0(connectionStores = $r0.connectionStores);"
                + " assertEquals(1, $r.connectionStores->size());}";
        assertTrue(BodyClass.systemRouted(typed(ctx, valued), "x::RT"), "a chain read as a value: " + valued);
        // item 7b's audit (HIGH-1): a let that only HANDS the runtime to a planning-time native carries nothing -- the
        // plan read as a value is no read of the store, and the body is not system-routed by it
        String handed = "{| let rt = x::testRuntime(); let p = meta::pure::executionPlan::executionPlan(" + query
                + ", x::M, $rt, []); assertNotEmpty($p.rootExecutionNode.executionNodes);}";
        // (typed in legend-pure's edition, as the corpus's door types such a body: lite's edition refuses executionPlan
        // where it is typed since build 3 of the one-edition program's commit Y, 2026-12-04, pending the user's word)
        assertFalse(BodyClass.systemRouted(com.legend.testing.EdgeDoors.PURE.typed(typed(ctx, handed)), "x::RT"),
                "a handed element routes nothing: " + handed);
        // (the body stays on the walk for its plan-object assert, the design note's F5 -- not for a system read)
        // the element's navigation (a read of its row) consumed inside the frame's lambda: a system read beside the
        // user read -- two targets, no class (BodyClass.elementNavigation)
        String navigation = "{| let t = x::DB.schemas.tables.name; let r = meta::pure::router::execute(|x::Firm.all()"
                + "->filter(f|$t->contains($f.name))->project([f|$f.name], ['name']), x::M, x::RT.runtimeValue, []);"
                + " assertEquals([], $r.values.rows.values);}";
        assertNull(BodyClass.of(typed(ctx, navigation), "x::RT", true), "a navigation is a read: " + navigation);
        // a real metamodel read beside the frame, each assert reading one store: the system assert on the graph's
        // system database, the frame's on the body's -- one program under either judge (per-statement routing,
        // 2026-11-03: the database judge's group on the system database is a step naming that target, as the host's
        // side is; until then its two sessions kept the body on the walk)
        String mixed = "{| let r = meta::pure::router::execute(" + query + ", x::M, x::RT.runtimeValue, []);"
                + " assertEquals(['FIRM', 'TFIRM'], x::DB.schemas.tables.name->sort());"
                + " assertEquals(['Acme', 'Bolt'], $r.values.rows.values);}";
        assertMixedParity(backend, ctx, "x::RT", mixed, "select count(*) from FIRM", FIRM_ROWS);
        Run routed = run(backend, ctx, "x::RT", mixed, "select count(*) from FIRM", FIRM_ROWS,
                com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
        assertEquals(1, routed.moved, "under the database judge the mixed body moves: " + mixed);
        assertEquals("ok", routed.outcome, mixed);
    }

    /** M10c item 7c: the corpus's setup helper -- a seed form mapped over executeInDb, unfolded into the body by the
     *  resolver's statement inliner -- planned as the effect script on the program road; the seed drops and recreates
     *  the table, so the rows are the CSV's. A data argument that does not fold stays on the walk. */
    @ParameterizedTest
    @MethodSource("backends")
    void seedFormEffectMapPrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String body = "{| let firmCsv = 'default\\nFIRM\\nID,NAME\\n3,Cyl\\n'; let db = x::DB;"
                + " let runtime = x::testRuntimeFor($db); x::setupData([$firmCsv], $db, $runtime);"
                + " let result = " + EXECUTE.replace("x::RT.runtimeValue", "$runtime") + ";"
                + " assertEquals(['Cyl'], $result.values.rows.values);}";
        assertEquals(BodyClass.FRAME_PROGRAM, BodyClass.of(typed(ctx, body), "x::RT", true), body);
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            Run moved = assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS, mode);
            assertEquals("ok", moved.outcome, body);
            assertEquals(0, origin(moved.origins, "SYSTEM"),
                    "nothing sent to the system session: " + body);
        }
        // B1 (2026-11-11, docs/data-delivery-homework/B_BRIEF_2026_11_10.md §1; census M7-seed STAYING): the form's
        // statements are the effect script's -- its bracket, abort and ledger theirs -- and in no load of the plan
        assertSeedFormInTheScriptAlone(ctx, body);
        // the data computed: the walk evaluates it as a statement; the program road refuses by name, so the body stays
        String computed = body.replace("[$firmCsv]", "[$firmCsv->toUpper()]");
        assertNull(BodyClass.of(typed(ctx, computed), "x::RT", true), "a computed seed stays: " + computed);
        // the map as the body's LAST statement, with no assert: an effect program whose answer is the last effect's
        String seedOnly = "{| let firmCsv = 'default\\nFIRM\\nID,NAME\\n3,Cyl\\n'; let db = x::DB;"
                + " let runtime = x::testRuntimeFor($db); x::seedOnly([$firmCsv], $db, $runtime);}";
        assertEquals(BodyClass.EFFECT_PROGRAM, BodyClass.of(typed(ctx, seedOnly), "x::RT", true), seedOnly);
        assertParity(backend, ctx, "x::RT", seedOnly, "select count(*) from FIRM", FIRM_ROWS,
                com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    /** {@code body}'s seed form ({@code 'Cyl'}'s row) planned into an effect's script and into no load: neither a step's
     *  load nor the session's (B1, census M7-seed STAYING: the form's texts are the author's folded effect). */
    private static void assertSeedFormInTheScriptAlone(ModelContext ctx, String body) {
        com.legend.testexecutionplan.TestPlan plan = com.legend.testdoor.TestExecution.planBody(typed(ctx, body), "x::RT",
                com.legend.testdoor.ExecuteOptions.NONE);
        List<String> scripts = new ArrayList<>();
        List<com.legend.executionplan.ExecutionPlan.Load> loads = new ArrayList<>(plan.session().loads());
        for (com.legend.testexecutionplan.TestPlan.TestStep step : plan.steps()) {
            if (step instanceof com.legend.testexecutionplan.TestPlan.Run r) {
                if (r.node() instanceof com.legend.executionplan.ExecutionPlan.Effect e && e.script() != null) {
                    scripts.addAll(e.script().statements());
                }
                if (r.node() instanceof com.legend.executionplan.ExecutionPlan.Load u) {
                    loads.add(u);
                }
            }
        }
        List<String> loaded = new ArrayList<>();
        for (com.legend.executionplan.ExecutionPlan.Load u : loads) {
            loaded.addAll(u.content().values());
            for (com.legend.executionplan.ExecutionPlan.LoadStep step : u.steps()) {
                if (step instanceof com.legend.executionplan.ExecutionPlan.LoadStep.Statement st) {
                    loaded.add(st.sql());
                }
            }
        }
        assertTrue(scripts.stream().anyMatch(t -> t.contains("Cyl")), "the form's insert in a script: " + scripts);
        assertTrue(loaded.stream().noneMatch(t -> t.contains("Cyl")), "the form's insert in a load: " + loaded);
    }

    /** M7: the frame programs under the DATABASE judge: a frame is never run at its let -- the asserts' sides reference
     *  its CTE inside the segment's fused statement, whose stamp is the frame's activity comment (a parameter the
     *  fused step binds; the walk's reserved comment) -- an effect between two asserts closes a segment. */
    @ParameterizedTest
    @MethodSource("backends")
    void framesUnderTheDatabaseJudge(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        for (String body : List.of(
                "{| let r = " + EXECUTE + "; assertEquals(['Acme', 'Bolt'], $r.values.rows.values);}",
                "{| let r = " + EXECUTE + "; assertSize($r.values.rows, 2); let n = $r.values.rows->size();"
                        + " assertEquals(2, $n); true;}",
                "{| let r = " + EXECUTE + "; let s = " + EXECUTE + "; assertEquals($r.values.rows->size(),"
                        + " $s.values.rows->size());}",
                "{| assertEquals(1, 1); let r = " + EXECUTE + "; assertEquals(['Acme'], $r.values.rows.values);}",
                "{| let r = " + EXECUTE + "; let v = $r.values->at(0); assertSize($v.rows, 2);"
                        + " assertEquals(['Acme', 'Bolt'], $v.rows.values);}",
                "{| assertSize(" + EXECUTE + ".values.rows, 2);}",
                // an effect between two asserts: two segments, each its fused statement, the effect's script between
                "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                        + "type=meta::relational::runtime::DatabaseType." + backend.type().name() + "); let r = "
                        + EXECUTE + "; assertSize($r.values.rows, 2); " + EXEC
                        + "'insert into FIRM values (3, \\'Cyl\\')', $c, 0, 1000); assertSize($r.values.rows, 3);}",
                "{| let r = " + EXECUTE_CLASS + "; assertSize($r.values, 2); assertEquals(['Acme', 'Bolt'],"
                        + " $r.values.name->sort());}",
                // the activities: the SQL text, and the comment (the fused statement's own stamp)
                "{| let r = " + EXECUTE + "; assertSize($r.activities, 1); assert($r.activities->at(0)->cast("
                        + "@meta::relational::mapping::RelationalActivity).sql->toOne()->startsWith('select'));}",
                "{| let r = " + EXECUTE + "; assert($r.activities->at(0)->cast(@meta::relational::mapping::"
                        + "RelationalActivity).comment->toOne()->length() == 36);"
                        + " assertEquals(36, $r.activities->at(0)->cast(@meta::relational::mapping::RelationalActivity)"
                        + ".comment->toOne()->length());}",
                // (a plan handle's nodes read here until build 3 of the one-edition program, 2026-12-04: refused by
                // name since, register S427)
                "{| let r = " + EXECUTE_TEMPORAL + "; assertSize($r.values.rows, 1); assertEquals(['New'],"
                        + " $r.values.rows.values);}")) {
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
        }
    }

    /** M10a: a SYSTEM-ROUTED assert program -- every store it reads is the graph's system metamodel store (an
     *  element's row, a mapping's class mappings, a store's tables), no user store -- runs its program on the graph's
     *  system database, the session the walk routes each of its sides to; under both judges. A body mixing a user
     *  store's read with a system read stays on the walk (two targets), by name. */
    @ParameterizedTest
    @MethodSource("backends")
    void systemRoutedPrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        // the graph's system database is opened and seeded ONCE per graph by whichever road first touches it (the
        // walk's route and the router's program share the one SystemDatabase): seeded here first, so neither run of a
        // pair carries the seeding's statements in its census -- a run-order fact, not a road difference
        run(backend, ctx, "x::RT", "{| assertEquals('M', x::M.name);}", "select count(*) from FIRM", FIRM_ROWS);
        for (String body : List.of(
                "{| assertEquals('M', x::M.name);}",
                "{| let m = x::M; assertEquals('M', $m.name); assertSize($m.classMappings, 2);}",
                "{| assertEquals(['FIRM', 'TFIRM'], x::DB.schemas.tables.name->sort());}",
                "{| assertEquals(1, x::DB.schemas->size()); 'done';}")) {
            assertTrue(BodyClass.systemRouted(typed(ctx, body), "x::RT"), "system-routed: " + body);
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST);
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
        }
        // a store-free assert beside a system read: the program has ONE target, so its statement runs on the system
        // session where the walk ran it on the body's -- the one difference M10a makes for a body (the M10a audit's A):
        // every outcome, verdict and answer the same; the walk alone sets the body session up (one SESSION statement),
        // and under the database judge it fuses the two asserts into two statements (one per session) where the
        // program fuses them into one
        String storeFree = "{| assertEquals('ABC', 'abc'->toUpper()); assertEquals('M', x::M.name);}";
        assertTrue(BodyClass.systemRouted(typed(ctx, storeFree), "x::RT"));
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            Run moved = run(backend, ctx, "x::RT", storeFree, "select count(*) from FIRM", FIRM_ROWS, mode);
            assertEquals("ok", moved.outcome, "outcome: " + storeFree);
            assertMoved(backend, storeFree, moved, 1, "the router moved the body: " + storeFree + " -> " + moved.outcome);
        }
        // a user store's read beside a system read, each in a statement of its own (per-statement routing,
        // 2026-11-03): the system statement on the graph's system database, the user's on the body's, one program --
        // under the host judge (the database judge's groups on two sessions keep such a body on the walk, by name);
        // and a query over the system store alone, its one statement on the system database
        for (String body : List.of(
                "{| assertEquals('M', x::M.name); assertSize(x::Firm.all(), 2);}",
                "{| let r = " + EXECUTE + "; let m = x::M; assertEquals('M', $m.name); assertSize($r.values.rows, 2);}",
                "{| let r = " + EXECUTE + "; assertEquals('M', x::M.name); assertSize($r.values.rows, 2);}",
                "{| meta::pure::mapping::Mapping.all()->project(~[n:m|$m.name]);}")) {
            assertMixedParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS);
        }
        // a frame whose query reads both stores once its let is spliced: one statement over two databases, the walk's
        String bothInOne = "{| let t = x::DB.schemas.tables.name; let r = " + EXECUTE.replace(
                "|x::Firm.all()->project", "|x::Firm.all()->filter(f|$t->contains($f.name))->project")
                + "; assertEquals([], $r.values.rows.values);}";
        assertNull(BodyClass.of(typed(ctx, bothInOne), "x::RT", true), bothInOne);
        // the test-data-generation lane's census carrier (getRelationalCSVDataFromQuery): the walk folds it to
        // instance literals in Java from the model, the program road has no fold -- the walk's, by name (M10a's third
        // cut: the corpus's three census tests moved on the strength of their system reads alone and walled at
        // lowering); in the corpus's shape: the let-bound mapping is consumed by the carrier (the carrier holds it as a
        // name), so since M10b's let rule the body reads no store at all and is not system-routed; the carrier's kind
        // alone keeps it on the walk
        String censusBody = "{| let query = {|x::Firm.all()->project([f|$f.name], ['n'])}; let mapping = x::M;"
                + " let d = meta::relational::testDataGeneration::getRelationalCSVDataFromQuery($query, $mapping);"
                + " assertEquals(1, $d.tables->size()); assertEquals('FIRM', $d.tables->at(0).table);}";
        assertFalse(BodyClass.systemRouted(typed(ctx, censusBody), "x::RT"), "a binding consumed: " + censusBody);
        assertNull(BodyClass.of(typed(ctx, censusBody), "x::RT", true), "the census carrier: no class admits it");
        // the census carrier is a planning constant since B2d.3b (2026-11-12): the test planner replaces it with the
        // instance it is before the body is classed (GeneratedTestData.withCensus), so the body runs and its asserts
        // read constants (until then it was refused by name, S143)
        Run census = run(backend, ctx, "x::RT", censusBody, "select count(*) from FIRM", FIRM_ROWS,
                com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", census.outcome, "the census body runs: " + census.outcome);
    }

    /** M10b: the ENGINE-TEXT asserts, RECOGNISED AT THE CORPUS'S DOOR since the one-seam program's build 1 (2026-12-04,
     *  {@link #SQL_TEXT_DOOR}; until then the harness's options installed the old SQL-text arm, which judged them inside
     *  the planner): the golden a verdict step's constant side, our rows a side the step carries, the referee replaying
     *  the golden against them at the verdict -- no text of ours written or compared. So an equal text is decided by
     *  the rows as any other (until build 1 a byte-equal text was the verdict, no replay: the user's ruling of
     *  2026-09-21, superseded by the user's words of 2026-12-04, the rows always decide); the rows agreeing
     *  under another spelling hold (MATCH); the rows differing fail with the referee's sentence; a dialect no reference
     *  database replays fails in the harness's words, told once as a decline. The goldens are built from our own texts,
     *  read off bodies answering them. */
    @ParameterizedTest
    @MethodSource("backends")
    void engineTextPrograms(TestBackend backend) throws Exception {
        inCompatibilityMode(() -> engineTextProgramsBody(backend));
    }

    private void engineTextProgramsBody(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        // the golden: a fixed text of the firms' names (our own text, read off a body answering the producer, until
        // the one-edition program's build 3 (2026-12-04, the user's ruling "Okay we can delete the second PlanGen"): no door writes it since, register S427; the door's rows decide)
        String ours = GOLDEN;
        String frameSql = text(run(backend, ctx, "x::RT", "{| let r = " + EXECUTE
                + "; meta::relational::mapping::sqlRemoveFormatting($r);}", "select count(*) from FIRM",
                FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST));
        assertTrue(frameSql.startsWith("SELECT "), frameSql);   // lite's own text since A2 (2026-11-19, CP-4)
        // the same frame's SQL as it ran, its line breaks kept (the activity's own text)
        String frameText = text(run(backend, ctx, "x::RT", "{| let r = " + EXECUTE + "; $r.activities->filter(a|$a"
                + "->instanceOf(meta::relational::mapping::RelationalActivity))->at(0)"
                + "->cast(@meta::relational::mapping::RelationalActivity).sql;}", "select count(*) from FIRM",
                FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST));
        // another spelling of the same query (the rows agree), and the same spelling over other rows
        String sameRows = respelled(ours);
        String otherRows = overOtherRows(ours);
        for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST, com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
            // the text equal: decided by the rows, as any text (build 1: no text of ours is compared; the user's words
            // of 2026-12-04, "I don't mind always running the sql for row match no matter if equal or not", supersede
            // the ruling of 2026-09-21 that an equal text was the verdict with no replay)
            for (String equal : List.of(
                    "{| meta::relational::functions::asserts::assertSameSQL('" + pure(ours) + "', " + producer + ");}",
                    "{| assertEquals('" + pure(ours) + "', " + producer + ");}",
                    // the corpus's spelling (M10c's 321): the actual a String the producer renders
                    "{| meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible('legacy', '"
                            + pure(ours) + "', " + producer + ");}")) {
                Run moved = assertParity(backend, ctx, "x::RT", equal, "select count(*) from FIRM", FIRM_ROWS, mode,
                        SQL_TEXT_DOOR);
                assertEquals("ok", moved.outcome, "the text equal holds: " + equal);
                assertTrue(oursRead(moved) >= 1, "the rows leg ran: " + equal);
                assertTrue(moved.verdicts.toString().contains("refereed MATCH"), moved.verdicts.toString());
            }
            // a frame's text after sqlRemoveFormatting, its lines joined with no space between them: replayed as the
            // golden, which H2 reads and DuckDB does not -- there the referee declines and the assert fails (build 1:
            // until then the equal text was the verdict, nothing replayed)
            for (String frameEqual : List.of(
                    "{| let r = " + EXECUTE + "; assertEquals('" + pure(frameSql) + "',"
                            + " meta::relational::mapping::sqlRemoveFormatting($r));}",
                    "{| let r = " + EXECUTE + "; meta::relational::functions::asserts::assertSameSQL('"
                            + pure(frameSql) + "', $r);}")) {
                Run moved = assertParity(backend, ctx, "x::RT", frameEqual, "select count(*) from FIRM", FIRM_ROWS,
                        mode, SQL_TEXT_DOOR);
                if ("DuckDB".equals(backend.type().name())) {
                    assertTrue(moved.outcome.startsWith("AssertFailed") && moved.outcome.contains("oracle declined"),
                            "the golden DuckDB cannot read: " + moved.outcome);
                } else {
                    assertEquals("ok", moved.outcome, "the frame's text equal holds: " + frameEqual);
                    assertTrue(moved.verdicts.toString().contains("refereed MATCH"), moved.verdicts.toString());
                }
            }
            // a text against an execute's RESULT (assertEqualsH2Compatible's actual is Any): no SQL-text assert the
            // door recognises -- a String and a Result are unequal, legend-pure's answer (build 1: until then the arm
            // read the result's SQL and held)
            Run resultActual = assertParity(backend, ctx, "x::RT", "{| let r = " + EXECUTE
                    + "; meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible('legacy', '"
                    + pure(frameSql) + "', $r);}", "select count(*) from FIRM", FIRM_ROWS, mode, SQL_TEXT_DOOR);
            assertTrue(resultActual.outcome.startsWith("AssertFailed"), resultActual.outcome);
            assertFalse(resultActual.verdicts.toString().contains("refereed"), resultActual.verdicts.toString());
            // the text differing, the rows agreeing: the referee says MATCH -- the assert holds
            Run matched = assertParity(backend, ctx, "x::RT",
                    "{| meta::relational::functions::asserts::assertSameSQL('" + pure(sameRows) + "', " + producer + ");}",
                    "select count(*) from FIRM", FIRM_ROWS, mode, SQL_TEXT_DOOR);
            assertEquals("ok", matched.outcome, "the rows agree: the assert holds");
            assertTrue(oursRead(matched) >= 1, "the rows leg ran: " + matched.statements);
            // the rows differing: the referee's sentence fails the assert, no text of ours in it
            Run diverged = assertParity(backend, ctx, "x::RT", "{| assertEquals('" + pure(otherRows) + "', " + producer
                    + ");}", "select count(*) from FIRM", FIRM_ROWS, mode, SQL_TEXT_DOOR);
            assertTrue(diverged.outcome.startsWith("AssertFailed") && diverged.outcome.contains("diverged"),
                    "the rows differ: the assert fails: " + diverged.outcome);
            assertFalse(diverged.outcome.contains(ours), "no text of ours: " + diverged.outcome);
            // a frame's executed SQL against another spelling of it: the referee reads the frame's rows (MATCH). The
            // golden is replayed, so it is the frame's text with its line breaks as spaces: lite's text names its
            // aliases bare since C14 (2026-12-03), and with its breaks removed an alias runs into the next keyword
            Run frameMatched = assertParity(backend, ctx, "x::RT", "{| let r = " + EXECUTE
                    + "; meta::relational::functions::asserts::assertSameSQL('"
                    + pure(respelled(frameText.replace("\n", " "))) + "', $r);}",
                    "select count(*) from FIRM", FIRM_ROWS, mode, SQL_TEXT_DOOR);
            assertEquals("ok", frameMatched.outcome, "the frame's rows agree: the assert holds");
            assertTrue(frameMatched.verdicts.toString().contains("refereed MATCH"), frameMatched.verdicts.toString());
            // a dialect no reference database replays (Snowflake; DB2 too, which lite has no dialect for: the door
            // reads rows and writes no text, so neither is refused at planning since build 1): a DECLINE, told once,
            // and the assert fails in the harness's words, no text of ours written
            for (String dialect : List.of("Snowflake", "DB2")) {
                Run declinedFails = assertParity(backend, ctx, "x::RT", "{| assertEquals('x', "
                        + producer.replace("DatabaseType.H2", "DatabaseType." + dialect) + ");}",
                        "select count(*) from FIRM", FIRM_ROWS, mode, SQL_TEXT_DOOR);
                assertTrue(declinedFails.outcome.startsWith("AssertFailed")
                        && declinedFails.outcome.contains("no reference database replays this dialect"),
                        declinedFails.outcome);
                assertEquals(1, declinedOnce(declinedFails, dialect), declinedFails.verdicts.toString());
            }
        }
        // the decline under BOTH judges at once (the slice 3 invariant audit, 2026-11-08): told exactly once
        Run agreed = assertParity(backend, ctx, "x::RT", "{| assertEquals('x', "
                + producer.replace("DatabaseType.H2", "DatabaseType.Snowflake") + ");}", "select count(*) from FIRM",
                FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.BOTH, SQL_TEXT_DOOR);
        assertTrue(agreed.outcome.startsWith("AssertFailed"), agreed.outcome);
        assertEquals(1, declinedOnce(agreed, "Snowflake"), agreed.verdicts.toString());
        // the text differing, the rows agreeing, under BOTH judges (the slice 3 follow-up audit, 2026-11-08): decided ONCE
        Run agreedMatch = assertParity(backend, ctx, "x::RT",
                "{| meta::relational::functions::asserts::assertSameSQL('" + pure(sameRows) + "', " + producer + ");}",
                "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.BOTH, SQL_TEXT_DOOR);
        assertEquals("ok", agreedMatch.outcome, "the rows agree under both judges: the assert holds");
        assertEquals(1, agreedMatch.verdicts.stream().filter(v -> v.contains("refereed MATCH")).count(),
                agreedMatch.verdicts.toString());
    }

    /** THE CORPUS'S DOOR, read without a run (the one-seam program's build 1 and its audit, 2026-12-04, fix 10): each
     *  family of SQL-text assert claimed as the node; a look-alike left as the program wrote it; the lets the replaced
     *  asserts alone read dropped and an unread let kept; a dual golden of no SQL text rewritten to its own meaning on
     *  our H2. */
    @ParameterizedTest
    @MethodSource("backends")
    void theDoorReadsTheBody(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        String planLet = "let p = meta::pure::executionPlan::executionPlan(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, x::RT.runtimeValue, []);";
        String nav = "$p.rootExecutionNode.executionNodes->at(0)->cast(@meta::relational::mapping::SQLExecutionNode)"
                + ".sqlQuery->toOne()";
        for (String claimed : List.of(
                "{| assertEquals('select 1', " + producer + ");}",
                "{| meta::relational::functions::asserts::assertSameSQL('select 1', " + producer + ");}",
                "{| meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible('legacy', 'select 1', "
                        + producer + ");}",
                "{| let r = " + EXECUTE + "; assertEquals('select 1', meta::relational::mapping::sqlRemoveFormatting($r));}",
                "{| " + planLet + " assertEquals('select 1', " + nav + ");}",
                "{| assertEquals('select 1', " + producer + ", 'the callers words');}")) {
            List<com.legend.compiler.spec.typed.TypedSpec> body = SQL_TEXT_DOOR.apply(typed(ctx, claimed)).body();
            assertTrue(body.get(body.size() - 1) instanceof com.legend.compiler.spec.typed.TypedJudgedAtEdge,
                    "claimed: " + claimed + " -> " + body.get(body.size() - 1).getClass().getSimpleName());
        }
        // the caller's message is the node's, read only where the assert fails: none on the base overload
        List<com.legend.compiler.spec.typed.TypedSpec> messaged = SQL_TEXT_DOOR.apply(typed(ctx,
                "{| assertEquals('select 1', " + producer + ", 'the callers words');}")).body();
        assertNotNull(((com.legend.compiler.spec.typed.TypedJudgedAtEdge) messaged.get(messaged.size() - 1)).message());
        for (String lookAlike : List.of(
                "{| assertEquals('SELECT 1', 'SELECT 1');}",
                "{| assertEquals('X', 'x'->toUpper());}",
                "{| " + planLet + " assertEquals(1, $p.rootExecutionNode.executionNodes->size());}")) {
            TypedQuery q = typed(ctx, lookAlike);
            List<com.legend.compiler.spec.typed.TypedSpec> body = SQL_TEXT_DOOR.apply(q).body();
            assertFalse(body.get(body.size() - 1) instanceof com.legend.compiler.spec.typed.TypedJudgedAtEdge,
                    "not claimed: " + lookAlike);
        }
        // the let the replaced assert alone read goes; a let no statement read stays (it runs: the ruling of 2026-11-02)
        List<com.legend.compiler.spec.typed.TypedSpec> lets = SQL_TEXT_DOOR.apply(typed(ctx,
                "{| let unread = 'a'->toUpper(); let s = " + producer + "; assertEquals('select 1', $s);}")).body();
        List<String> names = lets.stream().filter(st -> st instanceof com.legend.compiler.spec.typed.TypedLet)
                .map(st -> ((com.legend.compiler.spec.typed.TypedLet) st).name()).toList();
        assertEquals(List.of("unread"), names, "the lets after the door: " + lets);
        // a dual golden of no SQL text: assertEquals(upgraded, actual), its own meaning on our H2
        List<com.legend.compiler.spec.typed.TypedSpec> dual = SQL_TEXT_DOOR.apply(typed(ctx,
                "{| meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible('legacy', 'b', 'b');}"))
                .body();
        com.legend.compiler.spec.typed.TypedSpec rewritten = dual.get(dual.size() - 1);
        assertTrue(rewritten instanceof com.legend.compiler.spec.typed.TypedNativeCall n
                && com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(n))
                        .orElse(null) == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, "rewritten: " + rewritten);
    }

    /** THE DOOR'S LET RULE READS THE SOURCE ON BOTH SIDES OF ITS REWRITE (the one-seam program's build 1, its third
     *  audit, 2026-12-04, item 2): a let a statement the door leaves alone reads in the SOURCE alone -- the typer adopts a
     *  let-bound mapping into {@code from()}, so the typed statement holds the mapping, not the variable -- is still read
     *  after the rewrite, and stays. Until then "still read after" asked the typed tree alone, and the door dropped it. */
    @ParameterizedTest
    @MethodSource("backends")
    void theDoorKeepsALetAStatementItLeftReadsInTheSourceAlone(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        TypedQuery given = typed(ctx, "{| let m = x::M; assertEquals('select 1', " + producer + ");"
                + " x::Firm.all()->project([f|$f.name], ['name'])->from($m, x::RT);}");
        // the statement the door leaves reads $m in the source alone: its typed tree holds the mapping
        assertFalse(com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(List.of(given.body().get(2)))
                .contains("m"), "the typer adopted the mapping: " + given.body().get(2));
        List<com.legend.compiler.spec.typed.TypedSpec> body = SQL_TEXT_DOOR.apply(given).body();
        assertTrue(body.stream().anyMatch(st -> st instanceof com.legend.compiler.spec.typed.TypedJudgedAtEdge),
                "claimed: " + body);
        assertTrue(body.stream().anyMatch(st -> st instanceof com.legend.compiler.spec.typed.TypedLet l
                && "m".equals(l.name())), "the let a statement the door left reads stays: " + body);
    }

    /** Frames that read no frame (the bodies they serve run none) and, after each inlining the planner's one preparation
     *  does, look in the inlined body for a node of {@code watched}, by identity: counted, or raised as {@code raise}.
     *  (Build 1's test watched every node through the splice hook's function form; the hook is the frames type since the
     *  one-seam program's build 2, 2026-12-04, and the frames are asked once after each inlining, Frames#inlineAgain.) */
    private static final class Watching implements AssertVerdicts.SpliceHook {
        private final java.util.Set<com.legend.compiler.spec.typed.TypedSpec> watched;
        private final @com.legend.base.Nullable RuntimeException raise;
        private final java.util.concurrent.atomic.AtomicInteger seen = new java.util.concurrent.atomic.AtomicInteger();

        Watching(java.util.Set<com.legend.compiler.spec.typed.TypedSpec> watched,
                @com.legend.base.Nullable RuntimeException raise) {
            this.watched = watched;
            this.raise = raise;
        }

        @Override
        public com.legend.compiler.spec.ResultEnvelopeSplice.@com.legend.base.Nullable View frame(String name) {
            return null;
        }

        @Override
        public com.legend.compiler.spec.ResultEnvelopeSplice.View inlineExecute(
                com.legend.compiler.spec.typed.TypedNativeCall ec, boolean eager) {
            throw new IllegalStateException("no frame in this test's bodies: " + ec.callee().qualifiedName());
        }

        @Override
        public @com.legend.base.Nullable String relationalActivitySql(String frameName, long activityNumber) {
            return null;
        }

        @Override
        public @com.legend.base.Nullable String relationalActivitySql(com.legend.compiler.spec.typed.TypedNativeCall ec) {
            return null;
        }

        @Override
        public boolean inlineAgain(List<com.legend.compiler.spec.typed.TypedSpec> body) {
            if (holds(body)) {
                seen.incrementAndGet();
                if (raise != null) {
                    throw raise;
                }
            }
            return false;
        }

        private boolean holds(java.util.Collection<? extends com.legend.compiler.spec.typed.TypedSpec> nodes) {
            for (com.legend.compiler.spec.typed.TypedSpec n : nodes) {
                if (watched.contains(n) || holds(n.children())) {
                    return true;
                }
            }
            return false;
        }
    }

    /** THE NODE PLANNED BY THE TEST PLANNER ITSELF (the one-seam program's build 1, its third audit, 2026-12-04, item 5),
     *  through {@code EdgeJudgedPlans.plan} on a node the door wrote. A carried side is planned ONCE, end to end: the
     *  planner's hook sees the carried side when the node is planned, and not again when the step's sides are planned
     *  from the asks the plan hands on ({@code HostSides.plan}) -- were the planned side not handed on, that planning
     *  would see it again. And a carried side whose planning raises an error of a class the plan's closed list does
     *  not name (one of this test's own, no JDK class) raises from {@code EdgeJudgedPlans.plan} as itself. */
    @ParameterizedTest
    @MethodSource("backends")
    void theDoorsNodePlannedThroughTheTestPlanner(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        TypedQuery q = SQL_TEXT_DOOR.apply(typed(ctx, "{| assertEquals('select 1', " + producer + ");}"));
        com.legend.compiler.spec.typed.TypedJudgedAtEdge node =
                (com.legend.compiler.spec.typed.TypedJudgedAtEdge) q.body().get(q.body().size() - 1);
        assertFalse(node.carried().isEmpty(), "the node carries our rows");
        java.util.Set<com.legend.compiler.spec.typed.TypedSpec> carried =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> work = new java.util.ArrayDeque<>(node.carried());
        while (!work.isEmpty()) {
            com.legend.compiler.spec.typed.TypedSpec n = work.poll();
            if (carried.add(n)) {
                work.addAll(n.children());
            }
        }
        ExecuteOptions options = UPSTREAMS.dressed(ExecuteOptions.NONE, com.legend.compat.Harness.CORPUS)
                .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        BodyDriver.ExecEnv env = BodyDriver.bodyEnv(q, "x::RT", options.planning().style().dialect(
                Compiler.executesOn(q.context(), "x::RT").type()), options.planning());
        // planned once: the carried side's nodes seen in what the planner's one preparation inlines while the node is
        // planned, none while the step's sides are
        Watching counting = new Watching(carried, null);
        AssertVerdicts.HostAssert planned = EdgeJudgedPlans.plan(node, List.of(), q.specs(), env, counting);
        assertTrue(counting.seen.get() > 0, "the carried side planned with the node");
        counting.seen.set(0);
        HostSides.Planned sides = HostSides.plan(planned.listenerName(), planned.check().asks(), List.of(), q.specs(),
                env);
        assertEquals(planned.check().asks().size(), sides.sides().size());
        assertEquals(0, counting.seen.get(), "the carried side not planned again");
        // an unlisted planning failure on a carried side raises as itself
        UnlistedRefusal unlisted = new UnlistedRefusal("a refusal no list names");
        Watching refusing = new Watching(carried, unlisted);
        assertSame(unlisted, org.junit.jupiter.api.Assertions.assertThrows(UnlistedRefusal.class,
                () -> EdgeJudgedPlans.plan(node, List.of(), q.specs(), env, refusing)));
    }

    /** A planning refusal of a class no list names: no JDK class, one of this test's own. */
    private static final class UnlistedRefusal extends RuntimeException {

        UnlistedRefusal(String message) {
            super(message);
        }
    }

    /** THE NODE AT RUN (the one-seam program's build 1 and its audit, 2026-12-04, fixes 2, 6 and 10): an unread let that
     *  raises still fails a body whose SQL-text assert the door claims; a carried side whose read fails when it runs
     *  raises at the step, as any side's read (the referee never consulted, no "rows underivable"); a caller's message
     *  is the failure's alone, read where the assert fails. */
    @ParameterizedTest
    @MethodSource("backends")
    void theDoorsNodeAtRun(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        String ours = GOLDEN;   // our own text until build 3 of the one-edition program (2026-12-04): no door writes it since
        inCompatibilityMode(() -> {
            Run raised = run(backend, ctx, "x::RT", "{| let boom = [1, 2]->at(5); assertEquals('" + pure(ours) + "', "
                    + producer + ");}", "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertFalse(raised.outcome.equals("ok"), "the unread let runs and raises: " + raised.outcome);
            Run noTable = run(backend, ctx, "x::RT", "{| assertEquals('" + pure(ours) + "', " + producer + ");}",
                    "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertFalse(noTable.outcome.equals("ok") || noTable.outcome.contains("rows underivable"),
                    "our rows' read raises at the step: " + noTable.outcome);
            assertFalse(noTable.verdicts.toString().contains("refereed"), noTable.verdicts.toString());
            Run worded = run(backend, ctx, "x::RT", "{| assertEquals('" + pure(overOtherRows(ours)) + "', " + producer
                    + ", 'the callers words');}", "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertTrue(worded.outcome.startsWith("AssertFailed") && worded.outcome.contains("the callers words")
                    && !worded.outcome.contains("diverged"), "the caller's message alone: " + worded.outcome);
            Run held = run(backend, ctx, "x::RT", "{| assertEquals('" + pure(ours) + "', " + producer
                    + ", 'the callers words');}", "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertEquals("ok", held.outcome, held.verdicts.toString());
            // a caller's message that RAISES where it runs: the assert holds, so the message is never read and the
            // body passes (the planner's lazy wrapper, as for any assert; the build's second audit, 2026-12-04)
            Run heldRaising = run(backend, ctx, "x::RT", "{| assertEquals('" + pure(ours) + "', " + producer
                    + ", parseInteger('x')->toString());}", "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertEquals("ok", heldRaising.outcome, heldRaising.verdicts.toString());
            // a caller's message lite cannot PLAN (where this database's dialect does not write a list's at() yet):
            // answered as the same message on any assert is -- a refusal refuses the body at planning, as itself (the
            // BE audit's finding 4, 2026-11-21); where it plans, it raises at run and the holding assert passes
            String unplannable = "[1, 2]->at(5)->toString()";
            Run onTheNode = run(backend, ctx, "x::RT", "{| assertEquals('" + pure(ours) + "', " + producer + ", "
                    + unplannable + ");}", "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            Run onAnyAssert = run(backend, ctx, "x::RT", "{| assertEquals('a', 'a', " + unplannable + ");}",
                    "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                    SQL_TEXT_DOOR);
            assertEquals(onAnyAssert.outcome, onTheNode.outcome, onTheNode.verdicts.toString());
        });
    }

    /** A golden over the firms' names, in lite's own spelling (the text ours was until the user's ruling "Okay we can delete the second PlanGen" build 3, which deleted every
     *  writer of it for tests: the corpus's door reads an SQL-text assert's rows, so any text with those rows is a
     *  golden). */
    private static final String GOLDEN = "SELECT \"t0\".NAME AS \"name\" FROM FIRM AS \"t0\"";

    /** How many statements a run sent that read the firms' rows: an SQL-text assert's rows read, sent on the body's
     *  session as any side's (the stub referee replays the golden on its own connection, which records nothing). Until
     *  the one-seam program's build 1 and its audit (2026-12-04) counted by the statement origin the door labelled them
     *  with, REFEREE_OURS, deleted with the door's census labels. */
    private static long oursRead(Run run) {
        // a SELECT of its own: a plan handle's statement carries the plan's SQL text as a literal
        return run.statements.stream().map(st -> st.strip().toUpperCase(java.util.Locale.ROOT))
                .filter(st -> st.startsWith("SELECT") && st.contains("FROM FIRM")).count();
    }

    /** How many times a run told the foreign-dialect decline of its one engine-text assert in {@code dialect}. */
    private static long declinedOnce(Run run, String dialect) {
        return run.verdicts.stream().filter(v -> v.contains("declined foreign-dialect:" + dialect)).count();
    }

    /** The corpus's door, as the corpus's harness admits a body (the one-seam program's build 1, 2026-12-04): its
     *  asserts on legend-engine's SQL text recognised and handed to the edge ({@code compat.SqlTextAtTheDoor}), after
     *  the print rule's marks. Until build 1 the harness's options installed the old SQL-text arm, which judged such an
     *  assert inside the planner, so these tests ran their bodies as written. */
    private static final java.util.function.UnaryOperator<TypedQuery> SQL_TEXT_DOOR =
            q -> UPSTREAMS.admittedBody(q, com.legend.compat.Harness.CORPUS);

    /** Another spelling of {@code sql}, the same rows: its leading keyword's case flipped (lite's {@code SELECT} since
     *  A2, 2026-11-19, CP-4; legend-engine's {@code select} until then). */
    private static String respelled(String sql) {
        return (sql.startsWith("SELECT") ? "select" : "SELECT") + sql.substring("select".length());
    }

    /** {@code sql} over other rows: its root relation filtered to one key. */
    private static String overOtherRows(String sql) {
        return sql + " where " + rootAlias(sql) + ".ID = 1";
    }

    /** The root relation's alias in {@code sql}: lite's {@code "t0"} since A2 (2026-11-19), legend-engine's
     *  {@code "root"} until then. */
    private static String rootAlias(String sql) {
        return sql.contains("\"root\"") ? "\"root\"" : "\"t0\"";
    }

    /** M10c item 12: a GRAPH FRAME -- a frame whose query is a graph fetch and its serialize -- planned on the program
     *  road (its eager run the same statement as the walk's): inline, let-bound, and the corpus's executeLegendQuery
     *  with its parameters bound from the pairs, read in a filter and in a graph tree's qualifier argument (the
     *  product's binding site reads a tree's arguments since this item: the XStore milestoning bodies); holding and
     *  failing, parity under both judges. The goldens are read off a run. */
    @ParameterizedTest
    @MethodSource("backends")
    void graphFramePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String gf = "meta::pure::graphFetch::execution::graphFetch(#{x::Firm{name}}#)"
                + "->meta::pure::graphFetch::execution::serialize(#{x::Firm{name}}#)";
        String tagged = "meta::pure::graphFetch::execution::graphFetch(#{x::Firm{tagged($s)}}#)"
                + "->meta::pure::graphFetch::execution::serialize(#{x::Firm{tagged($s)}}#)";
        String inline = "let r = meta::pure::router::execute(|x::Firm.all()->" + gf + ", x::M, x::RT.runtimeValue, []);";
        String letBound = "let func = {|x::Firm.all()->" + gf + "}; let r = meta::pure::router::execute($func, x::M,"
                + " x::RT.runtimeValue, []);";
        // the corpus's executeLegendQuery as the compatibility door plans it since part B's B8b (2026-11-30): its query,
        // the pairs bound as lets inside it (ExecuteChainAssembly.prepareLegendQuery), run by execute with the empty
        // mapping sentinel, the frame read for its value (edge.UpstreamPrints; legend-engine's json builder printed at
        // the edge). Until then the string entry itself was planned here, its envelope composed in SQL
        String sentinel = "^meta::pure::mapping::Mapping(name = ''), ^meta::core::runtime::Runtime(), []);";
        String filtered = "let r = meta::pure::router::execute({|let n = 'Acme'; x::Firm.all()->filter(f|$f.name == $n)->"
                + gf + "->from(x::M, x::RT.runtimeValue);}, " + sentinel;
        String qualified = "let r = meta::pure::router::execute({|let s = '!'; x::Firm.all()->" + tagged
                + "->from(x::M, x::RT.runtimeValue);}, " + sentinel;
        for (var c : List.of(java.util.Map.entry(inline, "$r.values->toOne()"),
                java.util.Map.entry(letBound, "$r.values->toOne()"), java.util.Map.entry(filtered, "$r.values->toOne()"),
                java.util.Map.entry(qualified, "$r.values->toOne()"))) {
            // the qualified frame's golden read off an assert's failure (the body answering the frame's value alone is
            // not planned: a serialize leaf over a whole variable)
            String golden = c.getKey() == qualified ? actualOf(backend, ctx, "x::RT", c.getKey(), c.getValue(), FIRM_ROWS)
                    : text(run(backend, ctx, "x::RT", "{| " + c.getKey() + " " + c.getValue() + ";}",
                            "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST));
            assertTrue(golden.contains(c.getKey() == qualified ? "Acme!" : "Acme"), "the value bound: " + golden);
            for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
                Run held = assertParity(backend, ctx, "x::RT", "{| " + c.getKey() + " assertEquals('" + pure(golden)
                        + "', " + c.getValue() + ");}", "select count(*) from FIRM", FIRM_ROWS, mode);
                assertEquals("ok", held.outcome, mode + ": " + c.getKey());
                Run failed = assertParity(backend, ctx, "x::RT", "{| " + c.getKey() + " assertEquals('" + pure(golden)
                        + "x', " + c.getValue() + ");}", "select count(*) from FIRM", FIRM_ROWS, mode);
                assertTrue(failed.outcome.startsWith("AssertFailed"), mode + ": " + failed.outcome);
            }
        }
        // the corpus's executeLegendQuery THROUGH THE DOOR (edge.UpstreamPrints.marked, part B's B8, 2026-11-30): its
        // query run by the frame above, legend-engine's json builder printed at the edge around the serialize's text and
        // judged under both judges (the final audit of B8: the two cases above are the frame the door writes, written by
        // hand; these are the door's own rewrite of the string entry). The golden is read off the door's own failing
        // assert, as actualOf reads one: a serialize of one object is that object in legend-engine's json builder
        // ({"values":{"name":"Acme"}}, the corpus's testParametrizedEnumFilter's golden's shape), where the frame's
        // toOne() read above answers it as a list
        String filteredEntry = "let func = {n: String[1]|x::Firm.all()->filter(f|$f.name == $n)->" + gf + "->from(x::M,"
                + " x::RT.runtimeValue)}; let r = meta::legend::executeLegendQuery($func, [pair('n', 'Acme')],"
                + " ^meta::pure::runtime::ExecutionContext(), []);";
        String qualifiedEntry = "let func = {s: String[1]|x::Firm.all()->" + tagged + "->from(x::M, x::RT.runtimeValue)};"
                + " let r = meta::legend::executeLegendQuery($func, [pair('s', '!')],"
                + " ^meta::pure::runtime::ExecutionContext(), []);";
        for (var d : List.of(java.util.Map.entry(filteredEntry, "Acme"), java.util.Map.entry(qualifiedEntry, "Acme!"))) {
            String read = assertParity(backend, ctx, "x::RT", "{| " + d.getKey() + " assertEquals('none', $r);}",
                    "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                    com.legend.compat.UpstreamPrints::marked).outcome;
            java.util.regex.Matcher actual = java.util.regex.Pattern.compile("actual: \"((?:[^\"\\\\]|\\\\.)*)\"")
                    .matcher(read);
            assertTrue(actual.find(), read);
            String builder = actual.group(1).replace("\\\"", "\"").replace("\\\\", "\\");
            assertTrue(builder.startsWith("{\"builder\":{\"_type\":\"json\"},\"values\":")
                    && builder.contains(d.getValue()), "legend-engine's json builder around the value bound: " + builder);
            for (com.legend.testplan.PlanningOptions.JudgeMode mode : List.of(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE)) {
                Run held = assertParity(backend, ctx, "x::RT", "{| " + d.getKey() + " assertEquals('" + pure(builder)
                        + "', $r);}", "select count(*) from FIRM", FIRM_ROWS, mode, com.legend.compat.UpstreamPrints::marked);
                assertEquals("ok", held.outcome, mode + ": " + d.getKey());
                Run failed = assertParity(backend, ctx, "x::RT", "{| " + d.getKey() + " assertEquals('" + pure(builder)
                        + "x', $r);}", "select count(*) from FIRM", FIRM_ROWS, mode, com.legend.compat.UpstreamPrints::marked);
                assertTrue(failed.outcome.startsWith("AssertFailed"), mode + ": " + failed.outcome);
            }
        }
        // two frames over ONE lambda with different pairs, each read: upstream reads each frame with its own binding;
        // the walk's frames shared one environment's query lets (`$r1` read '?': the walk's defect, the item's audit
        // F1) -- refused by name by the class rule, the walk that ran it deleted (2026-11-06)
        String twice = "let func = {s: String[1]|x::Firm.all()->" + tagged + "->from(x::M, x::RT.runtimeValue)};"
                + " let r1 = meta::legend::executeLegendQuery($func, [pair('s', '!')],"
                + " ^meta::pure::runtime::ExecutionContext(), []);"
                + " let r2 = meta::legend::executeLegendQuery($func, [pair('s', '?')],"
                + " ^meta::pure::runtime::ExecutionContext(), []);";
        assertNull(BodyClass.of(typed(ctx, "{| " + twice + " assertEquals('x', $r1); assertEquals('y', $r2);}"),
                "x::RT", true), "refused by the class rule");
        // the string entry's text itself, which no door took off: legend-engine's json builder, refused by name on
        // every door (part B's B8b, 2026-11-30: printed at the edge where a test reads it)
        Run envelope = run(backend, ctx, "x::RT", "{| let func = {n: String[1]|x::Firm.all()->filter(f|$f.name == $n)->"
                + gf + "->from(x::M, x::RT.runtimeValue)}; let r = meta::legend::executeLegendQuery($func,"
                + " [pair('n', 'Acme')], ^meta::pure::runtime::ExecutionContext(), []); assertEquals('x', $r);}",
                "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertTrue(envelope.outcome.contains("executeLegendQuery's result is legend-engine's JSON"), envelope.outcome);
        // the PRODUCT's door: a query whose graph tree reads a let -- planned (an unbound variable before this item)
        typed(ctx, "{| let s = '!'; x::Firm.all()->" + tagged + ";}").plan("x::RT");
    }

    /** M10c item 11: a from()'s INLINE TEST DATA in a let a frame then runs -- the corpus's spelling (a runtime copied
     *  with {@code testDataSetupCsv}, a lambda whose from() names it, the frame executing the lambda): the test door
     *  seeds the let's sources before it, as the walk establishes them, and the frame reads the seeded rows; parity
     *  under the host judge, the seed statements included. */
    @ParameterizedTest
    @MethodSource("backends")
    void inlineSeedFramePrograms(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String seeded = "let runtime = x::testRuntime(); let cs = $runtime.connectionStores->at(0);"
                + " let c = $cs.connection->cast(@meta::external::store::relational::runtime::TestDatabaseConnection);"
                + " let rtd = ^$runtime(connectionStores = ^$cs(connection = ^$c(testDataSetupCsv ="
                + " 'default\\nFIRM\\nID,NAME\\n1,Acme\\n2,Bolt\\n3,Cyl\\n-----\\n')));"
                + " let func = {|x::Firm.all()->project([f|$f.name], ['name'])->from(x::M, $rtd)};"
                + " let r = meta::pure::router::execute($func, x::M, x::RT.runtimeValue, []);";
        for (String body : List.of(
                "{| " + seeded + " assertSize($r.values.rows, 3);}",
                "{| " + seeded + " assertEquals(['Acme', 'Bolt', 'Cyl'], $r.values.rows.values->sort());}",
                "{| " + seeded + " assertSize($r.values.rows, 2);}")) {
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST);
            assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE);
        }
        Run held = run(backend, ctx, "x::RT", "{| " + seeded + " assertSize($r.values.rows, 3);}",
                "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", held.outcome, "the frame reads the seeded rows: " + held.statements);
        String rtd = "let runtime = x::testRuntime(); let cs = $runtime.connectionStores->at(0);"
                + " let c = $cs.connection->cast(@meta::external::store::relational::runtime::TestDatabaseConnection);"
                + " let rtd = ^$runtime(connectionStores = ^$cs(connection = ^$c(testDataSetupCsv ="
                + " 'default\\nFIRM\\nID,NAME\\n1,Acme\\n2,Bolt\\n3,Cyl\\n-----\\n')));";
        // the frame's own query naming the inline data: seeded at the frame's let, then its eager run
        assertParity(backend, ctx, "x::RT", "{| " + rtd + " let r = meta::pure::router::execute(|x::Firm.all()->project("
                + "[f|$f.name], ['name'])->from(x::M, $rtd), x::M, x::RT.runtimeValue, []); assertSize($r.values.rows,"
                + " 3);}", "select count(*) from FIRM", FIRM_ROWS, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        // the walk's, by name: a let-bound query whose kind is planned another way (an object built, read through the
        // let since this item), a seeded let after an assert (the seeds' order
        // against the fused statement and the open script, B1), an assert holding the inline data itself
        for (String stays : List.of(
                "{| " + rtd + " let func = {|x::Firm.all()->project([f|^x::Firm(name = $f.name).name], ['name'])"
                        + "->from(x::M, $rtd)}; let r = meta::pure::router::execute($func, x::M, x::RT.runtimeValue, []);"
                        + " assert(true);}",
                "{| let r0 = " + EXECUTE + "; assertSize($r0.values.rows, 2); " + seeded
                        + " assertSize($r.values.rows, 3);}",
                "{| " + rtd + " let r = " + EXECUTE + "; assertEquals(3, x::Firm.all()->project([f|$f.name], ['name'])"
                        + "->from(x::M, $rtd)->size());}")) {
            assertNull(BodyClass.of(typed(ctx, stays), "x::RT", true), "the walk's: " + stays);
        }
    }

    /** M10c item 10: an engine-text assert in a SYSTEM-ROUTED body (the body's one store read the system store's, the
     *  producer's query a routine argument). REFUSED BY NAME AT PLANNING since the one-seam program's build 1
     *  (2026-12-04), nothing sent: the corpus's door hands the assert to its edge with our rows a side the verdict step
     *  carries, and that side reads the user's tables on the body's own session while the program runs on the system
     *  database -- two targets, which a verdict step's sides cannot span: a deliberate limit, its sentence its own
     *  (TestPlanner; the orchestrator's ruling on the build's audit, 2026-12-04). The old arm
     *  planned its appeal apart, on the body's environment, and held: its text equal, its rows agreeing under another
     *  spelling (MATCH), its rows diverging failing -- for a producer's text and for a plan handle's SQL read through
     *  a navigation. The shape is listed in build 1's record as one the build leaves refused (no corpus test on either
     *  lane changed verdict). Each body is system-routed as written. */
    @ParameterizedTest
    @MethodSource("backends")
    void systemRoutedEngineTextPrograms(TestBackend backend) throws Exception {
        inCompatibilityMode(() -> systemRoutedEngineTextProgramsBody(backend));
    }

    private void systemRoutedEngineTextProgramsBody(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        run(backend, ctx, "x::RT", "{| assertEquals('M', x::M.name);}", "select count(*) from FIRM", FIRM_ROWS);
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        String ours = GOLDEN;   // our own text until build 3 of the one-edition program (2026-12-04): no door writes it since
        String equal = "{| assertEquals('M', x::M.name); assertEquals('" + pure(ours) + "', " + producer + ");}";
        String appealed = "{| assertEquals('M', x::M.name); assertEquals('"
                + pure(respelled(ours)) + "', " + producer + ");}";
        String diverged = "{| assertEquals('M', x::M.name); assertEquals('" + pure(overOtherRows(ours))
                + "', " + producer + ");}";
        // our text a side the step reads (item 8: a plan handle's SQL through a navigation over the plan's rows)
        String planLet = "let p = meta::pure::executionPlan::executionPlan(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, x::RT.runtimeValue, []);";
        String nav = "$p.rootExecutionNode.executionNodes->at(0)->cast(@meta::relational::mapping::SQLExecutionNode)"
                + ".sqlQuery->toOne()";
        // the plan's SQL read off a body answering the navigation until build 3 of the one-edition program (2026-12-04):
        // a plan handle is refused by name since but where the door reads its query's rows (register S427)
        String planSql = GOLDEN;
        String deferred = "{| assertEquals('M', x::M.name); " + planLet + " assertEquals('" + pure(planSql) + "', "
                + nav + ");}";
        String deferredAppealed = "{| assertEquals('M', x::M.name); " + planLet + " assertEquals('"
                + pure(respelled(planSql)) + "', " + nav + ");}";
        String deferredDiverged = "{| assertEquals('M', x::M.name); " + planLet + " assertEquals('"
                + pure(overOtherRows(planSql)) + "', " + nav + ");}";
        for (String body : List.of(equal, appealed, diverged, deferred, deferredAppealed, deferredDiverged)) {
            // (typed in legend-pure's edition, as the corpus's door types these bodies and run() plans them: lite's
            // edition refuses executionPlan where it is typed since build 3 of the one-edition program's commit Y,
            // 2026-12-04, pending the user's word)
            assertTrue(BodyClass.systemRouted(com.legend.testing.EdgeDoors.PURE.typed(typed(ctx, body)), "x::RT"),
                    "system-routed: " + body);
            Run refused = run(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST, SQL_TEXT_DOOR);
            assertTrue(refused.refused() != null && refused.refused().startsWith("NotImplementedException: the program"
                    + " road does not plan this body: an assert judged at the edge in a body routed to the system store"
                    + " is not judged -- the rows it reads are the user's tables"),
                    "refused by name at planning: " + body + " -> " + refused.refused());
            assertEquals(0, refused.moved, "the router moved nothing: " + body);
            assertEquals(List.of(), refused.statements, "nothing sent: " + body);
        }
    }

    /** A JSON source over a class the query maps from (a Pure mapping's source), its connection built in the body
     *  (the model store's class as legend-engine's model declares it). */
    private static final String JSON = """
            Class meta::external::store::model::ModelStore { }
            Class m::Raw { name: String[1]; }
            Class m::P { name: String[1]; }
            ###Mapping
            Mapping m::MM ( *m::P: Pure { ~src m::Raw name: $src.name } )
            """;

    /** The base's behaviour for a JSON source URL's template on an assert's side, pinned as build 2A leaves it (the
     *  URL rule, a commit of its own on claude/build-2b-url-f4703r, moves it on purpose): a body-level let read only by
     *  the URL's {@code ${n}} is written in, so the side reads its one row; a name no let binds stays as written, and
     *  the side reads none. */
    @ParameterizedTest
    @MethodSource("backends")
    void aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(backend.withStorelessRuntime(JSON));
        java.util.function.Function<String, String> side = name -> "m::P.all()->from(m::MM,"
                + " ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore(element ="
                + " ^meta::external::store::model::ModelStore(), connection ="
                + " ^meta::external::store::model::JsonModelConnection(class = m::Raw,"
                + " url = 'data:application/json,[{\"name\":\"${" + name + "}\"}]'))))->filter(p|$p.name == 'b')->size()";
        Run held = run(backend, ctx, RT, "{| let n = 'b'; assertEquals(1, " + side.apply("n") + ");}", "select 1",
                List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", held.outcome, "the side writes in the body's let: " + held.verdicts + " / " + held.refused);
        Run asWritten = run(backend, ctx, RT, "{| let n = 'b'; assertEquals(0, " + side.apply("m") + ");}", "select 1",
                List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", asWritten.outcome, "a name no let binds stays as written: " + asWritten.verdicts + " / "
                + asWritten.refused);
    }

    /** The one-seam program's build 2 (2026-12-04): a side keeps every let its inliner consumed, read or not, as on the
     *  base (a statement keeps the ones it reads), and a kept let that the side does not read moves no answer -- here
     *  one named like the filter's own parameter, which the resolver's bindings meet: the verdict is the side's as
     *  written, on every backend, held and failed. (The two let rules differ observably only where a JSON source URL's
     *  template reads a let, the URL template rule's, 2B.) */
    @ParameterizedTest
    @MethodSource("backends")
    void aSidesUnreadLetNamedLikeItsLambdasParameterMovesNoAnswer(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        Run held = run(backend, ctx, "x::RT", "{| let f = 'Bolt'; assertEquals(1, ['Acme', 'Bolt']->filter(f|$f =="
                + " 'Acme')->size());}", "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", held.outcome, held.verdicts + " / " + held.refused);
        Run failed = run(backend, ctx, "x::RT", "{| let f = 'Acme'; assertEquals(2, ['Acme', 'Bolt']->filter(f|$f =="
                + " 'Acme')->size());}", "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertTrue(failed.outcome.startsWith("AssertFailed"), failed.outcome + " / " + failed.refused);
    }

    /** The one-seam program's build 2 and its audit (2026-12-04): a literal side (literals joined) is prepared by the
     *  planner's one preparation as written and computed where the verdict batch computes the body's sides (its
     *  {@code concat('a', 'b')}), the host judge comparing; the verdict holds or fails as written. (Named until the
     *  audit for a check it did not exercise: the planner's refusal after inlining has nothing to refuse here.) */
    @ParameterizedTest
    @MethodSource("backends")
    void aLiteralSideIsComputedInTheVerdictBatchAndJudgedAsWritten(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        Run held = run(backend, ctx, "x::RT", "{| assertEquals('ab', 'a' + 'b');}", "select 1", List.of(),
                com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", held.outcome, held.verdicts.toString());
        assertTrue(held.statements.stream().anyMatch(s -> s.contains("concat('a', 'b')")),
                "the side computed in the verdict batch: " + held.statements);
        Run failed = run(backend, ctx, "x::RT", "{| assertEquals('abc', 'a' + 'b');}", "select 1", List.of(),
                com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertTrue(failed.outcome.startsWith("AssertFailed"), failed.outcome);
    }

    /** The planner's refusal after inlining (register S427), at the one place a side reaches it: a side that calls a
     *  function whose value the core does not compute BELOW another call (a plan text's length, which no fold accepts
     *  and no root check meets) is refused by its sentence where the side is prepared, nothing sent. The one-seam
     *  program's build 2 and its audit, 2026-12-04. */
    @ParameterizedTest
    @MethodSource("backends")
    void aSidesNestedPlanTextIsRefusedByThePreparation(TestBackend backend) throws Exception {
        inCompatibilityMode(() -> {
            ModelContext ctx = Compiler.compileModel(frameModel(backend));
            Run refused = run(backend, ctx, "x::RT", "{| assertEquals(5, meta::relational::functions::sqlstring"
                    + "::toSQLString(|x::Firm.all()->project([f|$f.name], ['name']), x::M,"
                    + " meta::relational::runtime::DatabaseType.H2, [])->length());}", "select 1", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.HOST);
            String said = refused.refused + " " + refused.outcome;
            assertTrue(said.contains(com.legend.builtin.NativeFn.NOT_A_USERS_TO_CALL), said);
        });
    }

    /** A let read by name inside a quantified assert ({@code forAll} over a written list whose lambda is an assert:
     *  unrolled, each element bound to the lambda's parameter and the caller's lets kept before it,
     *  {@code AssertConditions.unrolledElement}): each element's side keeps reading the let, the verdict the let's. The
     *  one-seam program's build 2 and its audit, 2026-12-04 (a side keeps only the lets it reads). */
    @ParameterizedTest
    @MethodSource("backends")
    void aLetReadInAQuantifiedAssertIsKept(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        Run held = run(backend, ctx, "x::RT", "{| let k = 'A'; ['Acme', 'Abc']->forAll(n | assertEquals(true,"
                + " $n->startsWith($k)));}", "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", held.outcome, held.verdicts + " / " + held.refused);
        Run failed = run(backend, ctx, "x::RT", "{| let k = 'B'; ['Acme', 'Abc']->forAll(n | assertEquals(true,"
                + " $n->startsWith($k)));}", "select 1", List.of(), com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertTrue(failed.outcome.startsWith("AssertFailed"), failed.outcome + " / " + failed.refused);
    }

    /** M10c item 8: an engine-text assert whose OUR text a side the plan runs -- a plan handle's SQL read through a
     *  navigation (inline, through a let), a staged routine's text under {@code replace} -- RECOGNISED AT THE CORPUS'S
     *  DOOR since the one-seam program's build 1 (2026-12-04, {@link #SQL_TEXT_DOOR}): the golden against our rows, the
     *  rows leg one statement under its origin; the rows agreeing under another spelling hold (MATCH), diverging rows
     *  fail with the referee's sentence; a side that is no text by its type is the generic equality, no rows read; a
     *  golden the plan reads (no constant) claimed as one. One shape the door does not recognise is listed: legend-engine's
     *  H2-compatible assert over a plan handle's SQL bound by a let, which the product compares as two texts (build 1's
     *  record). Until build 1 the old arm judged each inside the planner, an equal text with no replay. */
    @ParameterizedTest
    @MethodSource("backends")
    void deferredTextPrograms(TestBackend backend) throws Exception {
        inCompatibilityMode(() -> deferredTextProgramsBody(backend));
    }

    private void deferredTextProgramsBody(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        String planLet = "let p = meta::pure::executionPlan::executionPlan(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, x::RT.runtimeValue, []);";
        String nav = "$p.rootExecutionNode.executionNodes->at(0)->cast(@meta::relational::mapping::SQLExecutionNode)"
                + ".sqlQuery->toOne()";
        // the plan's SQL and our text, each read off a body answering it until build 3 of the one-edition program
        // (2026-12-04, the user's ruling "Okay we can delete the second PlanGen"): neither is written for a test since
        // (register S427), and the door reads the rows of the query behind either, so a fixed golden stands for both
        String planSql = GOLDEN;
        String producer = "meta::relational::functions::sqlstring::toSQLString(|x::Firm.all()->project([f|$f.name],"
                + " ['name']), x::M, meta::relational::runtime::DatabaseType.H2, [])";
        String ours = GOLDEN;
        String replaced = ours.replace(rootAlias(ours), "\"r\"");
        assertTrue(!ours.equals(replaced), ours);
        String replace = "->replace('" + rootAlias(ours) + "', '\"r\"')";
        com.legend.testplan.PlanningOptions.JudgeMode host = com.legend.testplan.PlanningOptions.JudgeMode.HOST;
        // the text equal: decided by the rows (build 1: no text of ours compared), the rows leg one statement
        for (String equal : List.of(
                "{| " + planLet + " assertEquals('" + pure(planSql) + "', " + nav + ");}",
                "{| " + planLet + " let s = " + nav + "; assertEquals('" + pure(planSql) + "', $s);}",
                "{| assertEquals('" + pure(replaced) + "', " + producer + replace + ");}",
                "{| meta::relational::functions::asserts::assertSameSQL('" + pure(replaced) + "', " + producer
                        + replace + ");}")) {
            Run moved = assertParity(backend, ctx, "x::RT", equal, "select count(*) from FIRM", FIRM_ROWS, host,
                    SQL_TEXT_DOOR);
            assertEquals("ok", moved.outcome, "the text equal holds: " + equal);
            assertEquals(1, oursRead(moved), "our rows read by one statement: "
                    + moved.statements);
            assertTrue(moved.verdicts.toString().contains("refereed MATCH"), moved.verdicts.toString());
        }
        // NOT RECOGNISED AT THE DOOR (build 1's record lists it): legend-engine's H2-compatible assert over a plan
        // handle's SQL bound by a let -- the product would compare the two texts, lite's own plan SQL among them:
        // refused by name since build 3 of the one-edition program (2026-12-04, register S427). PINNED BEFORE: "ok",
        // the product's comparison of the two texts (lite's plan SQL equal to the golden), and no referee verdict
        Run unclaimed = run(backend, ctx, "x::RT", "{| " + planLet + " let s = " + nav
                + "; meta::relational::functions::sqlQueryToString::h2::assertEqualsH2Compatible('legacy', '"
                + pure(planSql) + "', $s);}", "select count(*) from FIRM", FIRM_ROWS, host, SQL_TEXT_DOOR);
        assertTrue(String.valueOf(unclaimed.outcome).contains("are not a user's to call"), unclaimed.outcome);
        assertFalse(unclaimed.verdicts.toString().contains("refereed"), unclaimed.verdicts.toString());
        // the text differing, the rows agreeing: the referee says MATCH
        Run matched = assertParity(backend, ctx, "x::RT", "{| assertEquals('" + pure(ours) + "', " + producer
                + replace + ");}", "select count(*) from FIRM", FIRM_ROWS, host, SQL_TEXT_DOOR);
        assertEquals("ok", matched.outcome, "the rows agree: the assert holds");
        assertTrue(matched.verdicts.toString().contains("refereed MATCH"), matched.verdicts.toString());
        Run planMatched = assertParity(backend, ctx, "x::RT", "{| " + planLet + " assertEquals('"
                + pure(respelled(planSql)) + "', " + nav + ");}",
                "select count(*) from FIRM", FIRM_ROWS, host, SQL_TEXT_DOOR);
        assertEquals("ok", planMatched.outcome, "the plan's rows agree: the assert holds");
        // the rows differing: the referee's sentence fails the assert
        Run diverged = assertParity(backend, ctx, "x::RT", "{| " + planLet + " assertEquals('"
                + pure(overOtherRows(planSql)) + "', " + nav + ");}", "select count(*) from FIRM",
                FIRM_ROWS, host, SQL_TEXT_DOOR);
        assertTrue(diverged.outcome.startsWith("AssertFailed") && diverged.outcome.contains("diverged"),
                diverged.outcome);
        // a side behind a plan handle that is no text by its type: legend-engine's plan read, refused by name since
        // build 3 of the one-edition program (2026-12-04, register S427), no rows read. PINNED BEFORE: "ok", the
        // generic equality of the plan's node count (1), with no rows read
        Run counted = run(backend, ctx, "x::RT", "{| " + planLet + " assertEquals(1,"
                + " $p.rootExecutionNode.executionNodes->size());}", "select count(*) from FIRM", FIRM_ROWS, host,
                SQL_TEXT_DOOR);
        assertTrue(String.valueOf(counted.outcome).contains("are not a user's to call"), counted.outcome);
        assertEquals(0, oursRead(counted), "no rows read for a side that is no text: "
                + counted.statements);
        // a golden that is no constant (a plan's SQL read by a let): the golden would be a side the step reads, lite's
        // own plan SQL as a value -- refused by name at planning since build 3 of the one-edition program (2026-12-04,
        // register S427), nothing judged. PINNED BEFORE: claimed at the door, the golden a side the step read, our rows
        // the carried side's -- "ok" with the referee's MATCH, under the producer's text and under its replace
        for (String noConstant : List.of(
                "{| " + planLet + " let g = " + nav + "; assertEquals($g, " + producer + ");}",
                "{| " + planLet + " let g = " + nav + "; assertEquals($g, " + producer + replace + ");}")) {
            Run refused = run(backend, ctx, "x::RT", noConstant, "select count(*) from FIRM", FIRM_ROWS, host,
                    SQL_TEXT_DOOR);
            String said = refused.refused() != null ? refused.refused() : refused.outcome;
            assertTrue(String.valueOf(said).contains("are not a user's to call"), "refused by name: " + noConstant
                    + " -> " + said);
            assertFalse(refused.verdicts.toString().contains("refereed"), refused.verdicts.toString());
        }
        // under the database judge the edge's style plans the host's alone (A4): the same answers
        for (var c : List.of(
                java.util.Map.entry("{| " + planLet + " assertEquals('" + pure(planSql) + "', " + nav + ");}", "ok"),
                java.util.Map.entry("{| assertEquals('" + pure(replaced) + "', " + producer + replace + ");}", "ok"),
                java.util.Map.entry("{| assertEquals('" + pure(ours) + "', " + producer + replace + ");}", "ok"),
                java.util.Map.entry("{| " + planLet + " assertEquals('" + pure(overOtherRows(planSql)) + "', " + nav
                        + ");}", "AssertFailed"))) {
            Run inRow = assertParity(backend, ctx, "x::RT", c.getKey(), "select count(*) from FIRM", FIRM_ROWS,
                    com.legend.testplan.PlanningOptions.JudgeMode.DATABASE, SQL_TEXT_DOOR);
            assertTrue(inRow.outcome.startsWith(c.getValue()), c.getKey() + " -> " + inRow.outcome);
        }
    }

    /** {@code body} is a moved class's, yet its judge's planner refuses it by a named rule: the router refuses the body
     *  by name at planning and sends nothing (it walked until the walk was deleted, 2026-11-06). */
    private static void assertWalkedAlike(TestBackend backend, ModelContext ctx, String runtime, String body,
            String check, List<String> setup, com.legend.testplan.PlanningOptions.JudgeMode mode) throws Exception {
        assertNotNull(BodyClass.of(typed(ctx, body), runtime, true), "the body is a moved class's: " + body);
        Run routed = run(backend, ctx, runtime, body, check, setup, mode);
        assertTrue(routed.outcome.startsWith("NotImplementedException: the program road does not plan this body"),
                "refused by name: " + body + " -> " + routed.outcome);
        assertEquals(0, routed.moved, "the router moved nothing: " + body);
        assertEquals(List.of(), routed.statements, "nothing sent while the router planned and refused: " + body);
        assertEquals(0, routed.sent(), "nothing sent on any session while the router planned and refused: " + body);
    }

    /** A text as a Pure string literal's body. */
    private static String pure(String text) {
        return text.replace("\\", "\\\\").replace("'", "\\'");
    }

    // (productText, the one text a producer answered in a test body at the corpus's door, read off an assert that
    // could not hold: deleted 2026-12-04 with legend-engine's plan and SQL texts for tests, the one-edition program's build 3 (the user's ruling
    // "Okay we can delete the second PlanGen") -- every door refuses toSQLString by name, register S427; the goldens are
    // a fixed text, GOLDEN, whose rows the door's referee replays)
    /** The text {@code expr} evaluates to after {@code lets} on the program road, read off the failure of an assert
     *  that cannot hold (lite's sentence's actual, after its last {@code , got }, JSON-unquoted): a golden the walk
     *  read off a body answering {@code expr} alone until it was deleted (2026-11-06), where neither the router nor the
     *  product's door answers that value as a body's answer. */
    private static String actualOf(TestBackend backend, ModelContext ctx, String runtime, String lets, String expr,
            List<String> setup) throws Exception {
        Run run = run(backend, ctx, runtime, "{| " + lets + " assertEquals('no such text', " + expr + ");}",
                "select count(*) from FIRM", setup, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        // lite's own sentence (the user's judge model, 2026-11-17): the actual after its last ", got ", JSON-quoted; on
        // the edge's run (a body binding legend-engine's plan handle) legend-pure's, after "\nactual:   ", %r-quoted
        // (census C1, 2026-11-17: the edge's style and its hook write legend-pure's words together)
        // (B3 step 3, 2026-11-24: the catalog's ", actual: ", legend-pure's frame on one line)
        String marker = run.outcome.contains("\nactual:   ") ? "\nactual:   "
                : run.outcome.contains(", actual: ") ? ", actual: " : ", got ";
        int from = run.outcome.lastIndexOf(marker);
        assertTrue(run.outcome.startsWith("AssertFailed") && from >= 0, "an assert's failure naming its actual: "
                + run.outcome);
        String shown = run.outcome.substring(from + marker.length());
        if (shown.startsWith("[") && shown.endsWith("]")) {
            shown = shown.substring(1, shown.length() - 1);   // a collection of the one text
        }
        char quote = marker.startsWith("\n") ? '\'' : '"';
        assertTrue(shown.length() >= 2 && shown.charAt(0) == quote && shown.charAt(shown.length() - 1) == quote,
                "one text: " + shown);
        StringBuilder text = new StringBuilder();
        for (int i = 1; i < shown.length() - 1; i++) {
            char ch = shown.charAt(i);
            if (ch == '\\' && i + 1 < shown.length() - 1) {
                char next = shown.charAt(++i);
                text.append(switch (next) {
                    case 'n' -> '\n';
                    case 't' -> '\t';
                    case 'r' -> '\r';
                    default -> next;
                });
            } else {
                text.append(ch);
            }
        }
        return text.toString();
    }

    /** The one text a body answered, read off the capture's rendering ({@code ... row[<text>] end}). */
    private static String text(Run run) {
        assertEquals("ok", run.outcome, "the body answering a text ran: " + run.statements);
        String answer = run.answer;
        int from = answer.indexOf(" row[");
        int to = answer.lastIndexOf("] end");
        assertTrue(from >= 0 && to > from, "one text answered: " + answer + " (" + run.verdicts + ")");
        return answer.substring(from + " row[".length(), to);
    }

    /** M9c: a frame's activity COMMENT is the trace stamp of its eager run on both roads -- the walk's frame holds the
     *  run's comment as a literal, the pre-planned frame a parameter the run's check step binds (R17 C4) -- so the
     *  sides' texts differ there by design and every other boundary is the same; the moved side carries the stamp
     *  as a bound parameter, never as text. */
    @ParameterizedTest
    @MethodSource("backends")
    void theActivityCommentIsTheRunsStamp(TestBackend backend) throws Exception {
        ModelContext ctx = Compiler.compileModel(frameModel(backend));
        // the comment is the run's id itself, 36 characters (D1.4, 2026-11-15: legend-engine's comment around it,
        // 62, is the edge's)
        String body = "{| let r = " + EXECUTE + "; assert($r.activities->at(0)->cast(@meta::relational::mapping::"
                + "RelationalActivity).comment->toOne()->contains('-'));"
                + " assertEquals(36, $r.activities->at(0)->cast(@meta::relational::mapping::RelationalActivity)"
                + ".comment->toOne()->length());}";
        Run moved = assertParity(backend, ctx, "x::RT", body, "select count(*) from FIRM", FIRM_ROWS,
                com.legend.testplan.PlanningOptions.JudgeMode.HOST);
        assertEquals("ok", moved.outcome);
        allRecorded(moved, body);
        assertFalse(moved.statements.stream().anyMatch(s -> STAMP_LITERAL.matcher(s).find()),
                "the moved side binds the comment, never spelling it: " + moved.statements);
    }

    /** The assert shapes the class admits and the host checks do not plan (M6's audit, S3 and N3): the router leaves
     *  the body on the walk, by a static rule ({@code AssertVerdicts.planHost} answers null before any side). */
    @ParameterizedTest
    @MethodSource("backends")
    void theAssertShapesTheHostChecksLeaveOnTheWalk(TestBackend backend) throws Exception {
        for (String body : List.of(
                // an instance test of a computed type (the walk's judgment would decline it after reading its side)
                "{| assertInstanceOf(1, type(2));}",
                // the identity of two values that are not elements
                "{| assertIs(1, 1);}",
                // a NESTED quantification (the engine's guard idiom): the walk unrolls it recursively; the planners
                // leave it (M10c item 5 plans the flat forms)
                "{| [1, 2]->map(i| [3]->map(j| assertEquals($i, $i))); true;}")) {
            ModelContext ctx = Compiler.compileModel(model(backend, false));
            assertEquals(BodyClass.ASSERT_PROGRAM, BodyClass.of(typed(ctx, body), RT, true), body);
            Run routed = run(backend, ctx, body, "select 1");
            // MOVED 2026-11-04 (the core program): each runs on the program road -- the nested quantification unrolled
            // recursively by the host's planner. An assert no arm plans (HostAsserts: NoRule's "not as a scalar")
            // refuses the body at planning, nothing run and no raise planned (the user's ruling of 2026-11-21, "D";
            // until then it raised at its turn, counted as a planned raise)
            assertMoved(backend, body, routed, 1, "the router moved the body: " + body + " -> " + routed.outcome);
        }
    }

    private static String model(TestBackend backend, boolean seeded) {
        if (!seeded) {
            return backend.withStorelessRuntime("");
        }
        return StorelessRuntime.declaring("", backend.type(),
                "specification: LocalH2 { testDataSetupSqls: [ 'create table if not exists seed_t(i int)',"
                        + " 'delete from seed_t', 'insert into seed_t values (1)' ]; };\n  auth: DefaultH2");
    }

    /** {@code q} as the execution door hands it to the router: each unread let the statement it binds. */
    private static TypedQuery unreadAsStatements(TypedQuery q) {
        return q.withBody(com.legend.planner.LetPlanner.unreadAsStatements(q.body(), q.resolved(), q.context()));
    }

    private static TypedQuery typed(ModelContext ctx, String body) {
        com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(body);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                        ? lf.body() : List.of(parsed);
        return Compiler.queryResolved(ctx, Compiler.resolveQuery(statements,
                new com.legend.model.ImportScope(List.of()), ctx));
    }

    /** {@code body} (a moved class's) run on the walk and on the router, each on a fresh database: every boundary
     *  observed the same. */
    private static void assertParity(TestBackend backend, String body, String check) throws Exception {
        assertParity(backend, Compiler.compileModel(model(backend, false)), RT, body, check, List.of());
    }

    /** {@code body} on {@code ctx} and {@code runtime}, each run on a fresh database the harness first sends
     *  {@code setup} to (a table a frame reads; the harness sends its own SQL, as every test harness does). */
    private static void assertParity(TestBackend backend, ModelContext ctx, String runtime, String body, String check,
            List<String> setup) throws Exception {
        assertParity(backend, ctx, runtime, body, check, setup, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    /** {@code body} (a moved class's under {@code mode}'s judge) run by the router on a fresh database: planned whole
     *  and run as one plan. Until 2026-11-06 it ran on the walk too, every boundary compared; the walk is deleted. */
    private static Run assertParity(TestBackend backend, ModelContext ctx, String runtime, String body, String check,
            List<String> setup, com.legend.testplan.PlanningOptions.JudgeMode mode) throws Exception {
        return assertParity(backend, ctx, runtime, body, check, setup, mode, java.util.function.UnaryOperator.identity());
    }

    /** {@link #assertParity(TestBackend, ModelContext, String, String, String, List,
     *  com.legend.testplan.PlanningOptions.JudgeMode)}, the typed body passed through {@code door} first: a
     *  compatibility door's rewrite ({@code edge.UpstreamPrints.marked}, part B's B8). */
    private static Run assertParity(TestBackend backend, ModelContext ctx, String runtime, String body, String check,
            List<String> setup, com.legend.testplan.PlanningOptions.JudgeMode mode,
            java.util.function.UnaryOperator<TypedQuery> door) throws Exception {
        assertNotNull(BodyClass.of(unreadAsStatements(door.apply(typed(ctx, body))), runtime, true),
                "the body is a moved class's under one judge: " + body);
        Run moved = run(backend, ctx, runtime, body, check, setup, mode, door);
        // BOTH plans the body once per judge, each alone (isolated BOTH, 2026-11-17); the edge's style one judge (A4)
        assertMoved(backend, body, moved, judgeFor(body, mode) == com.legend.testplan.PlanningOptions.JudgeMode.BOTH ? 2 : 1,
                "the router moved the body: " + body + " -> " + moved.outcome);
        return moved;
    }

    /** A body refused at planning on a database (null: on every one): its text holds {@code body}, its refusal opens
     *  {@code refusal}. */
    private record Refused(@com.legend.base.Nullable String database, String body, String refusal) {
    }

    /** THE BODIES THIS SUITE EXPECTS REFUSED AT PLANNING, each by name with its refusal (the user's ruling of
     *  2026-11-21, "D": a body lite cannot fully plan is refused before it runs; until then each was planned, the
     *  refusal raised at its turn). Stated, so a body a regression refuses fails, and so does one of these planned
     *  (the BE audit's finding 8, 2026-11-21: the check took any refusal). H2's are its dialect's list gaps. */
    private static final String LIST_GET = "DialectCapability: LIST_GET reached a dialect without a list encoding";
    private static final String UNNEST = "DialectCapability: UNNEST reached a dialect without an unnest placement";

    private static final List<Refused> REFUSED_AT_PLANNING = List.of(
            // H2's dialect holds no list encoding: a class instance compared reads its properties as a list
            new Refused("H2", "{| assertEq(^x::Lit(value=1), ^x::Lit(value=1));}", LIST_GET),
            new Refused("H2", "{| assertEquals(^x::Call(name='f', args=[^x::Lit(value=1), ^x::Lit(value=2)]), ^x::Call(name='f', args=[^x::Lit(value=1), ^x::Lit(value=2)]));}", LIST_GET),
            new Refused("H2", "{| assertEquals(^x::Call(name='f', args=[^x::Lit(value=1)]), ^x::Call(name='f', args=[^x::Lit(value=2)]));}", LIST_GET),
            new Refused("H2", "{| assertEquals(^x::Lit(value=1), ^x::Lit(value=1));}", LIST_GET),
            new Refused("H2", "{| assertEquals(list([^x::Lit(value=1), 'x']), list([^x::Lit(value=1), 'x']));}", LIST_GET),
            new Refused("H2", "{| assertNotEquals(^x::Lit(value=1), ^x::Lit(value=2));}", LIST_GET),
            new Refused("H2", "{| assertSameElements([^x::Lit(value=1), ^x::Lit(value=2)], [^x::Lit(value=2), ^x::Lit(value=1)]);}", LIST_GET),
            new Refused("H2", "{| let e = ^x::Key(k='c', v=3); x::assertSame($e, ^x::Key(k='c', v=4));}", LIST_GET),
            new Refused("H2", "{| x::assertSame(^x::Key(k='a', v=1), ^x::Key(k='a', v=2));}", LIST_GET),
            new Refused("H2", "{| x::assertSame(^x::Key(k='a', v=1), ^x::Key(k='b', v=1));}", LIST_GET),
            // and no unnest placement: a literal collection mapped, quantified or sorted
            new Refused("H2", "{| [1, -2]->forAll(x| assert($x > 0, 'positive'));}", UNNEST),
            new Refused("H2", "{| [1, -2]->map(x| assert($x > 0, 'positive'));}", UNNEST),
            new Refused("H2", "{| [1, 2, 3]->map(x| assert($x > 0, 'positive'));}", UNNEST),
            new Refused("H2", "{| [1, 2, 3]->map(x|$x * 2);}", UNNEST),
            new Refused("H2", "{| [1, 2]->forAll(x| assert($x > 0, 'positive'));}", UNNEST),
            new Refused("H2", "{| [1, 2]->map(x| assertFalse($x > 5, 'small'));}", UNNEST),
            new Refused("H2", "{| let n = 2; assertEquals(['a', 'b'], ['b', 'a']->sort()); assertEquals($n, 1 + 1);}", UNNEST),
            // on every database: a computed slice bound, and a lite defect (an assert native reaching the scalar
            // lowering), loud: each refused as itself (DB2's missing dialect, met by an engine-text body, went with the
            // engine-text programs: build 3 of the one-edition program, 2026-12-04)
            new Refused(null, "#->limit('1'->parseInteger())", "NotImplementedException: dynamic slicing bounds"),
            // (DB2's missing dialect: no longer refused at planning since the one-seam program's build 1, 2026-12-04 --
            // the corpus's door reads an SQL-text assert's rows and writes no text in the assert's dialect, so the one
            // body that met this row, engineTextPrograms's, fails in the harness's words instead)
            new Refused(null, "{| assertInstanceOf(1, type(2));}", "IllegalStateException: no scalar lowering registered"
                    + " for resolved overload 'meta::pure::functions::asserts::assertInstanceOf'"));

    /** The rows of {@link #REFUSED_AT_PLANNING} a body met in this run. */
    private static final java.util.Set<Refused> USED = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Every row of {@link #REFUSED_AT_PLANNING} names a body the class runs (the BE audit 2's nit 3, 2026-11-21: a
     *  dead row passed in silence). Checked when the whole class ran, never under a filter or a shard. */
    @org.junit.jupiter.api.AfterAll
    static void everyRefusedRowIsABodysRow() {
        String shards = System.getenv("TEST_TOTAL_SHARDS");
        if (System.getenv("TESTBRIDGE_TEST_ONLY") != null || shards != null && !shards.equals("1")) {
            return;
        }
        List<Refused> dead = REFUSED_AT_PLANNING.stream().filter(r -> !USED.contains(r)).toList();
        assertTrue(dead.isEmpty(), "a row no body meets: " + dead);
    }

    /** {@code run} of {@code body} on {@code backend}: refused at planning as {@link #REFUSED_AT_PLANNING} says, else
     *  PLANNED and moved {@code plans} times -- a body refused that the table does not name fails here (the BE audit's
     *  finding 8, 2026-11-21: this accepted any refusal, so a body a regression refused at planning passed every
     *  caller). */
    private static void assertMoved(TestBackend backend, String body, Run run, int plans, String message) {
        Refused expected = REFUSED_AT_PLANNING.stream().filter(r -> body.contains(r.body())
                && (r.database() == null || r.database().equals(backend.type().name()))).findFirst().orElse(null);
        if (expected != null) {
            USED.add(expected);
            assertRefusedAtPlanning(run, expected.refusal(), message);
            return;
        }
        assertNull(run.refused(), "planned, never refused at planning: " + message + " (refused: " + run.refused() + ")");
        assertEquals(plans, run.moved, message);
    }

    /** {@code run} refused at planning, its outcome the refusal itself and nothing run (the user's ruling of 2026-11-21,
     *  "D"), the refusal starting {@code refusal}. */
    private static void assertRefusedAtPlanning(Run run, String refusal, String message) {
        assertEquals(run.refused(), run.outcome, "a body refused at planning runs nothing: " + message);
        assertTrue(run.outcome.startsWith(refusal), message + ": " + run.outcome);
        assertEquals(0, run.verdicts.size(), "nothing ran, no assert reported: " + message + " " + run.verdicts);
    }

    /** {@code body}, a MIXED body (a statement on the graph's system database beside the body's own: per-statement
     *  routing, 2026-11-03), run by the router: planned whole and run as one plan. The system database is seeded
     *  first, so the run carries no once-per-graph seed. (It ran on the walk too until the walk was deleted,
     *  2026-11-06.) */
    private static void assertMixedParity(TestBackend backend, ModelContext ctx, String runtime, String body,
            String check, List<String> setup) throws Exception {
        run(backend, ctx, runtime, "{| assertEquals('M', x::M.name);}", check, setup);
        assertParity(backend, ctx, runtime, body, check, setup, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    /** A frame's trace stamp spelled as a literal (the run's comment, as the walk spelled it in the activity rows it
     *  registered after the run): the program binds the stamp as a parameter the run's check step binds (R17 C4; M9c)
     *  and never spells it. */
    private static final java.util.regex.Pattern STAMP_LITERAL =
            // the run's id as a literal, bare (the product's comment since D1.4, 2026-11-15) or in legend-engine's comment
            java.util.regex.Pattern.compile("'(-- \"executionTraceID\" : \")?[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}"
                    + "-[0-9a-f]{12}\"?'");

    /** @param statements the statements sent on the body's own connection, recorded there
     *  @param sent       every statement the run sent on any session, counted by exec by origin: {@link #allRecorded}
     *                    holds the recorded list whole (the follow-up audit, 2026-11-09: a system-routed body's
     *                    statements go to the system session, which the recording does not see) */
    /** {@code refused}: the body's refusal at planning (its outcome, nothing run, nothing moved), null where planned. */
    private record Run(String outcome, @com.legend.base.Nullable String refused, List<String> ledger, String answer, String origins, long effects,
            String database, long moved, List<String> statements, List<String> verdicts, String census, long sent) {
    }

    /** Every statement the run sent that could carry a run-time value was on the body's recorded connection: the
     *  ones the recording does not see are a system database's own setup -- its session statements and its store's
     *  seed, written at planning (no run-time value: a stamp is bound at the run) -- on the session exec opens for it.
     *  What {@code r.statements} says of a run's statements is then of all of them that matter. */
    private static void allRecorded(Run r, String body) {
        long planningSetup = origin(r.origins(), "SESSION") + origin(r.origins(), "SEED");
        long unrecorded = r.sent() - r.statements().size();
        assertTrue(unrecorded >= 0 && unrecorded <= planningSetup, "a statement went to a session the recording "
                + "does not see: " + body + " -> origins " + r.origins() + ", recorded " + r.statements());
    }

    private static Run run(TestBackend backend, ModelContext ctx, String body, String check)
            throws Exception {
        return run(backend, ctx, RT, body, check, List.of());
    }

    /** The statements a {@link Run} printed as sent under the label {@code name} ({@code name=count}, by label: the
     *  labels are names since step 9's S8, 2026-11-30); none where it printed none. */
    private static long origin(String printed, String name) {
        String body = printed.substring(1, printed.length() - 1);
        if (body.isEmpty()) {
            return 0;
        }
        for (String part : body.split(", ")) {
            int eq = part.indexOf('=');
            if (part.substring(0, eq).equals(name)) {
                return Long.parseLong(part.substring(eq + 1).trim());
            }
        }
        return 0;
    }

    private static Run run(TestBackend backend, ModelContext ctx, String runtime, String body,
            String check, List<String> setup) throws Exception {
        return run(backend, ctx, runtime, body, check, setup, com.legend.testplan.PlanningOptions.JudgeMode.HOST);
    }

    private static Run run(TestBackend backend, ModelContext ctx, String runtime, String body,
            String check, List<String> setup, com.legend.testplan.PlanningOptions.JudgeMode mode) throws Exception {
        return run(backend, ctx, runtime, body, check, setup, mode, java.util.function.UnaryOperator.identity());
    }

    private static Run run(TestBackend backend, ModelContext ctx, String runtime, String body,
            String check, List<String> setup, com.legend.testplan.PlanningOptions.JudgeMode mode,
            java.util.function.UnaryOperator<TypedQuery> door) throws Exception {
        // the session is the database the run's style plans for (the audit's J22, 2026-11-17: H2's settings are the
        // style's): the edge's where the run below is handed the edge's style
        boolean edgeStyle = edgeStyle(body);
        // the edge's style in the tests' harness's dialects: the SQL-text assert's arm is the harness's (step 9's S3,
        // 2026-11-30: the shipped edge's styles judge no legend-engine SQL text)
        try (Connection c = backend.open(edgeStyle ? com.legend.compat.HarnessText.HARNESS_CONNECTION
                : com.legend.database.PlanStyle.PRODUCT)) {
            try (Statement st = c.createStatement()) {
                for (String sql : setup) {
                    st.execute(sql);
                }
            }
            RawLedger.Recorder recorder = new RawLedger.Recorder();
            // a run under the compatibility rules is handed the edge, which records the ledger; lite's own records
            // none (the plan-as-data design's step 8, 2026-11-08: an edge implies the compatibility rules)
            // (the edge's style in the tests' harness's dialects, and the SQL-text arm, are legend-pure's door's parts
            // for the corpus's harness since the one-edition program's L8, 2026-12-02: UPSTREAMS.dressed; until then the
            // arm was a facet of HarnessText.HARNESS_CONNECTION)
            ExecuteOptions options = (COMPAT.get()
                    ? UPSTREAMS.dressed(ExecuteOptions.recording(new com.legend.compat.CompatEdge(recorder,
                            com.legend.executionplan.DataStores.none()), com.legend.executionplan.DataStores.none()),
                            com.legend.compat.Harness.CORPUS)
                    // a body whose executeLegendQuery answers legend-engine's result envelope runs on the edge's
                    // style: the product refuses it at LOWER (Phase 6's B5, 2026-11-17, ResultEnvelopeRefusalTest); so
                    // did one binding a plan handle until build 3 of the one-edition program, 2026-12-04
                    : body.contains("meta::legend::executeLegendQuery(")
                            ? UPSTREAMS.dressed(ExecuteOptions.NONE, com.legend.compat.Harness.CORPUS)
                            : ExecuteOptions.NONE).withJudgeMode(judgeFor(body, mode));
            // (typed in the edition of the door whose connection data the options plan with: legend-pure's, UPSTREAMS,
            // for the edge's; lite's for the product's -- build 4, 2026-12-04: until then read off the style)
            TypedQuery q = door.apply((options.planning().style().equals(com.legend.database.PlanStyle.PRODUCT)
                    ? com.legend.testing.Lean.Door.LITE : com.legend.testing.EdgeDoors.PURE).typed(typed(ctx, body)));
            Capture capture = new Capture();
            // every statement the body sends, recorded on the connection it is handed (2026-11-09: the product's
            // process-wide observer is gone)
            List<String> statements = new ArrayList<>();
            Sessions.Session session = Sessions.borrowed(com.legend.testbackend.RecordingConnection.wrap(c, statements));
            com.legend.compat.SqlReplayReferee referee = new StubReferee(c);
            // a body lite cannot fully plan is refused at planning, nothing run (the user's ruling of 2026-11-21,
            // "D"): the refusal itself, before the run's counters are read
            String refused = null;
            try {
                TestExecution.planBody(q, runtime, options);
            } catch (RuntimeException e) {
                refused = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            java.util.Map<String, Long> before = StatementOrigin.snapshot();
            long effectsBefore = TestCensus.count(TestCensus.Key.EFFECTS_IN_SCRIPT);
            long movedBefore = TestCensus.count(TestCensus.Key.BODIES_MOVED);
            String outcome = "ok";
            List<String> verdicts = new ArrayList<>();
            com.legend.testexecutionplan.AssertListener listener = new com.legend.testexecutionplan.AssertListener() {
                @Override
                public void verdict(String assertName, boolean pass, @com.legend.base.Nullable String detail) {
                    verdicts.add(assertName + " " + pass + " " + detail);
                }

                @Override
                public void unjudged(String assertName, String reason) {
                    verdicts.add(assertName + " unjudged " + reason);
                }

                @Override
                public void declined(String assertName, String reason) {
                    verdicts.add(assertName + " declined " + reason);
                }

                @Override
                public void refereed(String assertName, String outcome) {
                    verdicts.add(assertName + " refereed " + outcome);
                }
            };
            java.util.SortedMap<String, Long> censusBefore = new java.util.TreeMap<>(
                    com.legend.testexecutionplan.VerdictCensus.sqlCensus());
            try {
                // the run's hook goes with its style (census C1, the orchestrator's ruling of 2026-11-17)
                TestExecution.runProgram(q, runtime, com.legend.exec.SessionSource.given(session), listener,
                        options.planning().style() == com.legend.database.PlanStyle.PRODUCT
                                ? com.legend.testexec.NoEdgeRun.NONE : com.legend.compat.AppealRun.with(referee), options,
                        new com.legend.result.Output.Rows(capture));
            } catch (RuntimeException e) {
                outcome = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            java.util.SortedMap<String, Long> delta = new java.util.TreeMap<>();
            StatementOrigin.snapshot().forEach((name, n) -> delta.put(name, n - before.getOrDefault(name, 0L)));
            List<String> ledger = new ArrayList<>();
            recorder.entries().forEach(e -> ledger.add(String.valueOf(e)));
            java.util.SortedMap<String, Long> census = new java.util.TreeMap<>();
            com.legend.testexecutionplan.VerdictCensus.sqlCensus().forEach((k, v) -> {
                long d = v - censusBefore.getOrDefault(k, 0L);
                if (d != 0) {
                    census.put(k, d);
                }
            });
            return new Run(outcome, refused, ledger, capture.toString(), delta.toString(),
                    TestCensus.count(TestCensus.Key.EFFECTS_IN_SCRIPT) - effectsBefore, database(c, check),
                    TestCensus.count(TestCensus.Key.BODIES_MOVED) - movedBefore, statements, verdicts, census.toString(),
                    delta.values().stream().mapToLong(Long::longValue).sum());
        }
    }

    private static String database(Connection c, String check) {
        StringBuilder rows = new StringBuilder();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(check)) {
            while (rs.next()) {
                rows.append(rs.getString(1)).append(',');
            }
        } catch (java.sql.SQLException e) {
            rows.append("refused: ").append(e.getMessage().lines().findFirst().orElse(""));
        }
        return rows.toString();
    }

    /** The caller's answer sink: the shape asked, the columns' facts and every row. */
    /** The referee of the engine-text witnesses: the golden replayed on the body's OWN connection (the texts the
     *  witnesses use run on every in-process backend), its rows against ours as sorted text multisets -- a test
     *  double of the SPI, not the harness's comparison policy (spec's {@code ReplayReferee}); a golden the connection
     *  refuses is a decline. The generator's fetch entries are not exercised by any witness here. */
    private static final class StubReferee implements com.legend.compat.SqlReplayReferee {
        private final Connection c;

        StubReferee(Connection c) {
            this.c = c;
        }

        @Override
        public RefereeRows rows(String sql) {
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                int n = rs.getMetaData().getColumnCount();
                List<String> labels = new ArrayList<>();
                List<Integer> types = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    labels.add(rs.getMetaData().getColumnLabel(i));
                    types.add(rs.getMetaData().getColumnType(i));
                }
                List<List<Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    List<Object> cells = new ArrayList<>();
                    for (int i = 1; i <= n; i++) {
                        cells.add(rs.getObject(i));
                    }
                    rows.add(cells);
                }
                return new RefereeRows(labels, types, rows);
            } catch (java.sql.SQLException e) {
                throw new IllegalStateException(e.getMessage(), e);
            }
        }

        @Override
        public RowVerdict verify(ExecutionPlan.Target on, String goldenSql, com.legend.testexecutionplan.TypedSide ours,
                @com.legend.base.Nullable String mappingFqn, @com.legend.base.Nullable String rootClassFqn,
                ReplayFacts facts, com.legend.compat.Appeal.Enums enums) {
            List<String> golden = new ArrayList<>();
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(goldenSql)) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    List<String> cells = new ArrayList<>();
                    for (int i = 1; i <= n; i++) {
                        cells.add(String.valueOf(rs.getObject(i)));
                    }
                    golden.add(String.join("|", cells));
                }
            } catch (java.sql.SQLException e) {
                return RowVerdict.declined("golden execution: " + e.getMessage());
            }
            List<String> mine = new ArrayList<>();
            for (com.legend.testexecutionplan.Row r : ours.rows()) {
                List<String> cells = new ArrayList<>();
                for (Object v : r.values()) {
                    cells.add(String.valueOf(v));
                }
                mine.add(String.join("|", cells));
            }
            java.util.Collections.sort(golden);
            java.util.Collections.sort(mine);
            return golden.equals(mine) ? RowVerdict.match()
                    : RowVerdict.diverged("golden rows " + golden + ", ours " + mine);
        }
    }

    private static final class Capture implements ResultSink {
        private final StringBuilder seen = new StringBuilder();

        @Override
        public void answers(com.legend.result.Answer answer) {
            seen.append("shape=").append(answer.shape()).append(' ');
        }

        @Override
        public void columns(List<ExecutionPlan.Column> columns) {
            for (ExecutionPlan.Column c : columns) {
                seen.append(c.name()).append(':').append(c.type()).append(c.multiplicity()).append(' ');
            }
        }

        @Override
        public void batch(Batch batch) {
            for (int i = 0; i < batch.size(); i++) {
                seen.append(" row").append(batch.row(i));
            }
        }

        @Override
        public void end() {
            seen.append(" end");
        }

        @Override
        public String toString() {
            return seen.toString();
        }
    }
}
