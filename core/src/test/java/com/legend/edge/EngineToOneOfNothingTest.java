// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.json.Json;
import com.legend.server.LiteV1Api;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LEGEND-ENGINE'S {@code toOne()} OF NOTHING INSIDE A STORE QUERY IS NULL, WHEREVER THE CODE IS WRITTEN (roadmap step
 * B1a, 2026-12-06; the theme-E spike, docs/records/spike-theme-e-2026-12-06/SPIKE.md). legend-engine sends
 * {@code toOne_T_MANY__T_1_} to {@code processNoOp} by function, whatever its operand's multiplicity
 * ({@code pureToSQLQuery.pure:10793}, legend-engine 4.145.0): a row whose read finds nothing answers NULL there. Its
 * edition's {@code toOne} is {@code toOneAsTheDatabase} for every operand ({@link EngineEditionRows}) -- not only one
 * TYPED {@code [0..1]}: the store resolver makes a {@code [*]} operand (a filtered to-many) and a {@code [1]} one (a
 * to-one navigation over a LEFT OUTER JOIN) a {@code [0..1]} read after the type-checker. Pinned for the three places the
 * corpus holds such a {@code toOne()}: the query's own, a qualified property's body, and a class constraint under
 * {@code validate} (which the query's front door desugars into the query). Model code is typed in the door's edition:
 * the qualifier's and the constraint's bodies are legend-engine's here. The store resolver's rebuild of such a call over
 * a canonical chain ({@code SyntheticHeads}, keeping what its code wrote) is the corpus's
 * {@code testSavedRootPropogatedCorrectlyThroughFilter}, on both lanes.
 *
 * <p>The data: person {@code a} has an event of kind 'a' and a firm; person {@code b} has neither (its FIRMID matches
 * no firm), so each read of {@code b} finds nothing.
 */
class EngineToOneOfNothingTest {

    static final String MODEL = """
            ###Relational
            Database t::DB (
              Table PERSON ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32), FIRMID INTEGER )
              Table EVT ( ID INTEGER PRIMARY KEY, PID INTEGER, KIND VARCHAR(8) )
              Table FIRM ( ID INTEGER PRIMARY KEY, LEGAL VARCHAR(32) )
              Join PE(PERSON.ID = EVT.PID)
              Join PF(PERSON.FIRMID = FIRM.ID) )
            ###Pure
            Class t::Event { kind: String[1]; }
            Class t::Firm { legal: String[1]; }
            Association t::PersonEvent { owner: t::Person[1]; events: t::Event[*]; }
            Association t::PersonFirm { staff: t::Person[*]; firm: t::Firm[1]; }
            Class t::Person
            [ kindAIsEmpty: $this.events->filter(e|$e.kind == 'a').kind->toOne()->length()->isEmpty() ]
            {
                name: String[1];
                kindA() { $this.events->filter(e|$e.kind == 'a').kind->toOne() }: String[1];
            }
            ###Mapping
            Mapping t::M (
              t::Person: Relational { ~mainTable [t::DB]PERSON name: [t::DB]PERSON.NAME, events: [t::DB]@PE, \
            firm: [t::DB]@PF }
              t::Event: Relational { ~mainTable [t::DB]EVT kind: [t::DB]EVT.KIND }
              t::Firm: Relational { ~mainTable [t::DB]FIRM legal: [t::DB]FIRM.LEGAL } )
            ###Connection
            RelationalDatabaseConnection t::Conn { store: t::DB; type: H2; specification: LocalH2 { testDataSetupCSV: \
            'default\\nPERSON\\nID,NAME,FIRMID\\n1,a,10\\n2,b,20\\n-----\\ndefault\\nEVT\\nID,PID,KIND\\n\
            1,1,a\\n-----\\ndefault\\nFIRM\\nID,LEGAL\\n10,Acme\\n'; }; auth: DefaultH2; }
            ###Runtime
            Runtime t::RT { mappings: [t::M]; connections: [ t::DB: [ c1: t::Conn ] ]; }
            """;

    private static final LiteV1Api.Runner EDGE = EdgeServer.runner(null);

    private static String body(String lambdaText) {
        String function = PureV1Routes.grammarToJsonLambda(lambdaText, true).json();
        Map<String, Object> model = new java.util.LinkedHashMap<>();
        model.put("_type", "text");
        model.put("code", MODEL);
        return "{\"clientVersion\":\"vX_X_X\",\"function\":" + function + ",\"model\":" + Json.toCompact(model)
                + ",\"context\":{\"_type\":\"BaseExecutionContext\"}}";
    }

    /** {@code query} executed at legend-engine's door: its JSON answer. */
    private static String execute(String query) {
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null, body(query), EDGE,
                LiteV1Api.Models.COMPILED);
        assertEquals(200, a.status(), a.json());
        return a.json();
    }

    private static final String ENGINES = com.legend.builtin.Pure.Lite.TO_ONE_AS_THE_DATABASE;
    private static final String PURES = "meta::pure::functions::multiplicity::toOne";

    /** The {@code toOne}s {@code query}'s own code calls, typed at legend-engine's door: which function each is. */
    private static java.util.List<String> toOnesAtTheDoor(String query) {
        return EditionRowsTest.calledIn(EngineComparisons.query(com.legend.Compiler.compileModel(MODEL), query), ENGINES,
                PURES);
    }

    /** The {@code toOne}s in {@code statements}, by the function each calls. */
    private static java.util.List<String> toOnesIn(java.util.List<com.legend.compiler.spec.typed.TypedSpec> statements) {
        java.util.List<String> found = new java.util.ArrayList<>();
        java.util.ArrayDeque<com.legend.compiler.spec.typed.TypedSpec> todo = new java.util.ArrayDeque<>(statements);
        while (!todo.isEmpty()) {
            var n = todo.pop();
            if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall c
                    && java.util.Set.of(ENGINES, PURES).contains(c.callee().qualifiedName())) {
                found.add(c.callee().qualifiedName());
            }
            n.children().forEach(todo::push);
        }
        return found;
    }

    private static String rows(String json) {
        return json.replaceAll("\\s", "");
    }

    @Test
    void theQuerysOwnToOneOfAFilteredToMany_isNull() {
        // typed [*]: legend-engine's toOne all the same (the row's fact was the operand's typed [0..1] until B1a)
        assertEquals(java.util.List.of(ENGINES), toOnesAtTheDoor("|t::Person.all()->project([p|$p.events->filter(e|"
                + "$e.kind == 'a').kind->toOne()], ['k'])->from(t::M, t::RT)"));
        String json = rows(execute("|t::Person.all()->sortBy(p|$p.name)->project([p|$p.name,"
                + " p|$p.events->filter(e|$e.kind == 'a').kind->toOne()], ['n', 'k'])->from(t::M, t::RT)"));
        assertTrue(json.contains("[\"a\",\"a\"]") && json.contains("[\"b\",null]"), json);
    }

    @Test
    void theQuerysOwnToOneOfAToOneNavigationThatFindsNothing_isNull() {
        // typed [1]: legend-engine's toOne all the same
        assertEquals(java.util.List.of(ENGINES), toOnesAtTheDoor(
                "|t::Person.all()->project([p|$p.firm.legal->toOne()], ['f'])->from(t::M, t::RT)"));
        String json = rows(execute("|t::Person.all()->sortBy(p|$p.name)->project([p|$p.name,"
                + " p|$p.firm.legal->toOne()], ['n', 'f'])->from(t::M, t::RT)"));
        assertTrue(json.contains("[\"a\",\"Acme\"]") && json.contains("[\"b\",null]"), json);
    }

    @Test
    void aQualifiedPropertysToOneOfAFilteredToMany_isNull() {
        // the qualifier's body, model code, typed in the door's edition: legend-engine's toOne
        com.legend.compiler.element.ModelContext ctx = com.legend.Compiler.compileModel(MODEL);
        var body = new com.legend.compiler.spec.SpecCompiler(ctx, com.legend.compiler.spec.edition.Edition.ENGINE)
                .compile(ctx.findFunction("t::Person$prop$kindA").get(0)).body();
        assertEquals(java.util.List.of(ENGINES), toOnesIn(body));
        String json = rows(execute("|t::Person.all()->sortBy(p|$p.name)->project([p|$p.name, p|$p.kindA()],"
                + " ['n', 'k'])->from(t::M, t::RT)"));
        assertTrue(json.contains("[\"a\",\"a\"]") && json.contains("[\"b\",null]"), json);
    }

    /** The message form, {@code toOne(values, message)}, of a {@code [*]} or {@code [1]} operand inside a store query is
     *  Pure's {@code toOne}, not the database's: legend-engine maps only the one-argument form to {@code processNoOp}
     *  ({@code pureToSQLQuery.pure:10793}) and has no SQL translation for the message form (B1a's audit, B1,
     *  2026-12-06). */
    @Test
    void theMessageFormOfAToOneThatIsNotTypedZeroOrOne_isPuresToOne() {
        String pures = "meta::pure::functions::multiplicity::toOne";
        for (String query : List.of(
                "|t::Person.all()->project([p|$p.events->filter(e|$e.kind == 'a').kind->toOne('none')], ['k'])"
                        + "->from(t::M, t::RT)",
                "|t::Person.all()->project([p|$p.firm.legal->toOne('none')], ['f'])->from(t::M, t::RT)")) {
            com.legend.TypedQuery q = EngineComparisons.query(com.legend.Compiler.compileModel(MODEL), query);
            assertEquals(List.of(pures), EditionRowsTest.calledIn(q, ENGINES, pures), query);
        }
    }

    /** The message form of a {@code [0..1]} operand inside a store query is Pure's {@code toOne} too, and an empty one
     *  raises (the database's NULL until the backfill audit of 2026-12-07). What it raises is PURE'S SIZE TEXT, "Cannot
     *  cast a collection of size 0 to multiplicity [1]", and that is what this test asserts. It is NOT what legend-pure
     *  raises: legend-pure raises the caller's message ({@code toOne.pure:86},
     *  {@code assertError(|[]->toOne('Something wrong'), 'Something wrong')}; {@code CompiledSupport.java:340,354}).
     *  KNOWN GAP, a follow-up (docs/records/build-audit-backfill-2026-12-07/BUILD.md, section 5): lite's store lowering
     *  of {@code toOne} drops the message argument for every operand of the message form, {@code [*]} and {@code [1]}
     *  included. Once it carries the message, this test asserts the message. legend-engine has no SQL translation for
     *  the form ({@code pureToSQLQuery.pure:2892}) and refuses it when the plan is made: a departure the user is asked
     *  to rule. */
    @Test
    void theMessageFormOfAZeroOrOneOperandThatIsEmpty_raisesPuresSizeText_notYetTheCallersMessage() {
        String query = "|t::Person.all()->sortBy(p|$p.name)->project([p|$p.name,"
                + " p|$p.events->filter(e|$e.kind == 'a').kind->first()->toOne('no kind a')], ['n', 'k'])"
                + "->from(t::M, t::RT)";
        com.legend.TypedQuery q = EngineComparisons.query(com.legend.Compiler.compileModel(MODEL), query);
        assertEquals(List.of(PURES), EditionRowsTest.calledIn(q, ENGINES, PURES), query);
        LiteV1Api.Answer a = PureV1Routes.route("/api/pure/v1/execution/execute", null, body(query), EDGE,
                LiteV1Api.Models.COMPILED);
        assertTrue(a.status() != 200 && a.json().contains("Cannot cast a collection of size 0 to multiplicity [1]"),
                a.status() + " " + a.json());
    }

    /** A constraint's {@code toOne()} under {@code validate}: typed in legend-engine's edition, its {@code toOne} is
     *  {@code toOneAsTheDatabase} (no check inside the store query), so a row whose read finds nothing is NULL there,
     *  as legend-engine's {@code validate} (a filter on the constraint's negation) answers. The constraint's body is the
     *  query's code once the query's front door desugars {@code validate} ({@code Compiler.resolveQuery}; pure/v1's
     *  route reads its lambda as protocol, where nothing is desugared), so the query is resolved there and admitted in
     *  legend-engine's edition ({@link EngineComparisons#asTheDatabases}), as the corpus's door admits a test body.
     *  Typed and planned here, not run: {@code validate} takes a {@code Runtime} VALUE, and a lite model builds none
     *  over declared test data. The run is the corpus's {@code testConstraintUsageOfThisMilestoningContext2} (and its
     *  non-temporal twin), on both lanes. */
    @Test
    void aConstraintsToOneUnderValidate_isLegendEnginesToOne() {
        com.legend.compiler.element.ModelContext ctx = com.legend.Compiler.compileModel(MODEL + """
                ###Pure
                function t::rt(): meta::core::runtime::Runtime[1]
                { ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore(element = t::DB,
                    connection = ^meta::external::store::relational::runtime::TestDatabaseConnection(
                      type = meta::relational::runtime::DatabaseType.H2))) }
                """);
        var lambda = (com.legend.protocol.spec.LambdaFunction) com.legend.Compiler.parseQuery(
                "|meta::relational::validation::validate({|t::Person.all()}, t::M, t::rt(), [])");
        com.legend.TypedQuery q = EngineComparisons.asTheDatabases(com.legend.Compiler.queryResolved(ctx,
                com.legend.Compiler.resolveQuery(lambda.body(), com.legend.model.ImportScope.empty(), ctx)));
        assertEquals(java.util.List.of(ENGINES), EditionRowsTest.calledIn(q, ENGINES, PURES));
        // and in lite's edition the same constraint is Pure's toOne
        assertEquals(java.util.List.of(PURES), EditionRowsTest.calledIn(com.legend.Compiler.queryResolved(ctx,
                com.legend.Compiler.resolveQuery(lambda.body(), com.legend.model.ImportScope.empty(), ctx)), ENGINES,
                PURES));
    }
}
