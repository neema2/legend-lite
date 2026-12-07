// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.Compiler;
import com.legend.database.Databases;
import com.legend.model.ConnectionData;
import com.legend.edge.PureText;
import com.legend.executionplan.ExecutionPlan;
import com.legend.executionplan.PlanJson;
import com.legend.model.ConnectionDefinition.DatabaseType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE SPELLING HOOK (phase D's D1.0, the design the orchestrator approved 2026-11-12): a plan's dialect comes from the
 * door's {@link PlanStyle} -- the product's own ({@code Databases::dialect}) or the edge's ({@link PureText}).
 * Pinned here: a plan made through one door is never served to the other (the orchestrator's addition 1: a memo of
 * anything a dialect wrote keys on its dialect); the edge's dialects are the product's own, subclassed, overriding ONLY
 * the arms the pin names (addition 2: shrink-only toward the floor compatibility needs -- D1.2 to D1.5 grow it, each
 * arm by the move that brings it, with its date).
 */
class EdgeSpellingHookTest {

    private static final String MODEL = """
            Class s::Item { id: Integer[1]; name: String[0..1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(20) ) )
            ###Mapping
            Mapping s::M ( *s::Item: Relational { ~mainTable [s::DB] T id: [s::DB] T.ID, name: [s::DB] T.NAME } )
            ###Connection
            RelationalDatabaseConnection s::Conn
            {
                store: s::DB;
                type: DuckDB;
                specification: LocalH2 { testDataSetupCSV: 'default\\nT\\nID,NAME\\n1,a\\n'; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime s::RT { mappings: [ s::M ]; connections: [ s::DB: [ c: s::Conn ] ]; }
            """;

    private static final String QUERY = "s::Item.all()->project([x|$x.id, x|$x.name], ['id', 'name'])->from(s::M, s::RT)";

    /** A door's connection data that the plan shows: legend-engine's, on an H2 runtime, its session settings
     *  (MODE=LEGACY) in the plan's session. The raw-SQL build of the one-edition program, 2026-12-04: until then a writer
     *  of DuckDB's of the test's own that spelled every label differently, handed through the style's writers, deleted
     *  with them -- a door hands no dialect now, only connection data. */
    private static final com.legend.model.ConnectionData EDGE = com.legend.edge.PureText.ENGINE_CONNECTION_DATA;

    @Test
    void aPlanMadeThroughOneDoorIsNeverServedToTheOther() {
        var typed = Compiler.query(Compiler.compileModel(MODEL.replace("type: DuckDB;", "type: H2;")), QUERY);
        String product = PlanJson.write(typed.executionPlan("s::RT"));
        String edge = PlanJson.write(typed.withConnectionData(EDGE).executionPlan("s::RT", Set.of()));
        String productAgain = PlanJson.write(typed.executionPlan("s::RT"));
        assertNotEquals(product, edge, "the other door's plan is its own");
        assertEquals(product, productAgain, "the product door's plan, after the other door planned the same query");
        assertTrue(edge.contains("LEGACY"), edge);
        assertTrue(!product.contains("LEGACY"), product);
        // the project's database (memoized on the compiled model, by its dialect): the same, both ways round
        String projectEdge = PlanJson.write(typed.withConnectionData(EDGE).projectPlan("s::RT"));
        String project = PlanJson.write(typed.projectPlan("s::RT"));
        assertNotEquals(project, projectEdge);
        assertEquals(projectEdge, PlanJson.write(typed.withConnectionData(EDGE).projectPlan("s::RT")));
        assertEquals(project, PlanJson.write(typed.projectPlan("s::RT")));
    }

    /** S309 (RULED by the user 2026-11-14, DE1 (a)): the product writes none of legend-engine's plan text -- a call of
     *  one of its plan-text functions is refused by name where no step after inlining is installed; the tests' harness
     *  answers it (O3). Since Phase 6's A (2026-11-17) the style names no engine-text dialect at all: the printers were
     *  the edge's ({@code PureText}), reached through the facet, until A2 (2026-11-19) deleted them; and since
     *  2026-12-03 (census C07a and C07b of the one-edition program, the user's "Yes to the first two") no style answers
     *  the plan texts: the edge's step after inlining does, which the harness's door alone installs
     *  ({@code compat.EnginePlanTexts}; {@code HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts}). */
    @Test
    void theProductRefusesEngineTextByNameAndTheEdgeAnswersIt() {
        String refused = com.legend.compiler.spec.NoValueOfTheCores.refusal().getMessage();
        assertTrue(refused.contains("legend-engine's plan-text functions") && refused.contains("are not a user's to call"),
                refused);
        // (the edge's step after inlining, EnginePlans.AFTER_INLINING, installed by EnginePlanTexts: deleted with the step,
        // build 3 of the one-edition program's commit Z, 2026-12-04 -- a compatibility door writes legend-engine's deprecated toDDL texts at its input)
        // (the edge's printers of legend-engine's text, PureText.engineText and enginePlanText, went 2026-11-19 with
        // that text: A2 of the compatibility program, CP-4; the step answers lite's own SQL text since)
    }

    /** A door's dialect of each database is the product's (the one-edition program's L2, 2026-12-02: until then every
     *  database's was an edge subclass; H2's last, until L3's P8, and SQLite's, until L4's C02). */
    @Test
    void theDoorsDialectsAreTheProducts() {
        for (DatabaseType type : Databases.implemented()) {
            assertEquals(Databases.dialect(type).getClass(), PureText.dialect(type).getClass(), type.name());
        }
    }

    /** The arms each edge dialect overrides, by class. Each D step adds the arms it moves, dated; an arm that spells no
     *  upstream text is a defect. ({@code raiseMessage}, D1.1's arm of 2026-11-12, gone 2026-11-24 with stage B's B2b
     *  S3: since B1 a raise is the product's site on every door, and its last use, a checked graph's defect cell, wrote
     *  the one catalog's sentence byte for byte; no edge dialect overrides it.) */

    /** D1.2's arm (2026-11-15): {@code spellingPasses}, legend-engine's {@code TDSNull} (edge.PurePrintForms;
     *  legend-pure's print form of a DateTime too until 2026-11-26, the edition program's step 8). ({@code floatToText}, legend-engine's in-query cast of a Float where the
     *  product writes its six decimals, went from all twelve dialects on 2026-11-26, the edition program's step 8: that
     *  cast is a row of legend-engine's table inside a store query, edge.EngineTable, and lite's own text everywhere
     *  else. A shrink of this pin.) */
    // (spellingPasses left every set below 2026-11-28, a shrink -- the edition program's step 8: legend-engine's
    // TDSNull is a row of the doors' tables, written at lowering (lowering.NamedRule.EMPTY_CELL_TEXT_AS_TDS_NULL,
    // edge.EmptyCellTexts); the pass, edge.PurePrintForms, and the hook it hung on are deleted)
    private static final Set<String> D1_2 = Set.of();

    // (D1_2_MONGO, D1.2's arms on MongoDB: empty since 2026-11-26, deleted with the edge's MongoDB dialect, 2026-12-02,
    // the one-edition program's L2)

    // (D1_2_SCAN_ORDER, D1.2's arms and DuckDB's scanOrderPasses, W6 of docs/records/d-plan-2026-11-16.md, 2026-11-16:
    // the arm is the tests' harness's DuckDB's since 2026-11-26, pinned in HARNESS_OVERRIDES until the setup-SQL build, 2026-12-05)

    // THE EDGE'S IN-QUERY VARIANTS: the decisions an edge dialect takes because legend-engine computes inside the query
    // differently (the edge program's §2.3, kind B), each a listed row of its §6.
    //
    // (Row 21, floatLiteralKind -- a Float literal computed as legend-engine's bare literal, a DECIMAL, on Databricks,
    // DuckDb, H2, Postgres and Trino; the orchestrator's ruling R2 of 2026-11-17, Phase 5b: DELETED 2026-11-25, the
    // user's ruling "yes delete the float decimal thing" (docs/records/edition-homework/v2-amendments-ruled-2026-11-25.md
    // item 11; measured by M1, m1-float-literal.md; register S20). The edge's dialects write the product's Float
    // literal, a double; an edge dialect that overrides floatLiteralKind again fails
    // theEdgesDialectsOverrideSpellingOnly, since the row is no longer allowed. A shrink of this allowlist.)

    // (Row 22, SQLite's Decimal arithmetic written as REAL arithmetic at the doors, "as legend-engine would there": the
    // orchestrator's ruling (c) of 2026-11-17, DELETED 2026-12-02 with the one-edition program's L4, census C02, defect
    // F05 -- legend-engine has no SQLite, and the user's ruling of that day makes SQLite exact or refused by name at
    // every door. A shrink of this allowlist.)

    // (D1_2_SCAN_ORDER_RAW and D1_2_RAW, DuckDB's and Postgres's raw arm of Phase 6's B4 (ii), 2026-11-17, with DuckDB's
    // scanOrderPasses: the three arms left the edge's dialects for the tests' harness's, 2026-11-26, the edition
    // program's step 9, slice 2; they were pinned in HARNESS_OVERRIDES until the setup-SQL build, 2026-12-05, which made them the
    // product's own)
    // (BigQuery, ClickHouse, Databricks, DuckDb, MariaDb, MongoDb, MySql, Postgres, Snowflake and Trino: the edge's
    // dialects of these, each overriding nothing (D1_2, D1_2_MONGO: empty since A2), deleted 2026-12-02 with the
    // one-edition program's L2 -- the door plans those databases in the product's dialects; a shrink)
    // (H2: the edge's subclass, which read legend-engine's session settings from the style, deleted with P8, ported in
    // the one-edition program's L3, 2026-12-02 -- the door's H2 is the product's H2 dialect given legend-engine's
    // settings as its connection's data; a shrink)
    // (SQLite: the edge's last subclass, row 22's, deleted 2026-12-02 with the one-edition program's L4; a shrink)
    private static final Map<String, Set<String>> OVERRIDES = new TreeMap<>();

    // (HARNESS_OVERRIDES, the arms the tests' harness's dialects overrode over the product's -- DuckDB's raw and
    // Postgres's, legend-engine's H2 text translated: gone with the setup-SQL build, 2026-12-05, the
    // harness's dialects deleted and the arms the product's own, testplan.ForeignSql; a shrink)

    /** The methods {@code c} declares that override a product dialect's method which is not a
     *  {@link com.legend.sql.dialect.SpellingArm}: a decision the edge must not take ({@code EdgeMayOverride}, used
     *  nowhere, went 2026-11-15: the D part 1 audit's nit). */
    static List<String> decisionsOverridden(Class<?> c) {
        List<String> out = new java.util.ArrayList<>();
        for (java.lang.reflect.Method m : c.getDeclaredMethods()) {
            if (m.isSynthetic() || java.lang.reflect.Modifier.isStatic(m.getModifiers())) {
                continue;
            }
            java.lang.reflect.Method overridden = null;
            for (Class<?> up = c.getSuperclass(); up != null && overridden == null; up = up.getSuperclass()) {
                try {
                    overridden = up.getDeclaredMethod(m.getName(), m.getParameterTypes());
                } catch (NoSuchMethodException next) {
                    // keep climbing
                }
            }
            if (overridden == null || !overridden.isAnnotationPresent(com.legend.sql.dialect.SpellingArm.class)) {
                out.add(c.getSimpleName() + "." + m.getName());
            }
        }
        return out;
    }

    /** The edge overrides SPELLING, never a DECISION (the orchestrator's guard, 2026-11-12): each method an edge dialect
     *  declares overrides a product method marked {@code @SpellingArm}. */
    @Test
    void theEdgesDialectsOverrideSpellingOnly() {
        List<String> decisions = new java.util.ArrayList<>();
        for (Class<?> c : dialectsOf(PureText.class)) {
            decisions.addAll(decisionsOverridden(c));
        }
        assertEquals(List.of(), decisions, "an edge dialect overriding a decision: planning would be a mode");
    }

    /** The rule bites an edge class overriding a decision ({@code edge.PlantedEdgeDecision}, a test class planted for
     *  this alone: the raise read-back). */
    @Test
    void theSpellingOnlyRuleBitesAPlantedDecision() {
        assertEquals(List.of("PlantedEdgeDecision.raiseReadBack"),
                decisionsOverridden(com.legend.edge.PlantedEdgeDecision.class));
    }

    @Test
    void theEdgesDialectsOverrideOnlyThePinnedArms() {
        assertEquals(OVERRIDES, armsOf(PureText.class),
                "the edge's overridden arms (PureText): an arm moves here only with its D step");
        assertEquals(List.of(), dialectsOf(PureText.class).stream()
                .filter(c -> c.getDeclaredFields().length > 0).map(Class::getSimpleName).toList(),
                "an edge dialect holds no state of its own");
        // every OTHER member type of PureText, exactly (2026-11-26, the edition program's step 9, slice 2; the outside
        // audit's finding 4): the walks above read dialect classes alone since that slice, so a member type that is no
        // dialect is pinned here by name, and a new one (a pass, a facet, a helper nested in the registry) fails until
        // it is listed with its reason, as it did before. None since step 9's S11, 2026-11-30: the one there was, the
        // style class the harness's styles were made of (Redialected), is the harness's own (compat.HarnessText.Style)
        assertEquals(Set.of(), otherMembersOf(PureText.class),
                "PureText's member types that are no dialect: a new one is listed here with its reason");
    }

    // (theHarnessesDialectOfEachDatabaseIsTheDoorsOrItsSubclass and theHarnessesDialectsOverrideOnlyThePinnedArms, the
    // tests' harness's dialects checked as the edge's are: gone with the setup-SQL build, 2026-12-05
    // -- the harness has no dialect of its own; every door writes every database in the product's dialect,
    // theDoorsDialectsAreTheProducts, and no main class outside the dialect package extends one,
    // ArchitectureTest.noDialectIsExtendedOutsideItsPackage)

    /** The dialect classes {@code holder} declares. */
    private static List<Class<?>> dialectsOf(Class<?> holder) {
        return Arrays.stream(holder.getDeclaredClasses())
                .filter(com.legend.sql.dialect.SqlDialect.class::isAssignableFrom).toList();
    }

    /** The member types of {@code holder} that are no dialect, by simple name: each pinned by its caller. */
    private static Set<String> otherMembersOf(Class<?> holder) {
        Set<String> out = new TreeSet<>();
        Arrays.stream(holder.getDeclaredClasses())
                .filter(c -> !com.legend.sql.dialect.SqlDialect.class.isAssignableFrom(c))
                .forEach(c -> out.add(c.getSimpleName()));
        return out;
    }

    /** Each dialect class {@code holder} declares, with the methods it declares. Dialect classes alone (2026-11-26, the
     *  edition program's step 9, slice 2, the orchestrator's ruling): a member type that is no dialect -- the
     *  harness's style -- is not an arm's holder; the callers pin those member types exactly
     *  ({@link #otherMembersOf}), so the filter passes nothing unnamed. */
    private static Map<String, Set<String>> armsOf(Class<?> holder) {
        Map<String, Set<String>> found = new TreeMap<>();
        for (Class<?> c : dialectsOf(holder)) {
            Set<String> arms = new TreeSet<>();
            Arrays.stream(c.getDeclaredMethods()).filter(m -> !m.isSynthetic()).forEach(m -> arms.add(m.getName()));
            found.put(c.getSimpleName(), arms);
        }
        return found;
    }
}
