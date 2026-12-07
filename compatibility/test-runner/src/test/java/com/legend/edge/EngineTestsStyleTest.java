// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compat.UpstreamTestBodies;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.TypedQuery;
import com.legend.model.ConnectionData;
import com.legend.testexecutionplan.TestPlanJson;
import com.legend.testplan.PlanningOptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LEGEND-ENGINE'S OWN TESTS' STYLE ({@code PureText.EDGE_CONNECTION}; the edition program's step 3, 2026-11-26): a test
 * of legend-engine's is Pure code around the queries it hands to {@code execute()}. The queries get legend-engine's
 * meaning (its table's rows); the test's own code is stamped and keeps Pure's, also where it works on a frame's rows.
 * Each case is read against the same body planned under {@code PureText.EDGE_CONNECTION}, legend-pure's door, whose edition
 * is lite's but for where equal numbers of different types land ({@link PureTable}; no case here has such a list): the
 * two plans are the same text exactly where no call of a query's is one the table answers.
 */
class EngineTestsStyleTest {

    private static final String MODEL = """
            Class x::Firm { name: String[1]; }
            ###Relational
            Database x::DB ( Table FIRM (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            ###Mapping
            Mapping x::M ( *x::Firm: Relational { ~mainTable [x::DB] FIRM name: [x::DB] FIRM.NAME } )
            ###Connection
            RelationalDatabaseConnection x::Conn
            {
                store: x::DB;
                type: DuckDB;
                specification: LocalH2 { testDataSetupCSV: 'default\\nFIRM\\nID,NAME\\n1,Acme\\n'; };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ x::DB: [ env: x::Conn ] ]; }
            """;

    private static String executed(String query) {
        return "meta::pure::router::execute(|" + query + ", x::M, x::RT.runtimeValue, [])";
    }

    private static final String NAMES = "x::Firm.all()->project([f|$f.name], ['name'])";

    /** The mark every raise lite writes carries in its SQL text. */
    private static final String RAISE = "LG#";

    /** A test plan's run, its body's equality fact left out: each door's code compares by its own edition's equality
     *  function, which the plan names and the host judge implements (P7, reworked in the one-edition program's L3,
     *  2026-12-02) -- legend-pure's {@code equalAsWritten}, legend-engine's {@code equalAsWrittenInPlace}; what is
     *  compared here is what the plan runs. */
    private static String run(String plan) {
        return plan.replaceFirst("\"equality\":\"[^\"]*\"", "\"equality\":\"\"");
    }

    /** A door of a test body: how it admits one, and the connection data it plans with. Build 4, 2026-12-04: until
     *  then the admit was chosen by comparing the style with {@code PureText.EDGE_CONNECTION}; the two doors' connection
     *  data is one value now, so each case names its door. */
    private record Door(java.util.function.UnaryOperator<TypedQuery> admit, com.legend.model.ConnectionData data) { }

    /** legend-pure's tests' door. */
    private static final Door PURES = new Door(UpstreamTestBodies::admittedForPure, PureText.ENGINE_CONNECTION_DATA);

    /** legend-engine's runners' door. */
    private static final Door ENGINES = new Door(UpstreamTestBodies::admitted, PureText.ENGINE_CONNECTION_DATA);

    /** {@code body}'s test plan at {@code door}, as text. */
    private static String planned(String body, Door door) {
        TypedQuery typed = door.admit().apply(Compiler.query(Compiler.compileModel(MODEL), body))
                .withConnectionData(door.data());
        return TestPlanJson.write(TestExecution.planBody(typed, "x::RT",
                ExecuteOptions.NONE.withJudgeMode(PlanningOptions.JudgeMode.HOST)));
    }

    @Test
    @DisplayName("a call inside the query an execute() runs is legend-engine's: the plan differs from lite's edition's")
    void theQueryIsLegendEngines() {
        String body = "{| let r = " + executed("x::Firm.all()->filter(f|$f.name->substring(1, 3) == 'cm')"
                + "->project([f|$f.name], ['name'])") + ";\n$r.values->filter(x|$x.name == 'Acme');}";
        assertNotEquals(planned(body, PURES), planned(body, ENGINES));
        // lite's substring writes Pure's range check, a raise; legend-engine's is the database's own, with none
        assertTrue(planned(body, PURES).contains(RAISE), "lite's edition checks the range");
        assertFalse(planned(body, ENGINES).contains(RAISE), "legend-engine's writes no check");
    }

    @Test
    @DisplayName("the same call in the test's own code, over a frame's rows, is Pure's: the plan is lite's edition's")
    void theTestsOwnCodeIsPures() {
        String body = "{| let r = " + executed(NAMES) + ";\n$r.values->filter(x|$x.name->substring(1, 3) == 'cm');}";
        assertEquals(run(planned(body, PURES)), run(planned(body, ENGINES)));
        // the one difference: the equality function each door's code compares by, named in the plan for the host judge
        assertTrue(planned(body, PURES).contains("\"equality\":\"meta::legend::lite::equalAsWritten_"));
        assertTrue(planned(body, ENGINES).contains(
                "\"equality\":\"meta::legend::lite::equalAsWrittenInPlace_"));
    }

    @Test
    @DisplayName("a query the test binds to a let and then hands to execute() is still legend-engine's (the"
            + " independent audit of 2026-11-26, finding 1: the corpus writes most of its queries this way)")
    void aQueryBoundByALetIsLegendEngines() {
        String query = "x::Firm.all()->filter(f|$f.name->substring(1, 3) == 'cm')->project([f|$f.name], ['name'])";
        String bound = "{| let q = {|" + query + "};\nlet r = meta::pure::router::execute($q, x::M,"
                + " x::RT.runtimeValue, []);\n$r.values->filter(x|$x.name == 'Acme');}";
        assertTrue(planned(bound, PURES).contains(RAISE), "lite's edition checks the range");
        assertFalse(planned(bound, ENGINES).contains(RAISE), "legend-engine's writes no check");
    }

    @Test
    @DisplayName("a let INSIDE the executed query that reads no store is legend-engine's own Java's, Pure's meaning,"
            + " as at its API")
    void aQuerysOwnStoreFreeLetIsPures() {
        String body = "{| let r = meta::pure::router::execute(|let cut = 'Acme'->substring(1, 3);"
                + " x::Firm.all()->filter(f|$f.name == $cut)->project([f|$f.name], ['name']);, x::M,"
                + " x::RT.runtimeValue, []);\n$r.values->filter(x|$x.name == 'Acme');}";
        assertEquals(run(planned(body, PURES)), run(planned(body, ENGINES)));
    }

    @Test
    @DisplayName("a let of the test's own, read inside a later query, keeps Pure's meaning there")
    void aTestsLetReadInsideAQueryIsPures() {
        String body = "{| let cut = 'Acme'->substring(1, 3);\nlet r = " + executed("x::Firm.all()"
                + "->filter(f|$f.name == $cut)->project([f|$f.name], ['name'])") + ";\n"
                + "$r.values->filter(x|$x.name == 'Acme');}";
        assertEquals(run(planned(body, PURES)), run(planned(body, ENGINES)));
    }

    /** {@code assert(a == b)} over two lists one of which has no defined order is read as the any-order assert of
     *  the two, as {@code assertEquals} of them is (the user, 2026-11-27: "Assert( == ) only if it's simple/easy").
     *  A sorted side is as written. Two TABLES are never read so: legend-pure compares two tables by identity
     *  (register S430; the code audit of the closing batch, S5). */
    @org.junit.jupiter.api.Test
    void anAssertOfEqualsOverAnUnsortedListIsTheAnyOrderAssert() {
        java.util.function.Function<String, String> admitted = body -> {
            java.util.List<com.legend.compiler.spec.typed.TypedSpec> statements =
                    UpstreamTestBodies.admitted(Compiler.query(Compiler.compileModel(MODEL), body)).body();
            com.legend.compiler.spec.typed.TypedNativeCall last = (com.legend.compiler.spec.typed.TypedNativeCall)
                    statements.get(statements.size() - 1);
            return last.callee().qualifiedName() + "/" + last.args().size();
        };
        String names = "x::Firm.all()->map(f | $f.name)";
        String anyOrder = "meta::pure::functions::asserts::assertSameElements";
        String asWritten = "meta::pure::functions::asserts::assert";
        org.junit.jupiter.api.Assertions.assertEquals(anyOrder + "/2",
                admitted.apply("{|assert(" + names + " == ['Acme', 'Bolt']);}"));
        org.junit.jupiter.api.Assertions.assertEquals(anyOrder + "/2",
                admitted.apply("{|assertEquals(" + names + ", ['Acme', 'Bolt']);}"));
        org.junit.jupiter.api.Assertions.assertEquals(anyOrder + "/3",
                admitted.apply("{|assert(" + names + " == ['Acme', 'Bolt'], 'the names');}"));
        org.junit.jupiter.api.Assertions.assertEquals(asWritten + "/1",
                admitted.apply("{|assert(" + names + "->sort() == ['Acme', 'Bolt']);}"));
        // two tables: as written
        org.junit.jupiter.api.Assertions.assertEquals(asWritten + "/1",
                admitted.apply("{|assert(" + NAMES + " == " + NAMES + ");}"));
    }

    // ---- legend-engine's execution flags on an execute's context (B1b's audit, MUST-FIX 1, 2026-12-06) -------------

    /** {@code query} handed to {@code execute()} under an {@code ExecutionOptionContext} whose one option is
     *  {@code flag}, legend-engine's first carrier of its execution flags. */
    private static String executedUnder(String flag, String query) {
        return "meta::pure::router::execute(|" + query + ", x::M, x::RT.runtimeValue,"
                + " ^meta::pure::executionPlan::ExecutionOptionContext(executionOptions ="
                + " ^meta::pure::executionPlan::featureFlag::FeatureFlagOption(flags ="
                + " meta::pure::executionPlan::features::Feature." + flag + ")), [])";
    }

    private static final String CUT = "x::Firm.all()->filter(f|$f.name->substring(1, 3) == 'cm')"
            + "->project([f|$f.name], ['name'])";

    @Test
    @DisplayName("a flag on an execute's context changes the calls of the query that execute runs: its substring"
            + " corrected (its chain folds the context into its frame, and the placement pass reads it there)")
    void aFlagOnAnExecutesContextChangesItsQuerysCalls() {
        // the execute as the body's statement, and as a let's value the body reads (the corpus's shape)
        assertNotEquals(planned("{| " + executed(CUT) + ";}", ENGINES),
                planned("{| " + executedUnder("CORRECT_SQL_SUBSTRING_INDEXING", CUT) + ";}", ENGINES));
        assertNotEquals(planned("{| let r = " + executed(CUT) + ";\n$r.values;}", ENGINES),
                planned("{| let r = " + executedUnder("CORRECT_SQL_SUBSTRING_INDEXING", CUT) + ";\n$r.values;}",
                        ENGINES));
        // and the query a let binds, which the execute runs
        assertNotEquals(planned("{| let q = {|" + CUT + "};\n meta::pure::router::execute($q, x::M,"
                        + " x::RT.runtimeValue, []);}", ENGINES),
                planned("{| let q = {|" + CUT + "};\n meta::pure::router::execute($q, x::M, x::RT.runtimeValue,"
                        + " ^meta::pure::executionPlan::ExecutionOptionContext(executionOptions ="
                        + " ^meta::pure::executionPlan::featureFlag::FeatureFlagOption(flags ="
                        + " meta::pure::executionPlan::features::Feature.CORRECT_SQL_SUBSTRING_INDEXING)), []);}",
                        ENGINES));
    }

    @Test
    @DisplayName("a flag on an execute's context that nothing consumes is refused by name, never ignored")
    void anUnconsumedFlagOnAnExecutesContextIsRefusedByName() {
        String body = "{| " + executedUnder("VARIANT_TYPE_AS_INPUT", CUT) + ";}";
        RuntimeException refused = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> planned(body, ENGINES));
        assertTrue(String.valueOf(refused.getMessage()).contains("VARIANT_TYPE_AS_INPUT"), refused.getMessage());
    }
}
