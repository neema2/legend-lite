// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.testing.Program;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;

/**
 * SPIKE (the referee rebuild, step 2, 2026-12-04): the program the door would write for an SQL-text assert -- legend-
 * engine's golden as a raw read on a REFERENCE H2 runtime, our query on the LANE's runtime, one {@code assertEquals} --
 * stated as a test body and run through the product, to see where today's product stops. Each case prints what the
 * product did ({@code [spike-probe]}); the assertions pin today's behaviour, so the day the product reads two databases
 * in one program this test says so by failing.
 */
class TwoConnectionProgramSpikeTest {

    /** One store, two connections to it: the lane's (DuckDB) and the reference (H2), each its runtime. */
    private static final String MODEL = """
            ###Relational
            Database store::DB ( Table T (ID INTEGER) )
            ###Connection
            RelationalDatabaseConnection lane::C { store: store::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            RelationalDatabaseConnection ref::C { store: store::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime lane::RT { mappings: []; connections: [ store::DB: [ c: lane::C ] ]; }
            Runtime ref::RT { mappings: []; connections: [ store::DB: [ c: ref::C ] ]; }
            """;

    private static final String H2 = "^meta::external::store::relational::runtime::TestDatabaseConnection("
            + "type=meta::relational::runtime::DatabaseType.H2)";

    private static final String DUCKDB = "^meta::external::store::relational::runtime::TestDatabaseConnection("
            + "type=meta::relational::runtime::DatabaseType.DuckDB)";

    /** A golden only H2 answers (H2VERSION() is H2's own function), read on the reference runtime, against a read on the
     *  lane's: where both run on one session, the golden fails on DuckDB. */
    private static final String BODY = "|meta::pure::functions::asserts::assertSameElements("
            + "meta::relational::metamodel::execute::executeInDb('select H2VERSION() as \"v\"', " + H2 + ", 0, 1000)"
            + "->from(ref::RT), "
            + "meta::relational::metamodel::execute::executeInDb('select \\'2.5.252\\' as \"v\"', " + DUCKDB + ", 0, 1000)"
            + "->from(lane::RT))";

    private static String outcome(String model, String body, String runtime) {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            Program.Report r = Program.run(model, body, runtime, c);
            return "ran: " + r.verdicts().stream().map(v -> v.name() + " pass=" + v.pass() + (v.detail() == null ? "" : " (" + v.detail().split("\n")[0] + ")")).toList();
        } catch (Exception | Error e) {
            String m = String.valueOf(e.getMessage());
            int nl = m.indexOf('\n');
            return e.getClass().getSimpleName() + ": " + (nl < 0 ? m : m.substring(0, nl));
        }
    }

    @Test
    void theGoldenOnTheReferenceRuntimeBesideOursOnTheLanes() {
        String given = outcome(MODEL, BODY, "lane::RT");
        System.out.println("[spike-probe] two runtimes, the lane's given: " + given);
        String none = outcome(MODEL, BODY, null);
        System.out.println("[spike-probe] two runtimes, none given: " + none);
        // today: no program places a statement on a second database (the report's section 3 names the refusals)
        org.junit.jupiter.api.Assertions.assertFalse(given.startsWith("ran: [") && given.contains("pass=true")
                && none.startsWith("ran:"), "the product read two databases in one program: the spike's premise moved");
    }

    // ---- ROUND 2 (the audit of 2026-12-04): the constructs the design needs, each tried on one database, and the
    // product door's runtime override (the audit's Q3), each reported as found

    private static final String DUCK_ONLY = """
            ###Relational
            Database store::DB ( Table T (ID INTEGER) )
            ###Connection
            RelationalDatabaseConnection lane::C { store: store::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime lane::RT { mappings: []; connections: [ store::DB: [ c: lane::C ] ]; }
            """;

    /** M2: an ordered comparison of a raw grid planned by sorting the golden as our side is sorted ({@code ->sort}). */
    @Test
    void aRawGridSortedThenComparedInOrder() {
        String body = "|meta::pure::functions::asserts::assertEquals("
                + "meta::relational::metamodel::execute::executeInDb('select 2 as \"v\" union all select 1', " + DUCKDB
                + ", 0, 1000)->sort(~v->ascending()), "
                + "meta::relational::metamodel::execute::executeInDb('select 1 as \"v\" union all select 2', " + DUCKDB
                + ", 0, 1000)->sort(~v->ascending()))";
        System.out.println("[spike-probe] M2 a raw grid sorted, then compared in order: "
                + outcome(DUCK_ONLY, body, "lane::RT"));
        String typedFirst = "|meta::pure::functions::asserts::assertEquals("
                + "meta::relational::metamodel::execute::executeInDb('select 2 as \"v\" union all select 1', " + DUCKDB
                + ", 0, 1000)->extend(~w:r|$r.v->toOne()->cast(@Integer))->select(~w)->sort(~w->ascending()), "
                + "meta::relational::metamodel::execute::executeInDb('select 1 as \"w\" union all select 2', " + DUCKDB
                + ", 0, 1000)->extend(~x:r|$r.w->toOne()->cast(@Integer))->select(~x)->rename(~x, ~w)->sort(~w->ascending()))";
        System.out.println("[spike-probe] M2 each column cast first, then sorted, then compared in order: "
                + outcome(DUCK_ONLY, typedFirst, "lane::RT"));
    }

    /** M4: a raw grid's column cast to a declared type, as the door would write it (an extend over the late-bound
     *  column, then a select). */
    @Test
    void aRawGridsColumnCastToADeclaredType() {
        String body = "|meta::pure::functions::asserts::assertSameElements("
                + "meta::relational::metamodel::execute::executeInDb('select cast(1.5 as decimal(4,2)) as \"v\"', " + DUCKDB
                + ", 0, 1000)->extend(~w:r|$r.v->toOne()->cast(@Float))->select(~w), "
                + "meta::relational::metamodel::execute::executeInDb('select cast(1.5 as double) as \"w\"', " + DUCKDB
                + ", 0, 1000))";
        System.out.println("[spike-probe] M4 a raw grid's column cast (extend + cast): " + outcome(DUCK_ONLY, body,
                "lane::RT"));
        String quoted = "|meta::pure::functions::asserts::assertSameElements("
                + "meta::relational::metamodel::execute::executeInDb('select cast(1.5 as decimal(4,2)) as \"v\" union all "
                + "select null', " + DUCKDB + ", 0, 1000)->extend(~[c0:r|$r.'v'->cast(@Float)])->select(~[c0]), "
                + "meta::relational::metamodel::execute::executeInDb('select cast(1.5 as double) as \"c0\" union all "
                + "select null', " + DUCKDB + ", 0, 1000))";
        System.out.println("[spike-probe] M4 the door's form (a quoted column, no toOne, a NULL row): "
                + outcome(DUCK_ONLY, quoted, "lane::RT"));
        String toFloat = body.replace("->cast(@Float)", "->toFloat()");
        System.out.println("[spike-probe] M4 a raw grid's column cast (extend + toFloat): " + outcome(DUCK_ONLY, toFloat,
                "lane::RT"));
    }

    /** Q3: on the PRODUCT's door, a query naming {@code ->from(ref::RT)} (an H2 runtime) planned with the lane's
     *  runtime given: which database does the plan's target name? */
    @Test
    void aGivenRuntimeAgainstAFromNamingAnother() {
        String model = """
                ###Pure
                Class test::Item { id: Integer[1]; }
                ###Relational
                Database store::DB ( Table T (ID INTEGER PRIMARY KEY) )
                ###Mapping
                Mapping test::M ( test::Item: Relational { ~mainTable [store::DB] T id: [store::DB] T.ID } )
                ###Connection
                RelationalDatabaseConnection lane::C { store: store::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
                RelationalDatabaseConnection ref::C { store: store::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
                ###Runtime
                Runtime lane::RT { mappings: [ test::M ]; connections: [ store::DB: [ c: lane::C ] ]; }
                Runtime ref::RT { mappings: [ test::M ]; connections: [ store::DB: [ c: ref::C ] ]; }
                """;
        String query = "|test::Item.all()->project(~[id:x|$x.id])->from(ref::RT)";
        for (String given : new String[] {"lane::RT", "ref::RT", null}) {
            String found;
            try {
                com.legend.executionplan.ExecutionPlan plan = com.legend.Compiler.query(
                        com.legend.Compiler.compileModel(model), query).executionPlan(given);
                String json = com.legend.executionplan.PlanJson.write(plan);
                found = "planned; DuckDB named " + (json.contains("DuckDB") ? "yes" : "no") + ", H2 named "
                        + (json.contains("\"H2\"") ? "yes" : "no");
            } catch (RuntimeException e) {
                String m = String.valueOf(e.getMessage());
                int nl = m.indexOf('\n');
                found = e.getClass().getSimpleName() + ": " + (nl < 0 ? m : m.substring(0, nl));
            }
            System.out.println("[spike-probe] Q3 the product door, from(ref::RT), given " + given + ": " + found);
        }
    }

    /** M4 on H2 (the corpus's refusals: Column "t0.<NAME>" not found): the door's cast over a raw grid, the golden's
     *  column quoted mixed case, and unquoted; the whole message printed. */
    @Test
    void theDoorsCastOnH2() throws Exception {
        String h2Model = """
                ###Relational
                Database store::DB ( Table T (ID INTEGER) )
                ###Connection
                RelationalDatabaseConnection ref::C { store: store::DB; type: H2; specification: LocalH2 { }; auth: DefaultH2; }
                ###Runtime
                Runtime ref::RT { mappings: []; connections: [ store::DB: [ c: ref::C ] ]; }
                """;
        for (String[] k : new String[][] {{"\"fullName\"", "fullName"}, {"fullName", "FULLNAME"}}) {
            String body = "|meta::pure::functions::asserts::assertSameElements("
                    + "meta::relational::metamodel::execute::executeInDb('select 1 as " + k[0] + "', " + H2
                    + ", 0, 1000)->extend(~[c0:r|$r.'" + k[1] + "'->cast(@Integer)])->select(~[c0]), "
                    + "meta::relational::metamodel::execute::executeInDb('select 1 as \"c0\"', " + H2 + ", 0, 1000))";
            String got;
            try (Connection c = DriverManager.getConnection("jdbc:h2:mem:spike" + System.nanoTime())) {
                Program.Report r = Program.run(h2Model, body, "ref::RT", c);
                got = "ran: " + r.verdicts().stream().map(v -> v.name() + " pass=" + v.pass()).toList();
            } catch (Exception | Error e) {
                got = e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).replace('\n', ' ');
            }
            System.out.println("[spike-probe] M4 on H2, the golden's label " + k[0] + ", read as " + k[1] + ": " + got);
        }
    }
}
