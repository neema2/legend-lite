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
}
