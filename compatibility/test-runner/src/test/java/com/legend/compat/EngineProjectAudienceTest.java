// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureText;

import com.legend.testing.Program;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The third audience, a legend-engine project's own tests (step 9's S3, 2026-11-30; the plan's section 0d.3): its three
 * parts given together, and a body run through them judged as the product's run judges it -- no referee, no appeal,
 * the compatibility host forms.
 */
class EngineProjectAudienceTest {

    /** A store and a runtime on the platform's own database: legend-engine's style runs a body on its runtime's
     *  declared connection. */
    private static final String MODEL = """
            ###Pure
            Class q::Item { id: Integer[1]; }
            ###Relational
            Database q::DB ( Table T ( ID INTEGER PRIMARY KEY ) )
            ###Connection
            RelationalDatabaseConnection q::Conn
            {
                store: q::DB;
                type: %s;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime q::RT { mappings: []; connections: [ q::DB: [ c1: q::Conn ] ]; }
            """.formatted(com.legend.database.Databases.PLATFORM.name());

    @Test
    void itsThreePartsAreTheEnginesTestsStyleARunThatHearsNoAppealAndTheEdgesDoor() {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        assertSame(PureText.ENGINE_TESTS, audience.options(false).planning().style());
        // judged by the host: rule 4 of the compatibility program's rules of record, held where the judge is chosen since
        // the one-edition program's L8 (2026-12-02, census C26; the test planner asked the style until then)
        org.junit.jupiter.api.Assertions.assertEquals(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                audience.options(false).judgeMode());
        org.junit.jupiter.api.Assertions.assertNull(audience.options(false).planning().sqlTextArm(),
                "a legend-engine project's tests judge no engine text: only the tests' harness's door installs the arm");
        assertTrue(audience.edgeRun() instanceof com.legend.testexec.NoEdgeRun);
    }

    @Test
    void aBodyIsJudgedWithNoRefereeAndNoAppeal() throws Exception {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        try (Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            Program.Report passing = Program.run(MODEL, "{|assertEquals(3, 1 + 2);}", "q::RT", c,
                    audience.options(false), audience.edgeRun(), audience::admitted);
            assertTrue(passing.passed(), "a passing assert: " + passing.verdicts());
            // a failing assert raises its record, judged by the host with no referee to appeal to
            com.legend.error.AssertFailed failing = org.junit.jupiter.api.Assertions.assertThrows(
                    com.legend.error.AssertFailed.class, () -> Program.run(MODEL, "{|assertEquals(4, 1 + 2);}", "q::RT", c,
                            audience.options(false), audience.edgeRun(), audience::admitted));
            assertTrue(failing.getMessage().contains("expected: 4, actual: 3"), failing.getMessage());
        }
    }
}
