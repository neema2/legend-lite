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
        // legend-engine's connection data rides with the body it admits, on its connections (2026-12-06: the options'
        // style until then)
        com.legend.TypedQuery admitted = audience.admitted(com.legend.Compiler.query(
                com.legend.Compiler.compileModel(MODEL), "|1"));
        com.legend.database.Target target = com.legend.Compiler.executesOn(admitted.context(), "q::RT");
        org.junit.jupiter.api.Assertions.assertEquals(PureText.ENGINE_CONNECTION_DATA.sessionSettings(),
                target.sessionSettings());
        org.junit.jupiter.api.Assertions.assertEquals(PureText.ENGINE_CONNECTION_DATA.objectReferenceName(),
                target.objectReferenceName());
        // judged by the host: rule 4 of the compatibility program's rules of record, held where the judge is chosen since
        // the one-edition program's L8 (2026-12-02, census C26; the test planner asked the style until then)
        org.junit.jupiter.api.Assertions.assertEquals(com.legend.testplan.PlanningOptions.JudgeMode.HOST,
                audience.options(false).judgeMode());
        // and a test runner's own judge cannot replace it (PureTestRunner judges an audience's options by its own,
        // judgedAs): the options hold the judges the door allows (the independent audit of L8, finding 1)
        IllegalArgumentException refused = org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> audience.options(false).judgedAs(com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(
                        com.legend.testplan.PlanningOptions.JudgeMode.BOTH)));
        assertTrue(refused.getMessage().contains("the host judge is compatibility's only judge"), refused.getMessage());
        // (the product's SQL-text arm in the options, which claimed no assert: gone with the arm, the one-seam program's
        // build 1, 2026-12-04 -- a legend-engine project's tests judge no engine text: only the corpus's door recognises
        // such an assert, compat.Harness.CORPUS's marks)
        org.junit.jupiter.api.Assertions.assertSame(ProjectRun.INSTANCE, audience.edgeRun());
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

    /** DEFECT F01 (the one-edition program's census, 2026-12-02, fixed in its L8): an assert whose argument prints. The
     *  door takes the print off (the print rule) and the run prints the side at the edge, legend-pure's text; until the
     *  fix the run refused every printed side, so such a test always failed. */
    @Test
    void anAssertWhoseArgumentPrintsIsPrintedAtTheEdge() throws Exception {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        try (Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            Program.Report printed = Program.run(MODEL, "{|assertEquals('1.5', (1.0 + 0.5)->toString());}", "q::RT", c,
                    audience.options(false), audience.edgeRun(), audience::admitted);
            assertTrue(printed.passed(), "a printed side: " + printed.verdicts());
        }
    }
}
