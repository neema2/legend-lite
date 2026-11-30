// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.testing.Program;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The third audience, a legend-engine project's own tests (step 9's S3, 2026-11-30; the plan's section 0d.3): its three
 * parts given together, and a body run through them judged as the product's run judges it -- no referee, no appeal,
 * the compatibility host forms.
 */
class EngineProjectAudienceTest {

    private static final String MODEL = """
            ###Pure
            Class q::Item { id: Integer[1]; }
            """;

    @Test
    void itsThreePartsAreTheEnginesTestsStyleARunThatHearsNoAppealAndTheEdgesDoor() {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        assertSame(PureText.ENGINE_TESTS, audience.options(false).planning().style());
        assertFalse(audience.options(false).planning().style().judgesEngineText(),
                "the shipped edge's styles judge no engine text");
        assertTrue(audience.edgeRun() instanceof com.legend.testexec.NoEdgeRun);
    }

    @Test
    void aBodyIsJudgedWithNoRefereeAndNoAppeal() throws Exception {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        try (Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            Program.Report passing = Program.run(MODEL, "{|assertEquals(3, 1 + 2);}", null, c, audience.options(false),
                    audience.edgeRun(), audience::admitted);
            assertTrue(passing.passed(), "a passing assert: " + passing.verdicts());
            Program.Report failing = Program.run(MODEL, "{|assertEquals(4, 1 + 2);}", null, c, audience.options(false),
                    audience.edgeRun(), audience::admitted);
            assertFalse(failing.passed(), "a failing assert: " + failing.verdicts());
        }
    }
}
