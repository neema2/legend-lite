// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.testing.Program;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Registered rows S456 to S460, measured: where legend-engine computes a value in its own generated Java (a lambda with
 * no store, S451; the part of a plan its store cannot take), the user ruled Pure's answer (2026-12-02, "5 engine vs pure
 * diffs - yes pure's answer"; the one-edition plan of record's item 14). A legend-engine project's test body holding
 * no store query is such a lambda, so at that project's door each answer is legend-pure's, written beside the row it
 * holds (the one-edition program's L4, 2026-12-03).
 */
class EngineJavaPartTest {

    /** A runtime on the platform's own database, as {@link EngineProjectAudienceTest}'s: the bodies below read no store. */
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

    private static void passes(String row, String body) throws Exception {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        try (Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            Program.Report report = Program.run(MODEL, body, "q::RT", c, audience.options(false), audience.edgeRun(),
                    audience::admitted);
            assertTrue(report.passed(), row + ", legend-pure's answer: " + report.verdicts());
        }
    }

    /** S456: two Decimals divide at sixteen places and answer the Float, legend-pure's {@code divideDecimal(..., 16)};
     *  legend-engine's Java divides at the left operand's scale and answers 0.0. */
    @Test
    void s456_aDecimalDivideIsLegendPures() throws Exception {
        passes("S456", "{|assertEquals(0.3333333333333333, 1D / 3D);}");
    }

    /** S457: the text parsed exactly and rounded half up to the scale; legend-engine's Java rounds it otherwise. */
    @Test
    void s457_parseDecimalRoundsHalfUpToItsScale() throws Exception {
        passes("S457", "{|assertEquals(1.24D, parseDecimal('1.235', 5, 2));}");
    }

    /** S457: a value that needs more digits than the precision raises, as legend-pure does; legend-engine's Java
     *  answers it. The raise is the database's, in its words (lite's raise names the value; legend-pure's sentence,
     *  "cannot be represented", is its own). */
    @Test
    void s457_parseDecimalRaisesPastItsPrecision() throws Exception {
        EngineProjectAudience audience = EngineProjectAudience.INSTANCE;
        try (Connection c = com.legend.testbackend.TestBackends.platform().open()) {
            Exception raised = assertThrows(Exception.class, () -> Program.run(MODEL,
                    "{|assertEquals(1.0D, parseDecimal('12345.678', 5, 2));}", "q::RT", c, audience.options(false),
                    audience.edgeRun(), audience::admitted));
            assertTrue(raised instanceof com.legend.error.DataError
                    && String.valueOf(raised.getMessage()).contains("12345.678"), "S457, a raise: " + raised);
        }
    }

    /** S458: a Decimal is written plainly, legend-pure's {@code toPlainString()}; legend-engine's Java writes
     *  {@code 1E-7}. */
    @Test
    void s458_aDecimalsTextIsPlain() throws Exception {
        passes("S458", "{|assertEquals('0.0000001', 0.0000001D->toString());}");
    }

    /** S459: {@code dateDiff} counts microseconds, as legend-pure does; legend-engine's Java raises "Unsupported
     *  duration unit". */
    @Test
    void s459_dateDiffCountsMicroseconds() throws Exception {
        passes("S459", "{|assertEquals(1, %2020-01-01T00:00:00.000000->dateDiff(%2020-01-01T00:00:00.000001, "
                + "meta::pure::functions::date::DurationUnit.MICROSECONDS));}");
    }

    /** S460: {@code eq} is the same type and the same value, legend-pure's; legend-engine's Java binds it to
     *  {@code equal}, so {@code eq(1, 1D)} would be true. */
    @Test
    void s460_eqIsTheSameTypeAndTheSameValue() throws Exception {
        passes("S460", "{|assertFalse(eq(1, 1D));}");
    }
}
