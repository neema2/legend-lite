// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.compat.Harness;
import com.legend.compat.HarnessDoor;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Program;
import java.sql.Connection;
import java.sql.Statement;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * THE FRAME BOUNDARY, IN LEGEND-ENGINE'S EDITION (piece 2(b), 2026-12-06; the user's ruling 1A of that day: "in engine
 * mode things outside database are pure meaning even though WE do everything in database"). An {@code execute(...)}'s
 * result is a boundary read from the program's shape: the query inside means the database, the code that reads its
 * rows means Pure. Since this build the boundary is marked IN THE TYPED TREE ({@code TypedFrom.executeRows}, where the
 * execute's chain is assembled), and every statement of every program is placed around it by one rule
 * ({@code UserCallInliner}): until then a test body's code was placed so by a question the planner asked of the
 * program ({@code ProgramKinds.answersAsATest}), and a spike that placed it by the query rule instead moved this
 * meaning silently in 166 corpus tests. Each case runs a legend-engine test body at legend-engine's own tests' door
 * ({@link HarnessDoor#ENGINE}, whatever door this run of the edge's tests is) on the platform's database, and holds
 * Pure's answer where the database's would differ:
 * <ul>
 *   <li>{@code toOne()} of an empty frame's values RAISES (Pure's), read three ways; on the platform's database the
 *       database's to-one reader raises too, so this case pins Pure's answer without telling the two rules apart;</li>
 *   <li>a comparison across types around a frame's row is Pure's ({@code 1 == 1.0} false); the database's is
 *       true (checked 2026-12-06: with the frame's mark ignored, so the statement falls to the query rule, these
 *       cases fail);</li>
 *   <li>the same through a let that reads the frame, and in a statement that reads the frame twice (its chain inlined
 *       a second time, read as its CTE).</li>
 * </ul>
 */
class FrameBoundaryTest {

    private static final String MODEL = """
            ###Pure
            Class m::P { id: Integer[1]; name: String[1]; }
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32) ) )
            ###Mapping
            Mapping m::M ( m::P: Relational { ~mainTable [s::DB] T id: T.ID, name: T.NAME } )
            ###Connection
            RelationalDatabaseConnection s::C { store: s::DB; type: %s; specification: LocalH2 { }; auth: DefaultH2; }
            ###Runtime
            Runtime m::RT { mappings: [m::M]; connections: [ s::DB: [ c0: s::C ] ]; }
            """.formatted(com.legend.database.Databases.PLATFORM.name());

    /** One row: (1, 'a'). */
    private static Connection seeded() throws Exception {
        Connection c = TestBackends.platform().open();
        try (Statement st = c.createStatement()) {
            st.execute("CREATE TABLE T (ID INTEGER PRIMARY KEY, NAME VARCHAR(32))");
            st.execute("INSERT INTO T VALUES (1, 'a')");
        }
        return c;
    }

    /** {@code body} run as legend-engine's own tests' door runs it: admitted, planned and judged there. */
    private static Program.Report atLegendEnginesDoor(Connection c, String body) {
        return Program.run(MODEL, body, "m::RT", c,
                HarnessDoor.ENGINE.dressed(Program.defaults(), Harness.EDGE_TESTS),
                com.legend.compat.AppealRun.with(null),
                typed -> HarnessDoor.ENGINE.admittedBody(typed, Harness.EDGE_TESTS));
    }

    private static String frame(String filter) {
        return "let r = meta::pure::router::execute(|m::P.all()->filter(p|" + filter
                + "), m::M, m::RT.runtimeValue, []);";
    }

    @Test
    @DisplayName("toOne() of an empty frame's values raises, as Pure's does")
    void toOneOfAnEmptyFrameRaises() throws Exception {
        try (Connection c = seeded()) {
            // the frame holds the row: the body passes
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertEquals('a', $r.values->toOne().name);}").passed());
            // no row: Pure's toOne raises -- never an assert that failed on no value
            for (String read : java.util.List.of("$r.values->toOne().name", "$r.values->map(p|$p.name)->toOne()",
                    "$r.values.name->toOne()")) {
                RuntimeException raised = assertThrows(RuntimeException.class, () -> atLegendEnginesDoor(c, "{|"
                        + frame("$p.id == 99") + " assertEquals('a', " + read + ");}"), read);
                assertFalse(raised instanceof com.legend.error.AssertFailed, read + ": toOne() of no value answered no"
                        + " value, the database's meaning, where Pure's raises: " + raised);
            }
        }
    }

    @Test
    @DisplayName("a comparison across types around a frame's row is Pure's: 1 == 1.0 is false")
    void aComparisonAcrossTypesAroundAFrameIsPures() throws Exception {
        try (Connection c = seeded()) {
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertFalse($r.values->toOne().id == 1.0);}").passed());
        }
    }

    @Test
    @DisplayName("a frame read through a let, and read twice in one statement, is still a frame")
    void aFrameReadThroughALetOrTwiceIsStillAFrame() throws Exception {
        try (Connection c = seeded()) {
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " let one = $r.values->toOne(); assertFalse($one.id == 1.0);}").passed());
            assertTrue(atLegendEnginesDoor(c, "{|" + frame("$p.id == 1")
                    + " assertFalse($r.values->toOne().id == 1.0 || $r.values->at(0).id == 1.0);}").passed());
        }
    }
}
