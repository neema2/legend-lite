// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.database.Databases;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Program;
import java.sql.Connection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** MultiplicityStrictnessTest's cases that run a test body -- at the edge's door, and through the test door's judges
 *  (step 9, 2026-11-30: out of the core's tests, which run no test body). The product's answers to the same queries
 *  stay there. */
class MultiplicityStrictnessEdgeTest {

    @Test
    @DisplayName("audit §2 and §3 at the edge: [1,2]->toOne() and a runtime-emptied list through toOne() raise their size")
    void toOneRaisesItsSizeAtTheEdge() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            edgeSize(c, "{| [1,2]->toOne() }", "2");
            // a size only the database counted (0): <computed> in the edge's words (D1, register S389; B1, 2026-11-20)
            edgeSize(c, "{| [1,2,3]->filter(x|$x > 10)->toOne() }", com.legend.result.RaiseWords.COMPUTED);
        }
    }

    @Test
    @DisplayName("egress slice A, the judges: a [1..*]-declared collection result with ZERO rows raises")
    void collectionEgressLowerBoundRaisesOnZeroRowsInATestBody() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            // the judges raise Pure's error; the plan path writes [] (the T-b2 ledger, D46: queued to track F)
            Exception e = assertThrows(Exception.class, () -> Program.last(StorelessRuntime.with("", Databases.PLATFORM),
                    "{| #TDS\n  x:Integer\n  1\n#"
                            + "->filter(r|$r.x > 5)->map(r|$r.x)"
                            + "->toOneMany() }", StorelessRuntime.RUNTIME, c));
            assertTrue(String.valueOf(e.getMessage())
                            // the host judge's own shaping of an empty [1..*] result (testexec.SideShapes, the test road's
                            // registered JUDGE raise, D2), not a product raise: worded at planning by the product's style,
                            // lite's own sentence (C5's step E, 2026-11-17; legend-pure's is the edge style's)
                            .contains("to multiplicity [1..*]"),
                    e.getMessage());
        }
    }

    /** {@code query}'s size error at the edge, in its formatter's words after the run (stage B's B1, 2026-11-20): the
     *  size the typed multiplicity states, else {@code <computed>} (D1, register S389; until B1 the edge's SQL wrote the
     *  size the database counted, the D part 1 audit's S5, 2026-11-15). */
    private static void edgeSize(Connection c, String query, String size) {
        Exception edge = assertThrows(Exception.class, () -> com.legend.testing.EdgeProgram.last(StorelessRuntime.with("",
                Databases.PLATFORM), query, StorelessRuntime.RUNTIME, c, com.legend.testing.EdgeProgram.upstream()));
        String words = com.legend.edge.PureMessages.compile(edge);
        assertTrue(words.contains("Cannot cast a collection of size " + size + " to"), query + " at the edge: " + words);
    }
}
