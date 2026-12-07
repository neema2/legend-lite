// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import java.sql.Connection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** RelationToOneGuardTest's queries at the edge's door, run as a test body (step 9, 2026-11-30: out of the core's
 *  tests, which run no test body): the size, a row count only the database knows, prints {@code <computed>} in the
 *  edge's words, its formatter's after the run (stage B's B1, 2026-11-20; D1, register S389). */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class RelationToOneGuardEdgeTest {

    private static final String ROWS = "#TDS\na\n1\n2\n#";

    @Test
    @DisplayName("D2 at the edge: a relation's toOne() at the root raises Pure's size error for 0 and 2 rows")
    void onTheLane() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        for (String query : new String[] {"{|" + ROWS + "->toOne()}", "{|" + ROWS + "->filter(r|$r.a > 5)->toOne()}"}) {
            Exception edge;
            try (Connection edgeSession = backend.open(com.legend.edge.PureText.ENGINE_CONNECTION_DATA)) {   // the edge's database (the audit's J22)
                edge = assertThrows(Exception.class, () -> com.legend.testing.EdgeProgram.last(model, query,
                        StorelessRuntime.RUNTIME, edgeSession, com.legend.testing.EdgeProgram.upstream()), query);
            }
            String words = com.legend.edge.PureMessages.compile(edge);
            assertTrue(words.contains("Cannot cast a collection of size " + com.legend.result.RaiseWords.COMPUTED + " to"),
                    query + " at the edge: " + words);
        }
    }
}
