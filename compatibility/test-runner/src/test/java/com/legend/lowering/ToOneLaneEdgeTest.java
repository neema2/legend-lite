// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.database.Databases;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackends;
import java.sql.Connection;
import java.util.List;
import org.junit.jupiter.api.Test;

/** ToOneLaneTest's size errors at the edge's door (step 9, 2026-11-30: out of the core's tests, which run no test body):
 *  each query ToOneLaneTest raises in the product raises at the edge too, its size the typed multiplicity states, else
 *  {@code <computed>}, worded by the edge's formatter after the run (stage B's B1, 2026-11-20; D1, register S389). The
 *  cases are ToOneLaneTest's, kept in step with it. */
class ToOneLaneEdgeTest {

    private static final String COMPUTED = com.legend.result.RaiseWords.COMPUTED;

    private static final List<String[]> CASES = List.of(
            new String[] {"{|[1,2]->toOne()}", "2"},
            new String[] {"{|[1,2]->filter(x|true)->toOne()}", COMPUTED},
            new String[] {"{|[3,1,2]->sort()->toOne()}", "3"},
            new String[] {"{|[1,2]->slice(0,2)->toOne()}", COMPUTED},
            new String[] {"{|if(true,|[1,2],|[3,4])->toOne()}", "2"},
            new String[] {"{|range(1,5)->toOne()}", COMPUTED},
            new String[] {"{|[3,1,2]->sort({a,b|$b->compare($a)})->toOne()}", "3"},
            new String[] {"{|[3,1,2]->reverse()->toOne()}", "3"},
            new String[] {"{|[1,2]->zip([3,4])->toOne()}", COMPUTED},
            new String[] {"{|[1,2]->take(2)->toOne()}", COMPUTED},
            new String[] {"{|[1,2]->limit(2)->toOne()}", COMPUTED});

    @Test
    void eachSizeErrorAtTheEdgeIsLegendPuresSentence() throws Exception {
        try (Connection conn = TestBackends.platform().open()) {
            for (String[] c : CASES) {
                String query = c[0];
                String size = c[1];
                var edge = assertThrows(Exception.class, () -> com.legend.testing.EdgeProgram.last(StorelessRuntime.with("",
                        Databases.PLATFORM), query, StorelessRuntime.RUNTIME, conn,
                        com.legend.testing.EdgeProgram.upstream()));
                String words = com.legend.edge.PureMessages.compile(edge);
                assertTrue(words.contains("Cannot cast a collection of size " + size + " to multiplicity"),
                        "expected pure's size-" + size + " cast error at the edge for " + query + ", got: " + words);
            }
        }
    }
}
