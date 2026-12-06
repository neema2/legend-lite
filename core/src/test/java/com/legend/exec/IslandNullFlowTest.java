// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * A TRANSLATOR'S OWN READ OF A VALUE NEVER RAISES ON A NULL (2026-12-05; the product fixes' round 4, finding B). A
 * user's {@code toOne()} of an empty value raises Pure's error now on lite's door, the row lane's too
 * ({@code Coercions}); the SQL, IQ and Cypher islands' translators wrote {@code toOne} for their own reads of a value
 * SQL's or Cypher's NULL flows through, which never meant that raise. They write the platform's {@code trustOne}
 * ({@code SqlToPure.trustOne}, {@code CypherToPure.TRUST_ONE}); a written empty's {@code toOne} (the raise SQL's database
 * makes) and a scalar subquery's rows keep {@code toOne}. Each island's sum of a NULL quantity is NULL, as SQL and
 * Cypher answer, on every in-process database.
 */
class IslandNullFlowTest {

    @Test
    void aNullFlowsThroughEachIslandsArithmetic() throws Exception {
        Map<String, Object> cases = new LinkedHashMap<>();
        List<List<Object>> sums = List.of(List.of(1L, 10L), Arrays.asList(2L, null));
        cases.put("|#SQL{SELECT ID AS id, QTY + QTY AS s FROM tb('p::DB.OT') ORDER BY ID}#", sums);
        cases.put("|#IQ{SELECT ID AS id, QTY + QTY AS s FROM tb('p::DB.OT') ORDER BY ID}#", sums);
        cases.put("|#Cypher{MATCH (o:O) RETURN o.id AS id, o.qty + o.qty AS s ORDER BY id}#", sums);
        List<String> wrong = new ArrayList<>();
        for (var backend : TestBackends.inProcess()) {
            String model = ToOneOverAPathTest.MODEL.formatted(backend.type());
            for (Map.Entry<String, Object> c : cases.entrySet()) {
                try (Connection connection = backend.open()) {
                    Lean.Result r = Lean.established(model, c.getKey(), "p::RT", connection);
                    if (!c.getValue().equals(r.rows())) {
                        wrong.add(backend.type() + ": " + c.getKey() + " -> " + r.rows());
                    }
                } catch (RuntimeException e) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        assertEquals(List.of(), wrong, "every island on every database");
    }
}
