// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * A COLUMN A STAR PASSED THROUGH, PRUNED INTO ITS OWN PROJECTION, IS READ AS THE SUBSELECT LABELS IT (2026-12-06; the
 * timeseries library's meetings, option (c) of the join keys). A table's column passes through {@code t0.*} under its
 * stored spelling, and a join above the subselect stamps its reference so; {@code SubselectPrune}'s star narrowing then
 * writes the column as an explicit projection, which labels as the query's own. The reference kept the stored spelling:
 * on Postgres, which folds a bare name, {@code SELECT "t0".v AS "V" ...) AS "t1"} was read as {@code "t1".v}, "column
 * t1.v does not exist". The pruner reads each such column as its new label ({@code SubselectPrune.asRelabelled}).
 *
 * <p>Measured before (2026-12-06, the extend of a filtered table with upper-case columns, read through a join):
 * Postgres refused it; H2, DuckDB and SQLite answered.
 */
class NarrowedStarReferenceTest {

    static final String MODEL = """
            ###Relational
            Database p::DB (
              Table UPPER_A (K VARCHAR(20), V DOUBLE)
              Table UPPER_B (K VARCHAR(20), W DOUBLE)
              Table lower_a (k VARCHAR(20), v DOUBLE)
              Table lower_b (k VARCHAR(20), w DOUBLE)
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nUPPER_A\\nK,V\\nA,1\\n,2\\n---\\ndefault\\nUPPER_B\\nK,W\\nA,10\\n,20\\n---\\ndefault\\nlower_a\\nk,v\\nA,1\\n,2\\n---\\ndefault\\nlower_b\\nk,w\\nA,10\\n,20\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: []; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    /** Each side's key read as one value behind its own filter, the two joined on it. */
    private static String keyed(String a, String b, String k, String v, String w) {
        return "|#>{p::DB." + a + "}#->filter(x|$x." + k + "->isNotEmpty())->extend(~ka:x|$x." + k + "->toOne())"
                + "->join(#>{p::DB." + b + "}#->rename(~" + k + ", ~kb0)->filter(x|$x.kb0->isNotEmpty())"
                + "->extend(~kb:x|$x.kb0->toOne()), meta::pure::functions::relation::JoinKind.INNER, {l, r|$l.ka == $r.kb})"
                + "->select(~[" + v + ", " + w + "])";
    }

    /** Each case and its answer, or the text of the error it raises. */
    static Map<String, Object> cases() {
        Map<String, Object> cases = new LinkedHashMap<>();
        cases.put(keyed("UPPER_A", "UPPER_B", "K", "V", "W"), List.of(List.of(1.0, 10.0)));
        cases.put(keyed("lower_a", "lower_b", "k", "v", "w"), List.of(List.of(1.0, 10.0)));
        // no filter on the left: its empty key's toOne raises Pure's error, on every database
        cases.put("|#>{p::DB.UPPER_A}#->extend(~ka:x|$x.K->toOne())->join(#>{p::DB.UPPER_B}#->rename(~K, ~kb0)"
                + "->filter(x|$x.kb0->isNotEmpty())->extend(~kb:x|$x.kb0->toOne()),"
                + " meta::pure::functions::relation::JoinKind.INNER, {l, r|$l.ka == $r.kb})->select(~[V, W])",
                "Cannot cast a collection of size 0 to multiplicity [1]");
        return cases;
    }

    /** The cases {@code backend} answers otherwise. */
    static List<String> wrong(TestBackend backend) throws Exception {
        List<String> wrong = new ArrayList<>();
        String model = MODEL.formatted(backend.type());
        for (Map.Entry<String, Object> c : cases().entrySet()) {
            try (Connection connection = backend.open()) {
                Lean.Result r = Lean.established(model, c.getKey(), "p::RT", connection);
                if (!c.getValue().equals(r.rows())) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + r.rows());
                }
            } catch (RuntimeException e) {
                if (!(c.getValue() instanceof String raised) || !String.valueOf(e.getMessage()).contains(raised)) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        return wrong;
    }

    @Test
    void aColumnAStarPassedIsReadAsItsSubselectLabelsIt() throws Exception {
        List<String> wrong = new ArrayList<>();
        for (TestBackend backend : TestBackends.inProcess()) {
            wrong.addAll(wrong(backend));
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }
}
