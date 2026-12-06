// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

/** SPIKE 4 (one-equality spikes, 2026-12-06; scratch branch only, never landed): what lite's own door answers for two
 *  literal tables whose same-named column is Integer on one side and Float on the other, against one Integer value
 *  compared with one Float value. Prints each outcome; asserts nothing. */
class SpikeTableKindsProbeTest {

    private static final String MODEL = """
            ###Pure
            Class p::Party { id: Integer[1]; }
            ###Relational
            Database p::DB ( Table PARTY (ID INTEGER PRIMARY KEY) )
            ###Mapping
            Mapping p::M ( p::Party: Relational { ~mainTable [p::DB] PARTY id: PARTY.ID } )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nPARTY\\nID\\n1\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    @Test
    void probe() {
        List<String> queries = List.of(
                "|#TDS\n v\n 1\n# == #TDS\n v\n 1.0\n#",
                "|#TDS\n v\n 1\n# == #TDS\n v\n 2.5\n#",
                "|!(#TDS\n v\n 1\n# == #TDS\n v\n 1.0\n#)",
                "|hasSameElements(#TDS\n v\n 1\n#, #TDS\n v\n 1.0\n#)",
                "|#TDS\n id, v\n 1, 1\n# == #TDS\n id, v\n 1, 1.0\n#",
                "|#TDS\n id\n 1\n#->extend(~v: x|2) == #TDS\n id\n 1\n#->extend(~v: x|2.0)",
                "|#TDS\n id\n 1\n#->extend(~v: x|2) == #TDS\n id\n 1\n#->extend(~v: x|2D)",
                "|#TDS\n id\n 1\n#->extend(~v: x|2) == #TDS\n id\n 1\n#->extend(~v: x|2.50D)",
                "|#TDS\n id\n 1\n#->extend(~v: x|2.5D) == #TDS\n id\n 1\n#->extend(~v: x|2.50D)",
                "|#TDS\n id\n 1\n#->extend(~v: x|%2020-01-01T10:00) == #TDS\n id\n 1\n#->extend(~v: x|%2020-01-01T10:00:00.000)",
                "|#TDS\n id\n 1\n#->extend(~v: x|%2020-01-01) == #TDS\n id\n 1\n#->extend(~v: x|%2020-01-01)",
                "|1 == 1.0",
                "|1 == 2.5",
                "|[1, 2]->filter(x | $x > 0) == [1.0, 2.0]");
        StringBuilder report = new StringBuilder("\n==== SPIKE 4 ====\n");
        for (var backend : TestBackends.inProcess()) {
            String model = MODEL.formatted(backend.type());
            for (String q : queries) {
                String outcome;
                try (Connection connection = backend.open()) {
                    Lean.Result r = Lean.established(model, q, "p::RT", connection);
                    outcome = "ANSWER " + r.rows();
                } catch (Throwable t) {
                    outcome = "REFUSED " + t.getClass().getSimpleName() + ": " + String.valueOf(t.getMessage())
                            .replace('\n', ' ');
                }
                report.append(backend.type()).append(" | ").append(q.replace("\n", "\\n")).append(" | ")
                        .append(outcome).append('\n');
            }
        }
        report.append("==== END SPIKE 4 ====\n");
        System.out.println(report);
    }
}
