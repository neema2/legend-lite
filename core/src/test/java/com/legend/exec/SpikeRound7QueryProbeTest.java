// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;

import org.junit.jupiter.api.Test;

/** SPIKE 7 (scratch branch only, never landed): the audit's shapes as product queries, printed per database; run on
 *  main and on the spike and compared line by line. */
class SpikeRound7QueryProbeTest {

    static final String MODEL = """
            ###Pure
            Class p::Party { id: Integer[1]; amt: Decimal[1]; nm: String[1]; at: DateTime[1]; day: StrictDate[1]; opt: DateTime[0..1]; }
            Class p::K { name: String[1]; }
            ###Relational
            Database p::DB ( Table PARTY (ID INTEGER PRIMARY KEY, AMT DECIMAL(10,2), NM VARCHAR(20), AT TIMESTAMP, DAY DATE, OPT TIMESTAMP) )
            ###Mapping
            Mapping p::M ( p::Party: Relational { ~mainTable [p::DB] PARTY id: PARTY.ID, amt: PARTY.AMT, nm: PARTY.NM, at: PARTY.AT, day: PARTY.DAY, opt: PARTY.OPT } )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nPARTY\\nID,AMT,NM,AT,DAY,OPT\\n1,2.00,a,2020-01-01 10:00:00,2020-01-01,\\n2,3.50,b,2020-01-02 11:00:00.500,2020-01-02,2020-01-02 11:00:00\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;
    static final String AB = "#TDS\\n id, s\\n 1, x\\n 2, y\\n#";
    static final String BA = "#TDS\\n id, s\\n 2, y\\n 1, x\\n#";
    static final String ABB = "#TDS\\n id, s\\n 1, x\\n 2, y\\n 2, y\\n#";
    static final String STORE = "p::Party.all()->project(~[id: x|$x.id, at: x|$x.at])->sort(~id->ascending())";
    static final String ONE = "p::Party.all()->filter(x|$x.id == 1)";
    static final String TWO = "p::Party.all()->filter(x|$x.id == 2)";


    static final String[][] QUERIES = {
        {"dt ==", "|%2020-01-01T10:00 == %2020-01-01T10:00:00.000"},
        {"dt !=", "|%2020-01-01T10:00:00.000 != %2020-01-01T10:00:00"},
        {"dt <", "|%2020-01-01T10:00 < %2020-01-01T10:00:00.000"},
        {"dt <=", "|%2020-01-01T10:00:00.000 <= %2020-01-01T10:00"},
        {"dt optional null-safe", "|[%2020-01-01T10:00]->first() == [%2020-01-01T10:00:00.000]->first()"},
        {"dt list ==", "|[%2020-01-01T10:00]->filter(x|true) == [%2020-01-01T10:00:00.000]"},
        {"dt list hasSameElements", "|hasSameElements([%2020-01-01T10:00, %2020-01-02T10:00]->filter(x|true), [%2020-01-02T10:00:00.000, %2020-01-01T10:00:00.000])"},
        {"dt in", "|%2020-01-01T10:00 ->in([%2020-01-01T10:00:00.000, %2020-01-02T10:00])"},
        {"dt contains", "|[%2020-01-01T10:00:00.000, %2020-01-02T10:00]->contains(%2020-01-01T10:00)"},
        {"dt table ==", "|#TDS\n id\n 1\n#->extend(~d: x|%2020-01-01T10:00) == #TDS\n id\n 1\n#->extend(~d: x|%2020-01-01T10:00:00.000)"},
        {"dt sort", "|[%2020-01-01T10:00:00.000, %2020-01-01T09:00, %2020-01-01T10:00]->sort()"},
        {"dt max", "|[%2020-01-01T10:00, %2020-01-01T10:00:00.000]->max()"},
        {"store dt filter", "|p::Party.all()->filter(x|$x.at == %2020-01-02T11:00:00.5)->map(x|$x.id)"},
        {"store dt < ", "|p::Party.all()->filter(x|$x.at < %2020-01-01T10:00:00.000)->map(x|$x.id)"},
        {"store opt null-safe", "|p::Party.all()->filter(x|$x.opt == %2020-01-02T11:00)->map(x|$x.id)"},
        {"held kinds query", "|p::Party.all()->filter(x|$x.id == 1)->map(x|$x.amt->cast(@Number))->toOne() == p::Party.all()->filter(x|$x.id == 1)->map(x|$x.id->cast(@Number))->toOne()"}
    };

    @Test
    void probe() {
        StringBuilder out = new StringBuilder("\n==== R7Q ====\n");
        for (var backend : TestBackends.inProcess()) {
            for (String[] q : QUERIES) {
                String got;
                try (Connection c = backend.open()) {
                    got = "ANSWER " + Lean.established(MODEL.formatted(backend.type()), q[1], "p::RT", c).rows();
                } catch (Throwable t) {
                    got = "REFUSED " + t.getClass().getSimpleName() + ": " + String.valueOf(t.getMessage());
                }
                got = got.replace('\n', ' ');
                out.append("R7Q\t").append(backend.type()).append('\t').append(q[0]).append('\t')
                        .append(got.length() > 240 ? got.substring(0, 240) : got).append('\n');
            }
        }
        System.out.println(out.append("==== END R7Q ====\n"));
    }
}
