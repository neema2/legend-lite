// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.error.AssertFailed;
import com.legend.testbackend.TestBackends;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testing.Program;

import org.junit.jupiter.api.Test;

/** SPIKE 7 (scratch branch only, never landed): the audit's shapes as asserts under both judges, printed per database;
 *  run on main and on the spike and compared line by line. */
class SpikeRound7AssertProbeTest {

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


    static final String[][] BODIES = {
        {"table in order same", "{|assertEquals(" + AB + ", " + AB + ")}"},
        {"table in order other order", "{|assertEquals(" + AB + ", " + BA + ")}"},
        {"table any order", "{|assertSameElements(" + AB + ", " + BA + ")}"},
        {"table any order duplicate", "{|assertSameElements(" + AB + ", " + ABB + ")}"},
        {"table store dates", "{|assertEquals(#TDS\n id, at\n 1, 2020-01-01T10:00:00\n 2, 2020-01-02T11:00:00.5\n#, " + STORE + ")}"},
        {"contains", "{|assertContains([1, 2, 3], 2)}"},
        {"not contains", "{|assertNotContains([1, 2], 3)}"},
        {"contains date-time precision", "{|assertContains([%2020-01-01T10:00:00.000, %2020-01-02T10:00], %2020-01-01T10:00)}"},
        {"contains store date-time", "{|assertContains(" + TWO + "->map(x|$x.at), %2020-01-02T11:00:00.5)}"},
        {"json same", "{|assertJsonStringsEqual('{\"a\":1,\"b\":2}', '{\"b\":2,\"a\":1}')}"},
        {"json other", "{|assertJsonStringsEqual('{\"a\":1}', '{\"a\":2}')}"},
        {"json store document", "{|assertJsonStringsEqual('[\"a\",\"b\"]', " + "p::Party.all()->map(x|$x.nm)->toJSONString()" + ")}"},
        {"object keyless", "{|assertEquals(^p::K(name='a'), ^p::K(name='a'))}"},
        {"pair", "{|assertEquals(pair(1, 'a'), pair(1, 'a'))}"},
        {"list", "{|assertEquals(list([1, 2]), list([1, 2]))}"},
        {"map", "{|assertEquals(newMap([pair('a', 1)]), newMap([pair('a', 1)]))}"},
        {"mixed list", "{|assertEquals([1, 'a'], [1, 'a']->cast(@Any))}"},
        {"nil", "{|assertEquals([], [])}"},
        {"strict time", "{|assertEquals(%10:30:00, %10:30:00)}"},
        {"variant", "{|assertEquals(1->toVariant(), 1->toVariant())}"},
        {"any", "{|assertEquals(1->cast(@Any), 1->cast(@Any))}"},
        {"number int vs float", "{|assertEquals(1->cast(@Number), 1.0->cast(@Number))}"},
        {"store decimal", "{|assertEquals(2.00D, " + ONE + "->map(x|$x.amt)->toOne())}"},
        {"store decimal other scale", "{|assertEquals(2D, " + ONE + "->map(x|$x.amt)->toOne())}"},
        {"store date-time", "{|assertEquals(%2020-01-01T10:00, " + ONE + "->map(x|$x.at)->toOne())}"},
        {"store date-time subsecond", "{|assertEquals(%2020-01-02T11:00:00.500, " + TWO + "->map(x|$x.at)->toOne())}"},
        {"store day", "{|assertEquals(%2020-01-01, " + ONE + "->map(x|$x.day)->toOne())}"},
        {"store optional empty", "{|assertEquals([], " + ONE + "->map(x|$x.opt))}"},
        {"store optional", "{|assertEquals(%2020-01-02T11:00:00.000, " + TWO + "->map(x|$x.opt)->first())}"},
        {"optional date-time", "{|let o = [%2020-01-01T10:00]->first(); assertEquals(%2020-01-01T10:00:00.000, $o);}"},
        {"let sides", "{|let a = 1; let b = [1, 2]->filter(x|$x < 2)->toOne(); assertEquals($a, $b);}"},
        {"eq", "{|assertEq(1, 1)}"},
        {"eq two exact types", "{|assertEq(1, 1D)}"},
        {"is", "{|assertIs(1, 1)}"},
        {"k1", "{|assertEquals(%2020-01-02T00:00, [%2020-01-02, %2020-01-01T00:00]->at(0))}"},
        {"k2", "{|assertEquals(%2020-01-01T10:00:00.5, %2020-01-01T10:00:00.500)}"},
        {"k2 not equals", "{|assertNotEquals(%2020-01-01T10:00:00.000, %2020-01-01T10:00:00)}"},
        {"k2 max", "{|assertEquals(%2020-01-01T10:00, [%2019-01-01, %2020-01-01T10:00:00]->max())}"},
        {"held kinds number columns", "{|assertEquals(" + ONE + "->map(x|$x.amt->cast(@Number))->toOne(), " + ONE + "->map(x|$x.id->cast(@Number))->toOne())}"}
    };

    @Test
    void probe() {
        StringBuilder out = new StringBuilder("\n==== R7A ====\n");
        for (var backend : TestBackends.inProcess()) {
            for (String[] b : BODIES) {
                for (PlanningOptions.JudgeMode mode : new PlanningOptions.JudgeMode[] {
                        PlanningOptions.JudgeMode.HOST, PlanningOptions.JudgeMode.DATABASE}) {
                    String got;
                    try {
                        Program.runFresh(MODEL.formatted(backend.type()), b[1], "p::RT", backend.type(),
                                ExecuteOptions.NONE.withJudgeMode(mode), com.legend.testexec.NoEdgeRun.NONE);
                        got = "pass";
                    } catch (AssertFailed f) {
                        got = "AssertFailed: " + f.getMessage();
                    } catch (Throwable t) {
                        got = t.getClass().getSimpleName() + ": " + t.getMessage();
                    }
                    got = got.replace('\n', ' ');
                    out.append("R7A\t").append(backend.type()).append('\t').append(b[0]).append('\t').append(mode)
                            .append('\t').append(got.length() > 240 ? got.substring(0, 240) : got).append('\n');
                }
            }
        }
        System.out.println(out.append("==== END R7A ====\n"));
    }
}
