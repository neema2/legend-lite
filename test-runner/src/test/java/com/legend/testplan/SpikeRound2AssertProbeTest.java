// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.error.AssertFailed;
import com.legend.testbackend.TestBackends;
import com.legend.testdoor.ExecuteOptions;
import com.legend.testing.Program;

import org.junit.jupiter.api.Test;

/** SPIKE 1, ROUND 2 (scratch branch only, never landed): assertEquals and assertSameElements of two tables, pair by
 *  pair, under the host and the database judge, printed on every in-process database; run on main and on the
 *  spike and compared line by line. */
class SpikeRound2AssertProbeTest {

    static final String MODEL = """
            ###Pure
            Class p::Party { id: Integer[1]; amt: Decimal[1]; nm: String[1]; }
            ###Relational
            Database p::DB ( Table PARTY (ID INTEGER PRIMARY KEY, AMT DECIMAL(10,2), NM VARCHAR(20)) )
            ###Mapping
            Mapping p::M ( p::Party: Relational { ~mainTable [p::DB] PARTY id: PARTY.ID, amt: PARTY.AMT, nm: PARTY.NM } )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nPARTY\\nID,AMT,NM\\n1,2.00,a\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    static final String ONE = "#TDS\n id\n 1\n#";
    static final String STORE = "p::Party.all()->project(~[id: p|$p.id, amt: p|$p.amt])->sort(~id->ascending())";
    static final String STORE_S = "p::Party.all()->project(~[id: p|$p.id, s: p|$p.nm])->sort(~id->ascending())";
    static String ext(String col, String value) {
        return ONE + "->extend(~" + col + ": x|" + value + ")";
    }
    /** {name, left, right}: the round-2 pairs (the audit of spike 1's B.1, 2026-12-06). */
    static final String[][] PAIRS = {
        {"int-vs-decimal same", ext("v", "2"), ext("v", "2D")},
        {"int-vs-decimal other", ext("v", "2"), ext("v", "2.50D")},
        {"decimal two scales", ext("v", "2.5D"), ext("v", "2.50D")},
        {"store decimal vs written decimal same", STORE, ext("amt", "2.00D")},
        {"store decimal vs written decimal other scale", STORE, ext("amt", "2D")},
        {"store decimal vs written decimal other", STORE, ext("amt", "2.5D")},
        {"store decimal vs written integer", STORE, ext("amt", "2")},
        {"int-vs-float", ext("v", "2"), ext("v", "2.0")},
        {"strict time same", ext("t", "%10:30:00"), ext("t", "%10:30:00")},
        {"strict time other", ext("t", "%10:30:00"), ext("t", "%11:30:00")},
        {"variant same", ext("v", "1->toVariant()"), ext("v", "1->toVariant()")},
        {"number same", ext("v", "1->cast(@Number)"), ext("v", "1->cast(@Number)")},
        {"number int vs float", ext("v", "1->cast(@Number)"), ext("v", "1.0->cast(@Number)")},
        {"any same", ext("v", "1->cast(@Any)"), ext("v", "1->cast(@Any)")},
        {"abstract date same", ext("d", "%2020-01-01->cast(@Date)"), ext("d", "%2020-01-01->cast(@Date)")},
        {"hour date-time same", ext("d", "%2020-01-01T10"), ext("d", "%2020-01-01T10")},
        {"date-time two precisions", ext("d", "%2020-01-01T10:00"), ext("d", "%2020-01-01T10:00:00.000")},
        {"date-time other", ext("d", "%2020-01-01T10:00"), ext("d", "%2020-01-01T11:00")},
        {"day same", ext("d", "%2020-01-01"), ext("d", "%2020-01-01")},
        {"nil vs nil", ext("v", "[]"), ext("v", "[]")},
        {"nil vs integer", ext("v", "[]"), ext("v", "1")},
        {"store string vs written string", STORE_S, ext("s", "'a'")},
        {"store string vs written integer", STORE_S, ext("s", "1")},
    };

    /** K1 and K2 (spike 5, 2026-12-06): the AssertBarTest bodies spike 2 moved, as asserts. */
    static final String[] K_BODIES = {
        "{|assertEquals(%2020-01-01T10:00:00.000+0000, %2020-01-01T10:00:00+0000)}",
        "{|assertEquals(%2020-01-01T10:00:00.5, %2020-01-01T10:00:00.500)}",
        "{|assertEquals(%2020-01-01T10:00:00, [%2020-01-01T10:00:00.000, %2020-01-01T11:00:00]->at(0))}",
        "{|assertNotEquals(%2020-01-01T10:00:00.000, %2020-01-01T10:00:00)}",
        "{|assertEquals(%2020-01-01T10:00:00.5, [%2019-01, %2020-01-01T10:00:00.500]->at(1))}",
        "{|assertEquals(%2407-05-19T19:15:12, %2407-05-19T19:15:12.000)}",
        "{|assertEquals(%25489-01-01T10:00:00, %25489-01-01T10:00:00.000)}",
        "{|assertEquals(%2020-01-01T10:00:00.123456789, [%2019-01-01, %2020-01-01T10:00:00.123456789]->max())}",
        "{|assertEquals(%2020-01-01T10:00, [%2019-01-01, %2020-01-01T10:00:00]->max())}",
        "{|assertEquals(%2020-01-02T00:00, [%2020-01-02, %2020-01-01T00:00]->at(0))}",
    };

    @Test
    void kBodies() {
        StringBuilder out = new StringBuilder("\n==== ROUND2 KA ====\n");
        for (var backend : TestBackends.inProcess()) {
            for (String body : K_BODIES) {
                for (PlanningOptions.JudgeMode mode : new PlanningOptions.JudgeMode[] {
                        PlanningOptions.JudgeMode.HOST, PlanningOptions.JudgeMode.DATABASE}) {
                    String got;
                    try {
                        Program.runFresh(MODEL.formatted(backend.type()), body, "p::RT", backend.type(),
                                ExecuteOptions.NONE.withJudgeMode(mode), com.legend.testexec.NoEdgeRun.NONE);
                        got = "pass";
                    } catch (AssertFailed f) {
                        got = "AssertFailed: " + f.getMessage();
                    } catch (Throwable t) {
                        got = t.getClass().getSimpleName() + ": " + t.getMessage();
                    }
                    got = got.replace('\n', ' ');
                    out.append("R2KA\t").append(backend.type()).append('\t').append(body).append('\t')
                            .append(mode).append('\t').append(got.length() > 220 ? got.substring(0, 220) : got)
                            .append('\n');
                }
            }
        }
        System.out.println(out.append("==== END ROUND2 KA ====\n"));
    }

    @Test
    void probe() {
        StringBuilder out = new StringBuilder("\n==== ROUND2 ASSERT ====\n");
        for (var backend : TestBackends.inProcess()) {
            for (String[] pair : PAIRS) {
                for (String form : new String[] {"assertEquals", "assertSameElements"}) {
                    for (PlanningOptions.JudgeMode mode : new PlanningOptions.JudgeMode[] {
                            PlanningOptions.JudgeMode.HOST, PlanningOptions.JudgeMode.DATABASE}) {
                        String body = "{|" + form + "(" + pair[1] + ", " + pair[2] + ")}";
                        String got;
                        try {
                            Program.runFresh(MODEL.formatted(backend.type()), body, "p::RT", backend.type(),
                                    ExecuteOptions.NONE.withJudgeMode(mode), com.legend.testexec.NoEdgeRun.NONE);
                            got = "pass";
                        } catch (AssertFailed f) {
                            got = "AssertFailed: " + f.getMessage();
                        } catch (Throwable t) {
                            got = t.getClass().getSimpleName() + ": " + t.getMessage();
                        }
                        got = got.replace('\n', ' ');
                        out.append("R2A\t").append(backend.type()).append('\t').append(pair[0]).append('\t')
                                .append(form).append('\t').append(mode).append('\t')
                                .append(got.length() > 220 ? got.substring(0, 220) : got).append('\n');
                    }
                }
            }
        }
        System.out.println(out.append("==== END ROUND2 ASSERT ====\n"));
    }
}
