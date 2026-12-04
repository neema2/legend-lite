// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.error.NotImplementedException;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A printed side at a run with no edge (lite's own run, {@link NoEdgeRun}) is refused by name, whatever its operand
 * holds (AGENTS.md invariant 4; the one-seam program's build C, 2026-12-04). Until that build the run answered a
 * one-value print of an operand that held no value empty without asking its hearing, so lite's run judged such a side
 * (an assertEmpty over it held) where it refuses every other printed side: now the hearing is asked once for every
 * printed side, and the product's refuses each.
 */
class NoEdgeRunPrintedTest {

    private static final List<ExecutionPlan.Column> ONE = List.of(new ExecutionPlan.Column("x", "String",
            new ExecutionPlan.Multiplicity(1, 1), null, null, null));

    @Test
    void aOneValuePrintOfAnEmptyOperandIsRefusedByName() {
        for (TestPlan.Side.Printed.Answers answers : TestPlan.Side.Printed.Answers.values()) {
            NotImplementedException e = assertThrows(NotImplementedException.class,
                    () -> hearing().printed(null, answers, true, ONE, List.of()), answers.name());
            assertTrue(e.getMessage().startsWith("a side printed at the compatibility edge "), e.getMessage());
            List<List<Object>> nullCell = new ArrayList<>();
            nullCell.add(java.util.Collections.singletonList(null));
            assertThrows(NotImplementedException.class, () -> hearing().printed(null, answers, true, ONE, nullCell),
                    answers.name());
        }
    }

    @Test
    void aPrintOfAnOperandWithValuesIsRefusedByName() {
        for (TestPlan.Side.Printed.Answers answers : TestPlan.Side.Printed.Answers.values()) {
            assertThrows(NotImplementedException.class,
                    () -> hearing().printed(null, answers, false, ONE, List.of(List.of("a"))), answers.name());
        }
    }

    @Test
    void litesWordsOfACaughtErrorAreItsOwnMessage() {
        assertEquals("raised", hearing().caught(new IllegalStateException("raised")));
        assertEquals("null", hearing().caught(new IllegalStateException()));
        assertEquals(hearing().caught(new IllegalStateException("x")),
                NoEdgeRun.productWords(new IllegalStateException("x")));
    }

    private static EdgeHearing hearing() {
        var target = new ExecutionPlan.Target(new ExecutionPlan.Database.Platform(
                com.legend.planner.ConnectionPlans.type(com.legend.database.Databases.PLATFORM), null),
                List.of(), List.of(), null, null, null);
        var verdict = new TestPlan.Verdict(1, "assert", "assert", List.of(), null, null, false);
        TestPlan plan = new TestPlan(List.of(), List.of(new TestPlan.Verdicts(List.of(verdict), null, null)),
                TestPlan.Judge.HOST, Map.of(), Map.of(), false, target,
                new com.legend.testexecutionplan.BodyFacts(false, false, true, "A",
                        "meta::pure::functions::boolean::equal_Any_MANY__Any_MANY__Boolean_1_"));
        return NoEdgeRun.NONE.open(plan, null, java.util.UUID.randomUUID());
    }
}
