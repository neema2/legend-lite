// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * THE PLAN OF AN ASSERT A DOOR HANDED ITS EDGE: a carried side's planning failure (the one-seam program's build 1 and
 * its audit, 2026-12-04, fix 6). An error of a class the plan's closed list names rides to the edge as its record; any
 * other is no value and raises as itself, as a compared side's planning failure raises (until the audit, its class name
 * and message rode as a value).
 */
class EdgeJudgedPlansTest {

    @Test
    void aListedPlanningFailureRidesAsItsRecord() {
        com.legend.testexecutionplan.Failure f = EdgeJudgedPlans.listedFailure(
                new com.legend.error.NotImplementedException("the planner refuses this read"));
        assertEquals(com.legend.testexecutionplan.Failure.Kind.NOT_IMPLEMENTED, f.kind());
        assertEquals("the planner refuses this read", f.message());
    }

    @Test
    void anUnlistedPlanningFailureRaisesAsItself() {
        IllegalStateException defect = new IllegalStateException("a defect of lite's");
        assertSame(defect, assertThrows(IllegalStateException.class, () -> EdgeJudgedPlans.listedFailure(defect)));
        UnsupportedOperationException other = new UnsupportedOperationException("no such shape");
        assertSame(other, assertThrows(UnsupportedOperationException.class,
                () -> EdgeJudgedPlans.listedFailure(other)));
    }

    /** An error of lite's own that the plan's closed list does not name, and no JDK class: it raises too (the build's
     *  second audit, 2026-12-04: the tests above used JDK classes alone, which the base's partition rethrew as well, so
     *  they did not bite; the base kept this one as its class name and message). */
    @Test
    void anUnlistedNonJdkPlanningFailureRaisesAsItself() {
        UnlistedRefusal unlisted = new UnlistedRefusal("a refusal no list names");
        assertSame(unlisted, assertThrows(UnlistedRefusal.class, () -> EdgeJudgedPlans.listedFailure(unlisted)));
    }

    /** A carried side is planned ONCE (fix 6): the node's planner hands the sides' planner the side it planned, which
     *  plans none of its own. The ask's value here is a variable no let binds, which would raise if it were planned
     *  again; the planner's inputs are absent, so any planning would fail. */
    @Test
    void aCarriedSidePlannedOnceIsNotPlannedAgain() {
        JudgePlans.PlannedSide once = new JudgePlans.PlannedSide(
                new com.legend.testexecutionplan.TestPlan.Side.Constant(java.util.List.of(
                        new com.legend.executionplan.ExecutionPlan.Column("value", "String",
                                new com.legend.executionplan.ExecutionPlan.Multiplicity(1, 1), null, null, null)),
                        java.util.List.of(java.util.List.of("a")), false),
                JudgePlans.Kind.CONSTANT, null, null, null, null);
        HostSides.Ask carried = new HostSides.Ask(new com.legend.compiler.spec.typed.TypedVariable("unbound",
                com.legend.compiler.element.type.ExprType.one(com.legend.compiler.element.type.Type.Primitive.STRING)),
                false, HostSides.Fold.TOKENS, null, null, java.util.List.of(), once);
        HostSides.Planned planned = HostSides.plan("assertEquals", java.util.List.of(carried), java.util.List.of(),
                null, null);
        assertEquals(1, planned.sides().size());
        assertSame(once, planned.sides().get(0));
    }

    private static final class UnlistedRefusal extends RuntimeException {

        UnlistedRefusal(String message) {
            super(message);
        }
    }
}
