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
}
