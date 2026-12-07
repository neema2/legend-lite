// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.error.NotImplementedException;
import com.legend.sql.DialectCapability;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** An execute()'s activity SQL that its dialect cannot write is refused by name, never recorded as no SQL (census F10b,
 *  2026-12-07; AGENTS.md invariant 4; docs/records/build-g1-fallbacks-2026-12-07/BUILD.md). */
class ActivityRefusalTest {

    @Test
    void aRenderTheDialectCannotWriteIsRefusedByName_inTheseWordsAndTheDialectsOwn() {
        NotImplementedException refused = assertThrows(NotImplementedException.class,
                () -> PlanAllocations.activityOrRefused(() -> {
                    throw new DialectCapability("no spelling for LIST_FILTER");
                }));
        assertEquals("an execute()'s activity SQL the dialect cannot write, refused by name: no spelling for LIST_FILTER",
                refused.getMessage());
    }

    @Test
    void aRenderedActivityIsItsSql_andAnyOtherFailureKeepsItsOwnName() {
        assertEquals("SELECT 1", PlanAllocations.activityOrRefused(() -> "SELECT 1"));
        IllegalArgumentException other = new IllegalArgumentException("its own");
        assertSame(other, assertThrows(IllegalArgumentException.class,
                () -> PlanAllocations.activityOrRefused(() -> {
                    throw other;
                })));
    }
}
