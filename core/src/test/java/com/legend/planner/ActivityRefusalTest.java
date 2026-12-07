// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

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
        DialectCapability dialects = new DialectCapability("no spelling for LIST_FILTER");
        // still a DialectCapability (its readers key on the class), the dialect's own as its cause
        DialectCapability refused = assertThrows(DialectCapability.class,
                () -> PlanAllocations.activityOrRefused(() -> {
                    throw dialects;
                }));
        assertEquals("an execute()'s activity SQL the dialect cannot write, refused by name: no spelling for LIST_FILTER",
                refused.getMessage());
        assertSame(dialects, refused.getCause());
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
