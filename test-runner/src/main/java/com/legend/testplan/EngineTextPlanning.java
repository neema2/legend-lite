// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * THE TEST PLANNER, AS THE CORPUS'S SQL-TEXT DOOR READS IT (W9's judge half, S2c, the orchestrator's ruling of
 * 2026-11-16: one public facade, one architecture row): the door that recognises an assert on legend-engine's SQL text
 * ({@code compat.SqlTextAtTheDoor}) is the compatibility edge's, and the reads it makes of the test planner and the
 * lowering go through here -- a paged chain's population, the enumerations the referee decodes, a date-time's spelling
 * in a connection's zone. Each method forwards one call; nothing here decides or evaluates.
 * {@code ArchitectureTest.PLANNER_ENTRIES} lists each member the edge reaches, by its full signature and for its callers
 * alone; {@code OpenClassMembersTest} pins the whole member set.
 *
 * <p>(The environment's parts, the old arm's text ask and its planned answer, a side planned under its collector, the
 * plan's appeals by number and the arm's checks: deleted with the old SQL-text arm, the one-seam program's build 1,
 * 2026-12-04.)
 */
@com.legend.base.OpenLine("C4") public final class EngineTextPlanning {

    private EngineTextPlanning() {
    }

    /** {@code read} without its tail page: a paged chain's population, or null where the chain carries no page. */
    public static @com.legend.base.Nullable TypedSpec unpagedRead(TypedSpec read) {
        return AssertVerdicts.unpagedRead(read);
    }

    /** The enumerations the referee decodes for rows under {@code mappingFqn} and {@code classFqn} of {@code shape}. */
    public static com.legend.testexecutionplan.EnumFacts enumsOf(ModelContext ctx,
            @com.legend.base.Nullable String mappingFqn, @com.legend.base.Nullable String classFqn,
            com.legend.testexecutionplan.@com.legend.base.Nullable SideShape shape) {
        return JudgmentFacts.enumsOf(ctx, mappingFqn, classFqn, shape);
    }

    // ---- the lowering's reads ---------------------------------------------------------------------------------------

    public static @com.legend.base.Nullable String isoTimestamp(com.legend.values.PureDateLiteral value) {
        return com.legend.lowering.LiteralSpelling.isoTimestamp(value);
    }

    public static String inZone(String iso, String zone) {
        return com.legend.lowering.LiteralSpelling.inZone(iso, zone);
    }
}
