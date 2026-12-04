// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import java.util.List;

/**
 * LEGEND-ENGINE'S SEED SQL FOR ITS TESTS (census C07a and C07b of the one-edition program; the user's ruling of
 * 2026-12-03, plan of record item 35, "Yes to the first two"): their seeds' setup SQL in legend-engine's text, the
 * edge's own. Since build 3 (2026-12-04, the user's ruling "Okay we can delete the second PlanGen") no plan or SQL text
 * and no plan handle is answered here: each is refused by name, as at every door. The text of a deprecated
 * {@code toDDL} generator legend-engine's tests call was answered here too, by the step after inlining the planner
 * handed a body's statements to ({@code edge.EnginePlans.AFTER_INLINING}), until build 3's commit Z, the same day: it
 * is answered at the door's input since ({@link UpstreamDdlTexts}).
 * Installed in a run's options by the doors that run those tests alone: the tests' harness's door definition
 * ({@code compat.HarnessDoor.dressed}) and legend-engine's project door ({@link EngineProjectAudience}); until then a
 * facet of the edge's styles, {@code PureText.UPSTREAM} and {@code ENGINE_TESTS} (one constant since build 4, 2026-12-04, {@code PureText.EDGE_CONNECTION}), asked inside the planner.
 */
public final class EnginePlanTexts implements com.legend.testplan.UpstreamPlans {

    /** The one instance. */
    public static final EnginePlanTexts INSTANCE = new EnginePlanTexts();

    private EnginePlanTexts() {
    }

    @Override
    public List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return com.legend.edge.EnginePlans.engineSeedSql(csv, db, lookup);
    }

    @Override
    public List<String> engineSeedSqlFromRecords(List<List<String>> records, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return com.legend.edge.EnginePlans.engineSeedSqlFromRecords(records, db, lookup);
    }

    // (check(body), which admitted every body: deleted with the hook member, 2026-12-04, the audit of build 3 of the one-edition program, its fix F1)
}
