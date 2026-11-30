// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * WHAT A TEST HARNESS ADDS TO THE EDGE'S DIALECTS, AND NOTHING ELSE (step 9's S11, 2026-11-30; the user's ruling of
 * that day: "fix properly AND do the harness rename"). legend-engine's own tests are replayed on databases they were not
 * written for, which needs two things no product road does: legend-engine's H2 text translated for the database the
 * lane runs ({@link #raw}), and legend-engine's implicit scan order made explicit ({@link #scanOrderPasses}). The edge's
 * corpus dialects ({@code CorpusDialects}) ask these hooks for exactly those two arms; a style carries them only when
 * the harness makes it ({@link PureText#withCorpusHooks}). Until this slice the harness subclassed the edge's two dialects and reached a
 * package-private factory taking any dialect at all -- an open door the shared package hid; this is the one door, and
 * {@code PlanStyleSurfaceTest} and {@code HookRulingTest} hold who walks through it.
 */
public interface CorpusHooks {

    /** The statement a raw {@code executeInDb} sends on {@code database} for one written for {@code writtenFor} (the
     *  dialect its connection declares, or null): legend-engine's H2 text translated, or {@code statement} as written. A
     *  spelling arm: the text, no decision about a value. */
    String raw(DatabaseType database, String statement, @com.legend.base.Nullable String writtenFor);

    /** The passes that make an implicit scan order explicit on DuckDB, the only dialect with such a slot. */
    java.util.List<com.legend.sql.SqlRewriter> scanOrderPasses();
}
