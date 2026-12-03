// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * SETUP SQL WRITTEN FOR ANOTHER DATABASE, AS A LANE'S DATABASE RUNS IT (census C04 of the one-edition program; its map
 * of 2026-12-03, piece C: nothing for legend-engine's tests is inside the core). legend-engine's tests write their
 * setup SQL -- a test body's {@code executeInDb} statements, a written connection's {@code testDataSetupSqls}, an
 * {@code executeInDb} grid read as a relation -- for the H2 their connections declare; the tests' harness runs them on
 * DuckDB and Postgres too. The harness installs a translator here ({@code compat.HarnessDoor}), and the test planner
 * applies it to the body's texts BEFORE the core plans the body ({@link SetupTextStage}) and to each statement of an
 * {@code executeInDb} it plans ({@link EffectPlanner}): the core runs every statement as written, on every database.
 * Where none is installed, a statement runs as written.
 */
public interface SetupText {

    /** {@code statement}, one statement written for {@code writtenFor} (the database its connection declares, by name;
     *  null where none was read), as a session on {@code session} runs it (null: a runtime that names no database). */
    String translated(String statement, @Nullable String writtenFor, @Nullable DatabaseType session);
}
