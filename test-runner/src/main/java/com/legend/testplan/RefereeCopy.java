// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.setup.CsvSeed;
import com.legend.setup.LoadSteps;
import com.legend.sql.dialect.SqlDialect;

import java.util.List;
import java.util.function.Supplier;

/**
 * THE REFEREE'S COPY OF A SEED (docs/DATA_DELIVERY_DESIGN_2026_11_10.md section 1.1, A2: "the planner renders the same
 * rows a second time in H2's dialect and carries that copy as the edge's data"; B2b, 2026-11-11: a load, its rows a
 * content blob by digest, as the plan's are). The test runner's since step 9's S7 (2026-11-30): until then the core's
 * seed planner wrote it ({@code setup.CsvSeed.Planned}, {@code planner.LoadPlanner.seeds}); the core now hands the steps
 * and their plan, and the copy is made here from them -- the platform's DDL and the rows' inserts in the referee's
 * dialect, an author's statement as its author wrote it, ONE step of the copy per load step, in the steps' order, as the
 * edge records the copy's steps by the places of the plan's that ran ({@code CompatEdge.seeded}).
 */
public final class RefereeCopy {

    /** The database the SQL-text replay referee runs on: its ledger records DDL in this database's spelling
     *  ({@code database.Databases.REPLAY_REFEREE} until step 9's S7). */
    public static final DatabaseType DATABASE = DatabaseType.H2;

    private RefereeCopy() {
    }

    /** The referee's copy of {@code steps}, which plan as {@code planned}: made in the referee's dialect when an edge first
     *  asks for it, once (the A checkpoint's tenets audit, 8, 2026-11-10: demand-driven). */
    public static Supplier<LoadSteps> of(List<CsvSeed.Step> steps, LoadSteps planned) {
        return of(steps, planned, com.legend.database.Databases.dialect(DATABASE));
    }

    /** {@link #of(List, LoadSteps)} in {@code referee}'s dialect. */
    public static Supplier<LoadSteps> of(List<CsvSeed.Step> steps, LoadSteps planned, SqlDialect referee) {
        List<CsvSeed.Step> kept = List.copyOf(steps);
        return new Once(() -> {
            LoadSteps.Builder copy = new LoadSteps.Builder();
            for (CsvSeed.Step step : kept) {
                switch (step) {
                    // an author's statements as written: the referee runs the engine's H2 text
                    case CsvSeed.Step.Sql blob -> com.legend.sql.RawSql.splitStatements(blob.text())
                            .forEach(copy::statement);
                    // the rows as the referee's columns keep them: the refusal of a cell finer than its column is the
                    // plan's target's, never the referee's (a SQLite target keeps nine digits its referee's H2 does not)
                    case CsvSeed.Step.Rows rows -> copy.add(LoadSteps.blob(rows.load().writtenIn(referee),
                            rows.load().where()));
                    case CsvSeed.Step.Schema d -> step.texts(referee).forEach(copy::statement);
                    case CsvSeed.Step.Clear c -> step.texts(referee).forEach(copy::statement);
                    // a foreign text read into the tree: the referee's H2 writes it back from the tree
                    case CsvSeed.Step.Values v -> step.texts(referee).forEach(copy::statement);
                }
            }
            LoadSteps built = copy.build();
            if (planned.steps().size() != built.steps().size()) {
                throw new IllegalStateException("a seed's " + planned.steps().size() + " step(s) and its referee's "
                        + built.steps().size() + " step(s): the edge records the copy's steps by the places of the"
                        + " plan's that ran");
            }
            return built;
        });
    }

    /** {@code make}'s value, made on its first {@link #get} and kept. */
    private static final class Once implements Supplier<LoadSteps> {
        private final Supplier<LoadSteps> make;
        private @com.legend.base.Nullable LoadSteps made;

        Once(Supplier<LoadSteps> make) {
            this.make = make;
        }

        @Override
        public synchronized LoadSteps get() {
            LoadSteps m = made;
            if (m == null) {
                m = make.get();
                made = m;
            }
            return m;
        }
    }
}
