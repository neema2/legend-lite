// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureText;

import com.legend.database.PlanStyle;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

/**
 * THE TESTS' RENDER TARGET (2026-11-26, the edition program's step 9, slice 2): the edge's styles as legend-engine's
 * own tests need them run on a database they were not written for. One hook is test machinery and no product's:
 * legend-engine's H2 text translated for DuckDB and Postgres ({@link RawSqlBoundary}: a test body's
 * {@code executeInDb} text and its inline setup SQL, written for the H2 its connection declares, when the lane runs it
 * elsewhere). (The second, legend-engine's scan order made explicit for the corpus lanes, was deleted 2026-11-30: step
 * 8's part B's B9, carried by step 9, register row S446.) Until slice 2 the edge's own dialects carried both, in the
 * product's sources;
 * a shipped road never reached either (the product's door refuses a statement's own SQL text and inline seeds, and a
 * declared connection's setup SQL is rendered by the dialect of the database it declares).
 *
 * <p>ALL OF IT IS THE HARNESS'S, AND THE CORE OPENS NOTHING FOR IT (step 9's S11, 2026-11-30; the user: "Can we put
 * the dialect extensions in the test side instead and not make them public?"). Its DuckDB and Postgres subclass the
 * product's own dialects, whose {@code raw} is a spelling arm a subclass may override already; every other database's dialect is the edge's ({@link PureText#dialect}). Each style here is one of
 * {@link PureText}'s in every facet, form and edition ({@link Style}, which wraps it). (Each judged legend-engine's SQL
 * text with the harness's arm, {@link EdgeEngineTestText}, until 2026-12-02, the one-edition program's L8: the door
 * definition installs that arm in a run's options, {@code HarnessDoor.dressed}; the shipped edge's styles judged none
 * since step 9's S3.) Until this slice the harness shared the edge's package and reached a package-private factory there,
 * and a first cut of this slice gave the edge a public door for the hooks; both are gone.
 */
public final class HarnessText {

    private HarnessText() {
    }

    /** {@link PureText#UPSTREAM} for a test that sends legend-engine's H2 text to DuckDB or Postgres (core's edge
     *  tests of {@code executeInDb} and of the referee's replay). */
    public static final PlanStyle UPSTREAM = new Style(PureText.UPSTREAM);

    /** {@link PureText#ENGINE_TESTS} for the relational corpus's lanes. */
    public static final PlanStyle ENGINE_TESTS = new Style(PureText.ENGINE_TESTS);

    /** The harness's dialect of {@code type}: the edge's (spike A: no writer of its own). */
    public static SqlDialect dialect(DatabaseType type) {
        return PureText.dialect(type);
    }

    // (isHarnessStyle(PlanStyle), whether a style was one of this class's, asked by the SQL-text arm's appeal gate:
    // deleted 2026-12-02, the one-edition program's L8, census C09 -- the arm is installed by the harness's door, never a
    // facet of these styles, and appeals wherever it runs)

    /** One of the edge's styles, {@code base}, in every facet, form and edition, its dialects this class's
     *  ({@link #dialect}). (It answered the test planner's facet for legend-engine's SQL text with the harness's arm
     *  until 2026-12-02, the one-edition program's L8, census C09: the door definition installs the arm in the run's
     *  options, {@code HarnessDoor.dressed}.)
     *  Private: made by this class's two constants alone (until step 9's S11, 2026-11-30, the edge's
     *  {@code PureText.Redialected}, held there by the outside audit's finding 1 of 2026-11-26). */
    private static final class Style implements PlanStyle {

        private final PlanStyle base;

        private Style(PlanStyle base) {
            this.base = base;
        }

        @Override
        public SqlDialect dialect(DatabaseType type) {
            return HarnessText.dialect(type);
        }

        /** The base style's: the connection its door's tests declare (census C12d). */
        @Override
        public String objectReferenceConnection() {
            return base.objectReferenceConnection();
        }



        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            return base.twoForm(kind, productForm);
        }
    }

    // (DuckDb and Postgres, the product's two SQL writers subclassed to translate legend-engine's H2 text in their raw:
    // deleted by the one-seam program's spike A, 2026-12-03 -- the harness's step after inlining translates it,
    // H2SetupText)
}
