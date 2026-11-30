// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureText;

import com.legend.database.PlanStyle;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;
import com.legend.testplan.EngineTestText;

/**
 * THE TESTS' RENDER TARGET (2026-11-26, the edition program's step 9, slice 2): the edge's styles as legend-engine's
 * own tests need them run on a database they were not written for. Two hooks are test machinery and no product's:
 * legend-engine's H2 text translated for DuckDB and Postgres ({@link RawSqlBoundary}: a test body's
 * {@code executeInDb} text and its inline setup SQL, written for the H2 its connection declares, when the lane runs it
 * elsewhere), and legend-engine's scan order made explicit ({@link StableScanOrder}, behind the corpus lanes'
 * {@code legend.exec.engineScanOrder}). Until slice 2 the edge's own dialects carried both, in the product's sources;
 * a shipped road never reached either (the product's door refuses a statement's own SQL text and inline seeds, and a
 * declared connection's setup SQL is rendered by the dialect of the database it declares).
 *
 * <p>ALL OF IT IS THE HARNESS'S, AND THE CORE OPENS NOTHING FOR IT (step 9's S11, 2026-11-30; the user: "Can we put
 * the dialect extensions in the test side instead and not make them public?"). Its DuckDB and Postgres subclass the
 * product's own dialects, whose {@code raw} and {@code scanOrderPasses} are spelling arms a subclass may override
 * already; every other database's dialect is the edge's ({@link PureText#dialect}). Each style here is one of
 * {@link PureText}'s in every facet, form and edition ({@link Style}, which wraps it), and each judges legend-engine's
 * SQL text, the arm the harness holds ({@link EdgeEngineTestText}; step 9's S3, 2026-11-30: the shipped edge's styles
 * judge none). Until this slice the harness shared the edge's package and reached a package-private factory there,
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

    /** The harness's dialect of {@code type}: its own DuckDB and Postgres, the edge's for every other database. */
    public static SqlDialect dialect(DatabaseType type) {
        if (type == DatabaseType.DuckDB) {
            return new DuckDb();
        }
        if (type == DatabaseType.Postgres) {
            return new Postgres();
        }
        return PureText.dialect(type);
    }

    /** Whether {@code style} is one of this class's: a plan in legend-pure's words, as {@link PureText#isEdgeStyle}'s
     *  are (the harness's style was the edge's own class until step 9's S11, 2026-11-30, which that method knew). */
    static boolean isHarnessStyle(PlanStyle style) {
        return style instanceof Style;
    }

    /** One of the edge's styles, {@code base}, in every facet, form and edition, its dialects this class's
     *  ({@link #dialect}), and answering the test planner's facet for legend-engine's SQL text with the harness's arm.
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

        /** The base's kinds and the harness's arm: the test planner's facet for legend-engine's SQL text. */
        @Override
        public boolean answers(Class<?> kind) {
            return kind == EngineTestText.class || base.answers(kind);
        }

        @Override
        public @com.legend.base.Nullable TraceCell traceCell() {
            return base.traceCell();
        }

        @Override
        public String graphKeyDate(String written) {
            return base.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return base.graphKeyString(value);
        }

        /** The harness's arm for the test planner's facet; every declared kind the edge's. */
        @Override
        public <F> F facet(Class<F> kind) {
            return kind == EngineTestText.class ? kind.cast(EdgeEngineTestText.INSTANCE) : base.facet(kind);
        }

        @Override
        public <F> F facet(Class<F> kind, java.util.function.Supplier<? extends RuntimeException> refusal) {
            return kind == EngineTestText.class ? kind.cast(EdgeEngineTestText.INSTANCE) : base.facet(kind, refusal);
        }

        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            return base.twoForm(kind, productForm);
        }
    }

    /** The product's DuckDB with the corpus's two hooks (the edge's own DuckDB adds no arm to it). It keeps the
     *  dialect's simple name, as the edge's does. */
    public static final class DuckDb extends com.legend.sql.dialect.DuckDb {

        /** legend-engine's H2 text (its connection declares {@link RawSqlBoundary#ENGINE_TEXT}, as legend-engine's test
         *  corpus's executeInDb calls do) translated for DuckDB ({@link RawSqlBoundary#translated}: keyword column names
         *  quoted, H2's type kinds mapped, {@code CURRENT_TIMESTAMP()} without parens); the product and the edge run a
         *  raw statement as written (Phase 6's B4 (ii), 2026-11-17; the edge since 2026-11-26). */
        @Override
        public String raw(String statement, @com.legend.base.Nullable String writtenFor) {
            return RawSqlBoundary.ENGINE_TEXT.equals(writtenFor)
                    ? RawSqlBoundary.translated(statement, types -> types, bare -> bare) : statement;
        }

        /** legend-engine's scan order made explicit for its corpus's replay (StableScanOrder, behind the corpus lanes'
         *  {@code legend.exec.engineScanOrder}; moved to the edge's dialect from the product's, W6, 2026-11-16, and
         *  here from the edge's, 2026-11-26). */
        @Override
        protected java.util.List<com.legend.sql.SqlRewriter> scanOrderPasses() {
            return Boolean.getBoolean("legend.exec.engineScanOrder") ? java.util.List.of(new StableScanOrder())
                    : java.util.List.of();
        }
    }

    /** The product's Postgres with the corpus's translation hook (the edge's own Postgres adds no arm to it). */
    public static final class Postgres extends com.legend.sql.dialect.Postgres {

        /** legend-engine's H2 text translated in the flavor DuckDB shares, its column types Postgres's (2026-10-12,
         *  docs/CLOUD_BACKENDS_PCT_2026_10_11.md §20: the 8-byte double is DOUBLE PRECISION, and SMALLINT is the
         *  smallest integer, there is no TINYINT) and a bare column name in lower case, as Postgres folds a bare name
         *  and spells a store's (decision D8); the product and the edge run a raw statement as written (Phase 6's B4
         *  (ii)). */
        @Override
        public String raw(String statement, @com.legend.base.Nullable String writtenFor) {
            return RawSqlBoundary.ENGINE_TEXT.equals(writtenFor)
                    ? RawSqlBoundary.translated(statement,
                            types -> types.replaceAll("(?i)\\bDOUBLE\\b(?!\\s+PRECISION)", "DOUBLE PRECISION")
                                    .replaceAll("(?i)\\bTINYINT\\b", "SMALLINT"),
                            bare -> bare.toLowerCase(java.util.Locale.ROOT))
                    : statement;
        }
    }
}
