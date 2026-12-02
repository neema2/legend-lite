// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparitycanary;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.database.PlanStyle;
import com.legend.doorparity.DoorParity;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.planner.Edition;
import com.legend.platform.Feature;
import com.legend.sql.dialect.SqlDialect;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE COMPARISON'S CANARIES (A10 of step 8; the audit of 2026-12-01, S7): {@link DoorParity} is run on a door built here
 * whose leak is planted, and must name it. A door whose dialect spells a type its own way is UNEXPLAINED, naming the
 * dialect; a door whose edition moves the plan is EXPLAINED by its edition; and a door whose dialect leaks ONLY where its
 * edition reaches -- the interaction that an attribution in some order would hand to the edition (the audit's S1) -- is
 * UNEXPLAINED too. (Until the one-edition program's L4, 2026-12-02, the planted edition's table named a row,
 * {@code TRIM_AS_GIVEN}; the table is deleted, and the planted edition is one whose programs run whole in the store, so
 * legend-engine's trim, the function the type-checker writes for its code, stays the database's own one-argument TRIM
 * where the product's edition gives it Pure's own outside a store query.)
 */
class DoorParityCanaryTest {

    /** A storeless test body on DuckDB, planned with the host judge, its code typed in {@code edition}. */
    private static TypedQuery body(String text, com.legend.compiler.spec.edition.Edition edition) {
        return Compiler.query(Compiler.compileModel(StorelessRuntime.with("", DatabaseType.DuckDB)), text)
                .inEdition(edition);
    }

    private static final String TRIMMED = "|meta::pure::functions::asserts::assertEquals('a', ' a '->trim())";

    private static final ExecuteOptions PRODUCT = ExecuteOptions.NONE
            .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);

    private static DoorParity.Result compare(String text, Canary door) {
        com.legend.compiler.spec.edition.Edition typed = door.inTheStore ? com.legend.compiler.spec.edition.Edition.ENGINE
                : com.legend.compiler.spec.edition.Edition.LITE;
        return DoorParity.compare("canary", body(text, typed), body(text, com.legend.compiler.spec.edition.Edition.LITE),
                StorelessRuntime.RUNTIME, PRODUCT.withStyle(door), PRODUCT);
    }

    @Test
    void aDoorWhoseDialectSpellsATypeItsOwnWayIsUnexplained() {
        DoorParity.Result r = compare("|meta::pure::functions::asserts::assertEquals('1', 1->toString())",
                new Canary(false, true, false));
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
        assertTrue(r.explanations().contains("dialect"), r.line());
    }

    @Test
    void aDoorWhoseEditionMovesThePlanIsExplainedByIt() {
        DoorParity.Result r = compare(TRIMMED, new Canary(true, false, false));
        assertEquals(DoorParity.Verdict.EXPLAINED, r.verdict(), r.line());
        assertEquals(java.util.List.of("edition"), r.explanations(), r.line());
    }

    @Test
    void aDialectLeakSeenOnlyUnderTheEditionIsStillUnexplained() {
        DoorParity.Result r = compare(TRIMMED, new Canary(true, false, true));
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
    }

    /** A planted door: the product's style but for an edition whose code is legend-engine's and runs whole in the store
     *  ({@code inTheStore}: its {@code trim} the database's own one-argument TRIM), and a DuckDB dialect that spells
     *  VARCHAR as TEXT ({@code dialect}) or writes the one-argument TRIM, which only that edition's function reaches,
     *  its own way ({@code gated}: a leak seen only where the edition reaches). */
    private static final class Canary implements PlanStyle {
        private final boolean inTheStore;
        private final boolean dialect;
        private final boolean gated;

        Canary(boolean inTheStore, boolean dialect, boolean gated) {
            this.inTheStore = inTheStore;
            this.dialect = dialect;
            this.gated = gated;
        }

        @Override
        public SqlDialect dialect(DatabaseType type) {
            if (type != DatabaseType.DuckDB || !dialect && !gated) {
                return PlanStyle.PRODUCT.dialect(type);
            }
            return dialect ? new TextDuckDb() : new TrimDuckDb();
        }

        @Override
        public @Nullable TraceCell traceCell() {
            return PlanStyle.PRODUCT.traceCell();
        }

        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            return kind == Edition.class && inTheStore ? kind.cast(new InTheStore()) : PlanStyle.PRODUCT.twoForm(kind,
                    productForm);
        }

        @Override
        public String graphKeyDate(String written) {
            return PlanStyle.PRODUCT.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return PlanStyle.PRODUCT.graphKeyString(value);
        }

        @Override
        public <F> F facet(Class<F> kind) {
            return PlanStyle.PRODUCT.facet(kind);
        }

        @Override
        public <F> F facet(Class<F> kind, java.util.function.Supplier<? extends RuntimeException> refusal) {
            return PlanStyle.PRODUCT.facet(kind, refusal);
        }
    }

    /** DuckDB, its VARCHAR spelled TEXT: a planted spelling of the door's own. */
    private static final class TextDuckDb extends com.legend.sql.dialect.DuckDb {
        @Override
        protected String scalarTypeName(com.legend.sql.SqlType.Scalar s) {
            String name = super.scalarTypeName(s);
            return name.equals("VARCHAR") ? "TEXT" : name;
        }
    }

    /** DuckDB, its one-argument TRIM written as LTRIM of RTRIM: a planted spelling of the door's own, which only the
     *  database's own trim reaches (the product's trim writes TRIM with its set of characters). */
    private static final class TrimDuckDb extends com.legend.sql.dialect.DuckDb {
        @Override
        protected com.legend.sql.dialect.SqlWriter call(com.legend.sql.dialect.SqlWriter writer,
                com.legend.sql.SqlExpr.Call c, int parentPrec) {
            if (c.fn() == com.legend.sql.SqlFn.TRIM && c.args().size() == 1) {
                return super.call(writer, com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.LTRIM,
                        com.legend.sql.SqlExpr.Call.of(com.legend.sql.SqlFn.RTRIM, c.args().get(0))), parentPrec);
            }
            return super.call(writer, c, parentPrec);
        }
    }

    /** legend-engine's code, run whole in the store: where the product's edition places an assert's side outside any
     *  store query, this one leaves it in, so legend-engine's own functions stay the database's. */
    private record InTheStore() implements Edition {

        @Override
        public boolean programsRunInTheStore() {
            return true;
        }

        @Override
        public Set<Feature> writtenFlagsRead() {
            return Set.of();
        }

        @Override
        public com.legend.compiler.spec.edition.Edition typedIn() {
            return com.legend.compiler.spec.edition.Edition.ENGINE;
        }
    }
}
