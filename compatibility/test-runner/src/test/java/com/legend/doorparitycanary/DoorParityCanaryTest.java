// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparitycanary;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.database.PlanStyle;
import com.legend.doorparity.DoorParity;
import com.legend.lowering.EditionTable;
import com.legend.lowering.NamedRule;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.planner.Edition;
import com.legend.planner.LiteEdition;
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
 * dialect; a door whose table names a row is EXPLAINED by that row; and a door whose dialect leaks ONLY where its
 * table's row is asked -- the interaction that an attribution in some order would hand to the edition (the audit's
 * S1) -- is UNEXPLAINED too.
 */
class DoorParityCanaryTest {

    /** A storeless test body on DuckDB, planned with the host judge. */
    private static TypedQuery body(String text) {
        return Compiler.query(Compiler.compileModel(StorelessRuntime.with("", DatabaseType.DuckDB)), text);
    }

    private static final ExecuteOptions PRODUCT = ExecuteOptions.NONE
            .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);

    private static DoorParity.Result compare(String text, PlanStyle door) {
        return DoorParity.compare("canary", body(text), body(text), StorelessRuntime.RUNTIME, PRODUCT.withStyle(door),
                PRODUCT);
    }

    @Test
    void aDoorWhoseDialectSpellsATypeItsOwnWayIsUnexplained() {
        DoorParity.Result r = compare("|meta::pure::functions::asserts::assertEquals('1', 1->toString())",
                new Canary(false, true, false));
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
        assertTrue(r.explanations().contains("dialect"), r.line());
    }

    @Test
    void aDoorWhoseTableNamesARowIsExplainedByIt() {
        DoorParity.Result r = compare("|meta::pure::functions::asserts::assertEquals('a', ' a '->trim())",
                new Canary(true, false, false));
        assertEquals(DoorParity.Verdict.EXPLAINED, r.verdict(), r.line());
        assertTrue(r.explanations().contains("row:" + NamedRule.TRIM_AS_GIVEN), r.line());
    }

    @Test
    void aDialectLeakSeenOnlyUnderTheTablesRowIsStillUnexplained() {
        DoorParity.Result r = compare("|meta::pure::functions::asserts::assertEquals('a', ' a '->trim())",
                new Canary(true, false, true));
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
    }

    /** A planted door: the product's style but for an edition whose table maps {@code trim} to
     *  {@link NamedRule#TRIM_AS_GIVEN} ({@code row}), and a DuckDB dialect that spells VARCHAR as TEXT
     *  ({@code dialect}) or writes the one-argument TRIM, which only the row's rule writes, its own way ({@code gated}:
     *  a leak seen only where the table's row is asked). */
    private static final class Canary implements PlanStyle {
        private final boolean row;
        private final boolean dialect;
        private final boolean gated;

        Canary(boolean row, boolean dialect, boolean gated) {
            this.row = row;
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
            return kind == Edition.class && row ? kind.cast(new RowEdition(this)) : PlanStyle.PRODUCT.twoForm(kind,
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
        public boolean answers(Class<?> kind) {
            return PlanStyle.PRODUCT.answers(kind);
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
     *  row's rule reaches (the product's trim writes TRIM with its set of characters). */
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

    /** The product's edition but its table, which maps {@code trim} to {@link NamedRule#TRIM_AS_GIVEN}. */
    private record RowEdition(Canary by) implements Edition {

        @Override
        public boolean stampsOutsideStore() {
            return LiteEdition.INSTANCE.stampsOutsideStore();
        }

        @Override
        public boolean stampsTestBodies() {
            return LiteEdition.INSTANCE.stampsTestBodies();
        }

        @Override
        public boolean constraintsOutsideStore() {
            return LiteEdition.INSTANCE.constraintsOutsideStore();
        }

        @Override
        public boolean transformsOutsideStore(boolean fetchesAGraph, boolean chained) {
            return LiteEdition.INSTANCE.transformsOutsideStore(fetchesAGraph, chained);
        }

        @Override
        public Set<Feature> writtenFlagsRead() {
            return LiteEdition.INSTANCE.writtenFlagsRead();
        }

        @Override
        public com.legend.compiler.spec.edition.Edition typedIn() {
            return LiteEdition.INSTANCE.typedIn();
        }

        @Override
        public boolean rowsByDatabase() {
            return false;
        }

        @Override
        public EditionTable table(@Nullable DatabaseType database) {
            EditionTable lite = LiteEdition.INSTANCE.table(database);
            return new EditionTable() {
                @Override
                public @Nullable NamedRule lowersAs(TypedNativeCall call, Set<Feature> features) {
                    if (call.callee().qualifiedName().endsWith("::trim")) {
                        return NamedRule.TRIM_AS_GIVEN;
                    }
                    return lite.lowersAs(call, features);
                }

                @Override
                public boolean checks(com.legend.sql.RaiseKind kind, @Nullable TypedNativeCall call) {
                    return lite.checks(kind, call);
                }
            };
        }
    }
}
