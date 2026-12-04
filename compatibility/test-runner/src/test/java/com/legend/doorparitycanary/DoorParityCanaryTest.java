// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparitycanary;

import com.legend.Compiler;
import com.legend.testdoor.ExecuteOptions;
import com.legend.TypedQuery;
import com.legend.database.PlanStyle;
import com.legend.doorparity.DoorParity;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.StorelessRuntime;
import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE COMPARISON'S CANARIES (A10 of step 8; the audit of 2026-12-01, S7): {@link DoorParity} is run on a door built here
 * whose leak is planted, and must name it. A door whose connection data reaches the plan -- H2's session settings of its
 * own -- is UNEXPLAINED, naming the dialect part (the settings are what the dialect reads); and a door whose code is typed
 * in legend-engine's edition and writes nothing of its own is IDENTICAL to the product reading the same body (the edition
 * moves no planning). (The one-edition program's raw-SQL build, 2026-12-04: until then a door could plant a dialect of
 * its own through the style's writers, a DuckDB spelling VARCHAR as TEXT, or one writing legend-engine's one-argument
 * TRIM its own way, a leak seen only where that edition's code reaches; the writers are deleted, a door hands
 * connection data alone, so neither can be planted, and that third canary went with them. Until the one-edition
 * program's L5, 2026-12-03, the planted door's edition ran its programs whole in the store; L5 placed every program by
 * its shape, so the body here writes its store query, {@code ->from(runtime)}, as legend-engine's PCT adapter does.)
 */
class DoorParityCanaryTest {

    /** A storeless test body on {@code database}, planned with the host judge, its code typed in {@code edition}. */
    private static TypedQuery body(String text, DatabaseType database, com.legend.compiler.spec.edition.Edition edition) {
        return Compiler.query(Compiler.compileModel(StorelessRuntime.with("", database)), text).inEdition(edition);
    }

    /** legend-engine's trim inside a store query, as its PCT adapter sends a case: the database's own one-argument
     *  TRIM (outside one, the type-checker's {@code OutsideAStoreQuery} gives it Pure's own). */
    private static final String TRIMMED = "|meta::pure::functions::asserts::assertEquals('a', ' a '->trim()->from("
            + StorelessRuntime.RUNTIME + "))";

    private static final ExecuteOptions PRODUCT = ExecuteOptions.NONE
            .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST);

    private static DoorParity.Result compare(String text, DatabaseType database, Canary door) {
        com.legend.compiler.spec.edition.Edition typed = door.engine() ? com.legend.compiler.spec.edition.Edition.ENGINE
                : com.legend.compiler.spec.edition.Edition.LITE;
        return DoorParity.compare("canary", body(text, database, typed),
                body(text, database, com.legend.compiler.spec.edition.Edition.LITE), StorelessRuntime.RUNTIME,
                PRODUCT.withStyle(door.style()), PRODUCT);
    }

    @Test
    void aDoorWhoseConnectionDataReachesThePlanIsUnexplained() {
        DoorParity.Result r = compare("|meta::pure::functions::asserts::assertEquals('1', 1->toString())",
                DatabaseType.H2, new Canary(false, true));
        assertEquals(DoorParity.Verdict.UNEXPLAINED, r.verdict(), r.line());
        assertTrue(r.explanations().contains("dialect"), r.line());
    }

    @Test
    void aDoorWhoseCodeIsTypedInItsEditionPlansAsTheProductDoes() {
        DoorParity.Result r = compare(TRIMMED, DatabaseType.DuckDB, new Canary(true, false));
        assertEquals(DoorParity.Verdict.IDENTICAL, r.verdict(), r.line());
    }

    // (aDialectLeakSeenOnlyWhereTheEditionsCodeReachesIsUnexplained, a door's own dialect writing legend-engine's
    // one-argument TRIM its own way: gone with the one-edition program's raw-SQL build, 2026-12-04 -- a door hands no
    // dialect, so no leak gated by an edition's code can be planted; the settings a door hands reach every statement)

    /** A planted door: the product's connection data but for H2's session settings where {@code settings} (a setting of
     *  its own, which the plan's session carries), and its code typed in legend-engine's edition where {@code engine}
     *  (its {@code trim} in a store query the database's own one-argument TRIM; the edition is the type-checker's, set on
     *  the body, {@link #compare}). */
    private record Canary(boolean engine, boolean settings) {

        PlanStyle style() {
            return settings ? new PlanStyle(java.util.List.of(new com.legend.sql.dialect.SqlDialect.Setting("MODE",
                    "LEGACY")), PlanStyle.PRODUCT.objectReferenceConnection()) : PlanStyle.PRODUCT;
        }
    }
}
