// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.testing.Lean;
import com.legend.database.Databases;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.StorelessRuntime;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PHASE 1 AUDIT PINS (One-Platform Plan; verdict: PARTIAL — the
 * execution is platform-honest, the GENERALITY is not yet).
 *
 * <p>Pin 1 — bare {@code .rows} returns REAL Row objects with real
 * cells (user-forced honesty 2026-08-18: "don't we execute and get
 * something back?"), including rows whose FIRST column is NULL (the
 * shape that broke both prior stand-ins).
 *
 * <p>Pin 2 — the GENERALITY TRIPWIRE: {@code .rows->size()} is a
 * perfectly well-typed expression that today WALLS, because ResultNav
 * is a closed-vocabulary recognizer, not a typed platform feature.
 * This pin holds the honest current behavior and MUST FLIP when the
 * execution-backed metamodel-classes leg lands (Phase 3a: model
 * Result/ResultSet/Row so ANY well-typed expression compiles) — a
 * green flip here is that leg's acceptance test.
 */
// step 9's S4 (2026-11-30): the tests over an executeInDb grid are Phase1AuditProgramTest's, on the test runner's list
class Phase1AuditTest {

    private static final String CONN_LET =
            "{| let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                    + "type=meta::relational::runtime::DatabaseType." + Databases.PLATFORM.name() + ");\n";

    private static Connection conn;

    @BeforeAll
    static void open() throws Exception {
        conn = TestBackends.platform().open();
    }

    @AfterAll
    static void close() throws Exception {
        conn.close();
    }

    @Test
    @DisplayName("slice 3: a fetchDb catalog grid composes as a relation too")
    void fetchDbGridComposes() throws Exception {
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE PHASE1_T(X INT)");
        }
        Lean.Result r = Lean.run(StorelessRuntime.with("", Databases.PLATFORM), CONN_LET
                + "meta::relational::metamodel::execute::fetchDbTablesMetaData("
                + "$c, [], 'PHASE1_T').rows->size();}", StorelessRuntime.RUNTIME, conn);
        assertEquals(1L, ((Number) r.one())
                .longValue());
    }

}
