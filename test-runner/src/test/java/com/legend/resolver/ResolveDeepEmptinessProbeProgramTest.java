// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.testing.Program;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * TWO-HOP to-many emptiness in FILTER position (corpus testIsNotEmpty:
 * {@code Firm.all()->filter(f|$f.employees.locations->isNotEmpty())}), read as a test body's frame: a let-bound
 * execute's class-rooted read. Step 9's S4 (2026-11-30): split from {@link ResolveDeepEmptinessProbeTest}, whose model
 * and seeded database it reads -- it runs a test body, so it runs through the test runner, on its list.
 */
class ResolveDeepEmptinessProbeProgramTest {

    private static Connection conn;

    @BeforeAll
    static void setUp() throws SQLException {
        conn = ResolveDeepEmptinessProbeTest.seeded();
    }

    @AfterAll
    static void tearDown() throws SQLException {
        conn.close();
    }

    @Test
    @DisplayName("CLASS-rooted frame read over the deep-emptiness filter (corpus shape)")
    void classRootedFrameRead() throws SQLException {
        String query = "{|let result = execute("
                + "|e::Firm.all()->filter(f|$f.employees.locations->isNotEmpty()),"
                + " e::M, e::RT.runtimeValue, []);"
                + " $result.values.legalName->removeDuplicates()->sort();}";
        Object r;
        try {
            r = Program.last(ResolveDeepEmptinessProbeTest.MODEL, query, "e::RT", conn);
        } catch (com.legend.error.DataError e) {
            // the seam: database failures arrive as DataError now
            System.out.println("[class-frame-read-FULL-ERR] " + e.getMessage());
            throw e;
        }
        System.out.println("[class-frame-read] " + r);
        org.junit.jupiter.api.Assertions.assertTrue(
                String.valueOf(r).contains("A"), String.valueOf(r));
    }
}
