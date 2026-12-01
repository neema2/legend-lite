// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.ArrayList;
import java.util.List;

/**
 * THE PARKED-WORK LEDGER OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link ParkedWorkLedgerTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemParkedWorkLedgerTest extends ParkedWorkLedgerTest {

    private static final String MOVED = "moved from the core's ParkedWorkLedgerTest by step 9's S6, count 8, 2026-11-30: a path move";

    /** PARK-2's construction anchor in the test planner's verdict statements, VerdictSql (the lowering's until step 9's
     *  S10, 2026-11-30: a path move), its WITH built for a verdict ({@value #MOVED}). */
    @Override
    List<String> anchorFiles(String row, List<String> files) {
        List<String> all = new ArrayList<>(super.anchorFiles(row, files));
        if (row.equals("PARK-2 union common-subexpression pass (construction)")) {
            all.add("VerdictSql.java");
        }
        return all;
    }
}
