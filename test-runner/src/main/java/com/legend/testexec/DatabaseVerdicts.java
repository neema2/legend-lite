// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.testexecutionplan.RootLoop;

import com.legend.testexecutionplan.TypedSide;
import com.legend.testexecutionplan.Verdicts;
import java.util.List;

final class DatabaseVerdicts {

    private DatabaseVerdicts() {
    }

    /**
     * The verdict of one TYPED row (item 3's S4, 2026-11-21, the user's Q-A): {@code [verdict, expected, actual]}, the
     * verdict the database's over the typed values. Where it holds, nothing; where it fails, the failure is the record
     * {@link AssertRecords#ofTypedRow} chooses from the values the database returned -- the one choice the host judge
     * makes over the values it read (the user, 2026-11-22: one translation from a failure to its words).
     */
    static TypedSide typedVerdictOf(String name, List<Object> row, RootLoop.Report report) {
        com.legend.testexecutionplan.VerdictCensus.sqlJudgedInDatabase(name);
        return Boolean.TRUE.equals(row.get(0)) ? Verdicts.ok() : Verdicts.fail(AssertRecords.ofTypedRow(report, row));
    }

}
