// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * NO PLAN-TEXT ANSWERS: the planner's refusal by name of each plan-text native (C07b of the one-edition census, its
 * map of 2026-12-03). The planner answers none: every query door refuses a query or a model that calls one, as
 * legend-engine refuses it when it compiles it ("Function does not exist"; register S427). A test planner that runs
 * legend-engine's tests replaces each call with its text before the planner sees the body; a call the planner still
 * meets is refused with these words.
 */
public final class NoPlanTexts {

    private NoPlanTexts() {
    }

    /** The refusal by name of a call of a plan-text native the planner meets. */
    public static com.legend.error.NotImplementedException refusal() {
        return new com.legend.error.NotImplementedException("legend-engine's plan-text functions (toSQLString,"
                + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
                + " executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a"
                + " query or a model that calls one when it compiles it (\"Function does not exist\"), and so does"
                + " this door");
    }
}
