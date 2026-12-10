// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.base.Nullable;
import com.legend.testexec.EdgeHearing;
import com.legend.testexec.EdgeRun;
import com.legend.testexecutionplan.AssertListener;
import com.legend.testexecutionplan.TestPlan;

/**
 * THE COMPATIBILITY EDGE'S RUN (census C2, 2026-11-17): a body's SQL-text asserts, recognised at the door, judged at
 * their verdicts with the harness's {@link SqlReplayReferee}, or with none (an assert whose rows are compared with none
 * fails by name; until the one-seam program's build 1, 2026-12-04, a failed text was held and decided after the run).
 */
public final class AppealRun implements EdgeRun {

    private final @Nullable SqlReplayReferee referee;

    private AppealRun(@Nullable SqlReplayReferee referee) {
        this.referee = referee;
    }

    /** The edge's run judging its SQL-text asserts with {@code referee} (none: the harness registered no referee). */
    public static AppealRun with(@Nullable SqlReplayReferee referee) {
        return new AppealRun(referee);
    }

    @Override
    public EdgeHearing open(TestPlan plan, @Nullable AssertListener callers) {
        // a plan the host judge planned, alone (tenet 5 of the six; the one-seam program's build C, 2026-12-04)
        HostJudgeAlone.required(plan, "a compatibility door's hearing (compat.AppealRun)");
        return new Appeals(callers, referee);
    }
}
