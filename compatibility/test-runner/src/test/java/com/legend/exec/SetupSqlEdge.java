// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

/** SPIKE A3: the options the cases run under -- on A1, the edge's style with the harness's plan texts, whose step
 *  translates legend-engine's H2 text (compat.H2SetupText). */
final class SetupSqlEdge {
    private SetupSqlEdge() {
    }

    static final com.legend.testdoor.ExecuteOptions OPTIONS = com.legend.testdoor.ExecuteOptions.NONE
            .withStyle(com.legend.testing.EdgeProgram.harnessStyle())
            .withUpstreamPlans(com.legend.compat.H2SetupText.PLANS);
}
