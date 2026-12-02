// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureText;

/**
 * A LEGEND-ENGINE PROJECT'S OWN TESTS, run as the product runs them (step 9's S3, 2026-11-30; the plan's section 0d.3;
 * the user's ruling D12, 2026-11-28: "Yes running engine user tests is product"). The third {@link
 * com.legend.test.Audience}, beside lite's own ({@code Audience.PRODUCT}) and the relational corpus's: legend-engine's
 * tests' plan style ({@link PureText#ENGINE_TESTS}), nothing recorded and no referee ({@code ExecuteOptions.NONE}'s
 * edge); a run that hears no appeal, prints each side a print was taken off at the edge, and judges by the
 * compatibility host forms ({@link ProjectRun}; defect F01 of the one-edition program's census, fixed in its L8,
 * 2026-12-02: until then lite's run with these forms, which refused every printed side); and the edge's test-body door
 * ({@link UpstreamTestBodies}, each print an assert's argument taken off by {@link UpstreamPrints}).
 *
 * <p>A user's assert on legend-engine's SQL text is refused by name: this style judges no engine text, so the assert
 * takes the ordinary path, where its upstream text native is refused at lowering (lite never promises upstream's SQL
 * text, CP-4). The corpus's audience judges it, with its referee; that is the tests' harness's alone.
 *
 * <p>Product code by D12. It sits in the tests' harness until step 9's S5 gives it {@code compatibility/test-runner},
 * beside the door it reads, which moves with it.
 */
public enum EngineProjectAudience implements com.legend.test.Audience {
    INSTANCE;

    @Override
    public com.legend.testdoor.ExecuteOptions options(boolean shared) {
        return com.legend.testdoor.ExecuteOptions.NONE.withStyle(PureText.ENGINE_TESTS);
    }

    @Override
    public com.legend.testexec.EdgeRun edgeRun() {
        return ProjectRun.INSTANCE;
    }

    @Override
    public com.legend.TypedQuery admitted(com.legend.TypedQuery typed) {
        return UpstreamPrints.marked(UpstreamTestBodies.admitted(typed));
    }
}
