// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.Runfile;

import java.io.IOException;
import java.nio.file.Files;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The corpus's scan-order emulation is installed by the tests' harness's DuckDB alone, behind its switch (-Dcore.
 * duckdb_dialect, compatibility's HarnessText.java): the switch read once, the pass installed once and only where the
 * switch is on, the switch never set. {@code TestLaneOrderGuardrailTest.emulationIsInstalledOnlyBehindTheSwitch} read the
 * file from the core's guards until step 9's S6, count 8 (2026-11-30): its subject is compatibility's, so the check is
 * compatibility's system guards' (the same assertions, {@code TestLaneOrderGuardrailTest.installedOnceBehindTheSwitch}),
 * and the core's guard reads the core's sources alone.
 */
@Tag("guardrail")
class HarnessScanOrderInstallTest {

    @Test
    void theHarnessInstallsThePassOnlyBehindTheSwitch() throws IOException {
        TestLaneOrderGuardrailTest.installedOnceBehindTheSwitch(Files.readString(Runfile.property(
                "core.duckdb_dialect")));
    }
}
