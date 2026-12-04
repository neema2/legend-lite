// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/** A PLANTED caller of the planted hook through a static wrapper, {@link PlantedSeamCaller#once} (OneSeamLedgerTest's
 *  bite, 2026-12-03): a call site through the wrapper. */
public final class PlantedSeamWrapperCaller {

    private PlantedSeamWrapperCaller() {
    }

    static void through(com.legend.testplan.PlantedSeamHook hook) {
        PlantedSeamCaller.once(hook);
    }
}
