// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/** A PLANTED caller of the planted hook from two places (OneSeamLedgerTest's bite, 2026-12-03): two call sites. */
public final class PlantedSeamCaller {

    private PlantedSeamCaller() {
    }

    static void once(com.legend.testplan.PlantedSeamHook hook) {
        hook.act();
    }

    static void again(com.legend.testplan.PlantedSeamHook hook) {
        hook.act();
    }
}
