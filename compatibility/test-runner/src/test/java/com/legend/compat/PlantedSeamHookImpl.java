// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

/** The PLANTED hook's edge implementation (OneSeamLedgerTest's bite, 2026-12-03). */
public final class PlantedSeamHookImpl implements com.legend.testplan.PlantedSeamHook {

    @Override
    public boolean isTheEdges() {
        return true;
    }

    @Override
    public void act() {
    }
}
