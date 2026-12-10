// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

/** A PLANTED hook (OneSeamLedgerTest's bite, 2026-12-03): a test runner type compatibility implements, with a method
 *  that answers what it is. Never on a main classpath. */
public interface PlantedSeamHook {

    /** The planted flag: what the implementation is. */
    boolean isTheEdges();

    /** The planted behaviour. */
    void act();
}
