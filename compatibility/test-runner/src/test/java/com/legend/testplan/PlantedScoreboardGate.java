// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

/** PLANTED (OneSeamScoreboardTest's bites, 2026-12-04): a second forwarder over the planted seam's gate, in a top-level
 *  class of its own -- its call of the gate is counted, and, the gate handing the hook's answer on, its own callers are
 *  counted too (M2's fixed point across classes). Never on a main classpath. */
public final class PlantedScoreboardGate {

    private PlantedScoreboardGate() {
    }

    public static boolean isTheEdges(PlantedScoreboardSeam.Hook hook) {
        return PlantedScoreboardSeam.Gate.isTheEdges(hook);
    }

    /** A caller of the instance holder, a wrapper that answers nothing: its call is counted, and the chain ends at the
     *  holder (M2's forwarder cut), so this method's own callers are not. */
    public static void relay(PlantedScoreboardSeam.Hook hook) {
        new PlantedScoreboardSeam.Holder(hook).act();
    }
}
