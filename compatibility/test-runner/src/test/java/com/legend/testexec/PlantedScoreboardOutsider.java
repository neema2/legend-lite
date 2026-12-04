// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.testplan.PlantedScoreboardSeam;

/** PLANTED (OneSeamScoreboardTest's bites, 2026-12-04): the test runner reaching the planted seam from outside its
 *  place -- a second call into the hook (M2), two ways into its point (M3), and the edge-only type tested by an
 *  instanceof and a pattern switch (M7). */
public final class PlantedScoreboardOutsider {

    private PlantedScoreboardOutsider() {
    }

    /** M2: a call into the hook from outside its place; M3: a way into the place. */
    static void once(PlantedScoreboardSeam.Hook hook) {
        hook.act();
        PlantedScoreboardSeam.Step.step(hook);
    }

    /** M3: a second way into the place. */
    static void again(PlantedScoreboardSeam.Hook hook) {
        PlantedScoreboardSeam.Step.step(hook);
    }

    /** M7: an instanceof of the edge-only variant, and a pattern switch labelled by the edge-only type. */
    static String read(Object answer) {
        if (answer instanceof PlantedScoreboardSeam.EdgeOnly.Made made) {
            return made.text();
        }
        return switch (answer) {
            case PlantedScoreboardSeam.EdgeOnly e -> "the edge's";
            default -> "the product's";
        };
    }
}
