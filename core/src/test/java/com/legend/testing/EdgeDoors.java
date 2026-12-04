// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testing;

import com.legend.compiler.spec.edition.Edition;
import com.legend.edge.PureText;

/**
 * THE COMPATIBILITY EDGE'S DOORS AS ITS TESTS PLAN THROUGH THEM (the one-edition program's build 4, 2026-12-04): each
 * door's connection data and the edition it types its code in ({@link Lean.Door}). legend-pure's and legend-engine's
 * connection data are one value ({@link PureText#UPSTREAM}); what tells the two doors apart is the edition each admits
 * code in, which a test names here rather than reading it off a style.
 */
public final class EdgeDoors {

    private EdgeDoors() {
    }

    /** legend-pure's door: legend-engine's connection data, code typed in legend-pure's edition. */
    public static final Lean.Door PURE = new Lean.Door(PureText.UPSTREAM, Edition.PURE);

    /** legend-engine's door (pure/v1, its tests): its connection data, code typed in legend-engine's edition. */
    public static final Lean.Door ENGINE = new Lean.Door(PureText.PURE_V1, Edition.ENGINE);
}
