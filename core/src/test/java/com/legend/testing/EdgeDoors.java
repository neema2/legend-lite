// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testing;

import com.legend.edge.EngineComparisons;
import com.legend.edge.PureComparisons;
import com.legend.edge.PureText;

/**
 * THE COMPATIBILITY EDGE'S DOORS AS ITS TESTS PLAN THROUGH THEM (the one-edition program's build 4, 2026-12-04): each
 * door's connection data and its admit ({@link Lean.Door}). legend-pure's and legend-engine's connection data are one
 * value ({@link PureText#EDGE_CONNECTION}); what tells the two doors apart is the admit, which types the code in the door's
 * edition, and a test names its door here rather than reading an edition off a style.
 */
public final class EdgeDoors {

    private EdgeDoors() {
    }

    /** legend-pure's door: legend-engine's connection data, the code admitted as legend-pure's door admits it. */
    public static final Lean.Door PURE = new Lean.Door(PureText.ENGINE_CONNECTION_DATA, PureComparisons::asPures);

    /** legend-engine's door (pure/v1, its tests): its connection data, the code admitted as its door admits it. */
    public static final Lean.Door ENGINE = new Lean.Door(PureText.ENGINE_CONNECTION_DATA, EngineComparisons::asTheDatabases);
}
