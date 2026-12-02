// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.planner.Edition;
import com.legend.platform.Feature;

import java.util.Set;

/**
 * LEGEND-PURE'S EDITION, AS ITS DOOR HANDS IT TO THE PLANNER ({@link Edition}): the door is the style
 * {@link PureText#UPSTREAM}, PCT's legend-pure run and every plan made in that style. Everything at this door is one
 * audience's code, legend-pure's, placed as any program is, and no flag is read. Until L4 of the one-edition program
 * (2026-12-02) this was legend-pure's table ({@code PureTable}), whose rows ({@link UpstreamTies}', an empty cell's
 * text) are now functions the type-checker chooses in the pure edition ({@link PureEditionRows}).
 */
final class PureEdition implements Edition {

    /** legend-pure's door's edition. */
    static final PureEdition DOOR = new PureEdition();

    private PureEdition() {
    }

    @Override
    public boolean programsRunInTheStore() {
        return false;
    }

    @Override
    public Set<Feature> writtenFlagsRead() {
        return Set.of();
    }

    @Override
    public com.legend.compiler.spec.edition.Edition typedIn() {
        return com.legend.compiler.spec.edition.Edition.PURE;
    }
}
