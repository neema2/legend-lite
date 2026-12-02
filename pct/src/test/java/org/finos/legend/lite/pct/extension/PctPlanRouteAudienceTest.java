// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.extension;

import com.legend.compat.HarnessDoor;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Channel A's one audience a run (PR #127's review, 2026-11-19), named since the one-edition program's L8
 *  (2026-12-02) by the harness's one setting, the door ({@code compat.HarnessDoor}; until then two properties whose
 *  one forbidden pair is gone with them): each door names its audience, legend-pure's when none is named, and any other
 *  value is refused by name. */
class PctPlanRouteAudienceTest {

    private static final EnumSet<HarnessDoor> RUNS = EnumSet.allOf(HarnessDoor.class);

    @Test
    void eachDoorNamesItsAudience() {
        assertEquals(PctPlanRoute.Audience.LEGEND_PURE, PctPlanRoute.Audience.of(HarnessDoor.PURE));
        assertEquals(PctPlanRoute.Audience.LEGEND_ENGINE, PctPlanRoute.Audience.of(HarnessDoor.ENGINE));
        assertEquals(PctPlanRoute.Audience.LITE, PctPlanRoute.Audience.of(HarnessDoor.LITE));
    }

    @Test
    void noDoorNamedIsLegendPures() {
        assertEquals(HarnessDoor.PURE, HarnessDoor.named(null, HarnessDoor.PURE, RUNS));
        assertEquals(HarnessDoor.ENGINE, HarnessDoor.named("engine", HarnessDoor.PURE, RUNS));
        assertEquals(HarnessDoor.LITE, HarnessDoor.named("lite", HarnessDoor.PURE, RUNS));
    }

    @Test
    void anyOtherValueIsRefusedByName() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HarnessDoor.named("compat", HarnessDoor.PURE, RUNS))
                .getMessage().contains("-D" + HarnessDoor.PROPERTY + "=compat: lite, pure or engine"));
    }

    @Test
    void aDoorTheHarnessDoesNotRunIsRefusedByName() {
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> HarnessDoor.named("engine", HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.LITE)))
                .getMessage().contains("this harness runs"));
    }
}
