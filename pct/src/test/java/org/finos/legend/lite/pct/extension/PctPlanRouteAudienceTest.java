// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.extension;

import com.legend.compat.Harness;
import com.legend.compat.HarnessDoor;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Channel A's one door a run (PR #127's review, 2026-11-19), named since the one-edition program's L8 (2026-12-02) by
 *  the harness's one setting and defined once ({@code compat.HarnessDoor}, {@code compat.Harness.PCT_CASES}): legend-pure's
 *  door when none is named, each door's case style, and any other value refused by name. */
class PctPlanRouteAudienceTest {

    @Test
    void noDoorNamedIsLegendPures() {
        assertEquals(HarnessDoor.PURE, HarnessDoor.named(null, Harness.PCT_CASES));
        assertEquals(HarnessDoor.ENGINE, HarnessDoor.named("engine", Harness.PCT_CASES));
        assertEquals(HarnessDoor.LITE, HarnessDoor.named("lite", Harness.PCT_CASES));
    }

    @Test
    void eachDoorPlansAPctCaseInItsStyle() {
        // one style for each door (the one-edition program's L5, 2026-12-03): a PCT case legend-engine's adapter sends
        // to the database whole is written so by legend-engine's door (HarnessDoor.sent), not planned in a style of its
        // own
        assertEquals(com.legend.edge.PureText.UPSTREAM, HarnessDoor.PURE.style(Harness.PCT_CASES));
        assertEquals(com.legend.edge.PureText.ENGINE_TESTS, HarnessDoor.ENGINE.style(Harness.PCT_CASES));
        assertEquals(com.legend.database.PlanStyle.PRODUCT, HarnessDoor.LITE.style(Harness.PCT_CASES));
    }

    @Test
    void anyOtherValueIsRefusedByName() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HarnessDoor.named("compat", Harness.PCT_CASES))
                .getMessage().contains("-D" + HarnessDoor.PROPERTY + "=compat: lite, pure or engine"));
    }

    @Test
    void aDoorTheHarnessDoesNotRunIsRefusedByName() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> HarnessDoor.named("engine", Harness.PCT_BODIES))
                .getMessage().contains("PCT_BODIES runs at"));
    }
}
