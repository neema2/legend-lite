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

    /** Each door admits a PCT case in its own edition: legend-pure's door in legend-pure's, legend-engine's in
     *  legend-engine's, lite's in lite's -- the edition the case's code is typed in, read off the typed query
     *  ({@code specs().edition()}). And each plans with its connection data: the compatibility doors with the edge's, one
     *  value, lite's with the product's. Build 4 of the one-edition program, 2026-12-04: until then this test compared
     *  the doors' styles alone, which since build 4 are one value for legend-pure's and legend-engine's doors, so it told
     *  the two apart by nothing; the edition is what does (the audit of build 4's fix 1). */
    @Test
    void eachDoorAdmitsAPctCaseInItsEditionAndPlansWithItsConnectionData() {
        com.legend.compiler.element.ModelContext ctx = com.legend.Compiler.compileModel(
                PctBackend.withStorelessRuntime(""));
        java.util.Map<HarnessDoor, com.legend.compiler.spec.edition.Edition> editions = java.util.Map.of(
                HarnessDoor.PURE, com.legend.compiler.spec.edition.Edition.PURE,
                HarnessDoor.ENGINE, com.legend.compiler.spec.edition.Edition.ENGINE,
                HarnessDoor.LITE, com.legend.compiler.spec.edition.Edition.LITE);
        for (HarnessDoor door : HarnessDoor.values()) {
            assertEquals(editions.get(door), door.admittedQuery(com.legend.Compiler.query(ctx, "|1 + 1")).specs()
                    .edition(), door + "'s case is typed in its door's edition");
        }
        // one style for each door (the one-edition program's L5, 2026-12-03): a PCT case legend-engine's adapter sends
        // to the database whole is written so by legend-engine's door (HarnessDoor.sent), not planned in a style of its
        // own
        // each door's admit sets its connection data, the door-input seam (2026-12-06, PlanStyle deleted; the independent
        // audit's 4b): the compatibility doors legend-engine's, lite's the connections as the model declares them
        java.util.Map<HarnessDoor, java.util.List<com.legend.model.ConnectionData.SessionSetting>> settings = java.util.Map.of(
                HarnessDoor.PURE, com.legend.edge.PureText.ENGINE_CONNECTION_DATA.sessionSettings(),
                HarnessDoor.ENGINE, com.legend.edge.PureText.ENGINE_CONNECTION_DATA.sessionSettings(),
                HarnessDoor.LITE, com.legend.model.ConnectionData.PRODUCT_SESSION_SETTINGS);
        for (HarnessDoor door : HarnessDoor.values()) {
            com.legend.TypedQuery admitted = door.admittedQuery(com.legend.Compiler.query(ctx, "|1 + 1"));
            assertEquals(settings.get(door), com.legend.Compiler.executesOn(admitted.context(),
                    com.legend.testbackend.StorelessRuntime.RUNTIME).sessionSettings(), door + "'s connection data");
        }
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
