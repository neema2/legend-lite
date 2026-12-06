// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.extension;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The audience channel A planned each case as, counted in this JVM, as the route itself chose it
 * ({@code PctPlanRoute.execute}: the edge's text it handed the run). The ENGINE lane checks it
 * after its last case ({@code Test_LegendLite_Engine_PCT.AudienceCheck}; H7's independent review, 2026-11-19): a route
 * that stopped reading the harness's door ({@code compat.HarnessDoor}; until L8, 2026-12-02, {@code -Dpct.audience}) would plan every case as the PCT's own audience, and the lane would still
 * pass every case lite passes there, quietly.
 */
public final class RouteAudience {

    /** Each door's cases planned, and every case planned (the one-edition program's L8, 2026-12-02: counted by the
     *  door the route was handed, so neither the route nor this counter names one). Until B1b of the one-edition
     *  program (2026-12-06) a door's count was its cases planned with no feature flag; no route hands a flag since,
     *  so the check reads the door alone (B1b's audit, N3: the flag half was left vacuous). */
    private static final java.util.Map<com.legend.compat.HarnessDoor, AtomicLong> BY_DOOR =
            new java.util.EnumMap<>(com.legend.compat.HarnessDoor.class);

    private static final AtomicLong ALL = new AtomicLong();

    static {
        for (com.legend.compat.HarnessDoor door : com.legend.compat.HarnessDoor.values()) {
            BY_DOOR.put(door, new AtomicLong());
        }
    }

    private RouteAudience() {
    }

    /** One case planned at {@code door}. (Its {@code features} parameter, the flags the route handed the run: deleted
     *  2026-12-06, B1b of the one-edition program -- no door carries legend-engine's flags, so every case is planned
     *  with none.) */
    static void planned(com.legend.compat.HarnessDoor door) {
        ALL.incrementAndGet();
        BY_DOOR.get(door).incrementAndGet();
    }

    /** The cases planned at {@code door}, in this JVM. */
    public static long plannedAt(com.legend.compat.HarnessDoor door) {
        return BY_DOOR.get(door).get();
    }

    /** The cases planned in this JVM, at any door. */
    public static long planned() {
        return ALL.get();
    }
}
