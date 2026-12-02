// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import java.util.Locale;
import java.util.Set;

/**
 * THE HARNESS'S ONE SETTING NAMING THE DOOR (the one-edition program's L8, 2026-12-02; the plan of record,
 * docs/records/edition-homework/one-edition-PLAN-2026-12-02.md, step L8): which door a test run's bodies come in through
 * -- lite's own, legend-pure's or legend-engine's -- read from one property, {@value #PROPERTY}, by this class alone.
 *
 * <p>It replaced the harness's three switches on who is asking (the code census's H01, H02 and H04):
 * {@code -Dpct.audience} with {@code -Dpct.channela.rules} (PCT's channel A), {@code -Dpct.channelb.rules} (channel B)
 * and {@code -Dlegend.edge.program.door} (the edge's tests). Each harness names its default and the doors it runs; a
 * door it does not run is refused by name, never answered as another. The finish line pins the property
 * ({@code SystemOneEditionFinishLineTest.HARNESS_PROPERTIES}): a switch on who is asking is not added as a property.
 */
public enum HarnessDoor {
    /** Lite's own door: the product's style and rules, lite's own words. */
    LITE,
    /** Legend-pure's door: its tests read as legend-pure reads them. */
    PURE,
    /** Legend-engine's door: its tests read as legend-engine's runners read them. */
    ENGINE;

    /** The property, read here alone. */
    public static final String PROPERTY = "legend.harness.door";

    /** The door this run's JVM names, {@code byDefault} when it names none; a door outside {@code runs} refused by
     *  name. */
    public static HarnessDoor current(HarnessDoor byDefault, Set<HarnessDoor> runs) {
        return named(System.getProperty(PROPERTY), byDefault, runs);
    }

    /** The door {@code named} names (the property's value), {@code byDefault} when it is absent; any other value, or a
     *  door outside {@code runs}, refused by name. */
    public static HarnessDoor named(@com.legend.base.Nullable String named, HarnessDoor byDefault,
            Set<HarnessDoor> runs) {
        HarnessDoor door;
        if (named == null) {
            door = byDefault;
        } else {
            try {
                door = valueOf(named.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("-D" + PROPERTY + "=" + named + ": lite, pure or engine", e);
            }
        }
        if (!runs.contains(door)) {
            throw new IllegalArgumentException("-D" + PROPERTY + "=" + door.value() + ": this harness runs " + runs
                    + " only");
        }
        return door;
    }

    /** This door's value for {@value #PROPERTY}. */
    public String value() {
        return name().toLowerCase(Locale.ROOT);
    }
}
