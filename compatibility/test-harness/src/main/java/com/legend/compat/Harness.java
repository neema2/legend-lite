// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import java.util.EnumSet;
import java.util.Set;

/**
 * THE HARNESSES, EACH DEFINED ONCE (the one-edition program's L8, 2026-12-02): which tests a run runs, the other axis
 * beside the door ({@link HarnessDoor}: whose rules read and judge them). A harness's facts are its constant's arguments:
 * the door it runs at by default and the doors it runs at, how upstream itself ran its tests, whether its setup SQL is
 * written for H2 (so it plans in the harness's dialects, {@code compat.HarnessText}), whether its tests assert
 * legend-engine's SQL text (so its door installs the arm that judges such an assert), and whether its door takes a final
 * print off an assert's argument. Nothing outside this file and {@code HarnessDoor} names a door or a harness's door
 * facts (the finish line's guard, {@code SystemOneEditionFinishLineTest.DOOR_NAMINGS}).
 */
public enum Harness {
    /** PCT's channel A: each case one query, sent by legend-engine's own PCT adapter to the database whole. */
    PCT_CASES(HarnessDoor.PURE, EnumSet.allOf(HarnessDoor.class), true, false, false, false),
    /** PCT's channel B: legend-pure's tests' bodies, run whole. */
    PCT_BODIES(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.LITE), false, false, false, true),
    /** The edge's own tests (compatibility/test-runner): each door's parts tested one at a time, a body admitted with its
     *  prints as written (the review's to revisit: the print rule takes a final print off at every compatibility door). */
    EDGE_TESTS(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.ENGINE), false, false, false, false),
    /** legend-engine's own relational tests (the corpus): a body on the host, its execute()s' queries in the store, its
     *  setup SQL H2's, its asserts on legend-engine's SQL text judged by the harness's arm; legend-engine's door by
     *  default, legend-pure's a measurement (no pins of its own yet). */
    CORPUS(HarnessDoor.ENGINE, EnumSet.of(HarnessDoor.ENGINE, HarnessDoor.PURE), false, true, true, true);

    private final HarnessDoor byDefault;
    private final Set<HarnessDoor> doors;
    private final boolean wholeInTheStore;
    private final boolean setupSqlIsUpstreams;
    private final boolean assertsUpstreamsSqlText;
    private final boolean marksPrints;

    Harness(HarnessDoor byDefault, Set<HarnessDoor> doors, boolean wholeInTheStore, boolean setupSqlIsUpstreams,
            boolean assertsUpstreamsSqlText, boolean marksPrints) {
        this.byDefault = byDefault;
        this.doors = doors;
        this.wholeInTheStore = wholeInTheStore;
        this.setupSqlIsUpstreams = setupSqlIsUpstreams;
        this.assertsUpstreamsSqlText = assertsUpstreamsSqlText;
        this.marksPrints = marksPrints;
    }

    /** The door this harness runs at when the property names none. */
    public HarnessDoor byDefault() {
        return byDefault;
    }

    /** The doors this harness runs at. */
    public Set<HarnessDoor> doors() {
        return doors;
    }

    /** Whether upstream sent each of this harness's programs to the database whole (a PCT case by legend-engine's
     *  adapter), rather than a body on the host with its queries in the store: its door writes the program as upstream's
     *  harness sent it ({@code HarnessDoor.sent}; since the one-edition program's L5, 2026-12-03, instead of choosing a
     *  style whose edition said so). */
    public boolean wholeInTheStore() {
        return wholeInTheStore;
    }

    /** Whether this harness's setup SQL is written for H2 (legend-engine's tests'), planned in the harness's dialects. */
    public boolean setupSqlIsUpstreams() {
        return setupSqlIsUpstreams;
    }

    /** Whether this harness's tests assert legend-engine's SQL text ({@code sqlRemoveFormatting} and its kin), judged by
     *  the harness's arm ({@code EdgeEngineTestText}), which its door installs in the run's options (the one-edition
     *  program's L8, 2026-12-02, census C09: until then a facet of the harness's styles). */
    public boolean assertsUpstreamsSqlText() {
        return assertsUpstreamsSqlText;
    }

    /** Whether this harness's door takes a final print off an assert's argument (the print rule). */
    public boolean marksPrints() {
        return marksPrints;
    }

    /** Whether {@code door} keeps this harness's reference pins (the default door's, on the reference database). */
    public boolean keepsTheReferencePins(HarnessDoor door) {
        return door == byDefault;
    }
}
