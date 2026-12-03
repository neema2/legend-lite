// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.database.PlanStyle;

import java.util.EnumSet;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * THE HARNESSES, EACH DEFINED ONCE (the one-edition program's L8, 2026-12-02): which tests a run runs, the other axis
 * beside the door ({@link HarnessDoor}: whose rules read and judge them). A harness's parts are its constant's arguments:
 * the door it runs at by default and the doors it runs at, how its programs are sent (as upstream itself ran its tests),
 * the plan style they take at a door (the door's own, or in the harness's dialects where the setup SQL is H2's, {@code
 * compat.HarnessText}), the arm that judges its asserts on legend-engine's SQL text, and how a compatibility door marks a
 * final print off an assert's argument. Parts, never flags (the one-edition program's audit of 2026-12-03: four booleans
 * until then, each read by a branch in {@code HarnessDoor}). Nothing outside this file and {@code HarnessDoor} names a door or a harness's door
 * facts (the finish line's guard, {@code SystemOneEditionFinishLineTest.DOOR_NAMINGS}).
 */
public enum Harness {
    /** PCT's channel A: each case one query, sent by legend-engine's own PCT adapter to the database whole. */
    PCT_CASES(HarnessDoor.PURE, EnumSet.allOf(HarnessDoor.class), HarnessDoor::sentWhole, HarnessDoor::bodyStyle,
            com.legend.testplan.NoEngineTestText.NONE, UnaryOperator.identity(), EnginePlanTexts.INSTANCE),
    /** PCT's channel B: legend-pure's tests' bodies, run whole. */
    PCT_BODIES(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.LITE), (door, query, runtime) -> query,
            HarnessDoor::bodyStyle, com.legend.testplan.NoEngineTestText.NONE, UpstreamPrints::marked,
            EnginePlanTexts.INSTANCE),
    /** The edge's own tests (compatibility/test-runner): each door's parts tested one at a time, a body admitted with its
     *  prints as written (the review's to revisit: the print rule takes a final print off at every compatibility door). */
    EDGE_TESTS(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.ENGINE), (door, query, runtime) -> query,
            HarnessDoor::bodyStyle, com.legend.testplan.NoEngineTestText.NONE, UnaryOperator.identity(),
            EnginePlanTexts.INSTANCE),
    /** legend-engine's own relational tests (the corpus): a body on the host, its execute()s' queries in the store, its
     *  setup SQL H2's, its asserts on legend-engine's SQL text judged by the harness's arm; legend-engine's door by
     *  default, legend-pure's a measurement (no pins of its own yet). */
    CORPUS(HarnessDoor.ENGINE, EnumSet.of(HarnessDoor.ENGINE, HarnessDoor.PURE), (door, query, runtime) -> query,
            HarnessDoor::bodyStyle, EdgeEngineTestText.INSTANCE, UpstreamPrints::marked,
            H2SetupText.PLANS);

    /** How a harness's program is sent at a door: as written, or whole as upstream's harness sent it. */
    public interface Sending {
        TypedQuery sent(HarnessDoor door, TypedQuery query, String runtime);
    }

    private final HarnessDoor byDefault;
    private final Set<HarnessDoor> doors;
    private final Sending sending;
    private final Function<HarnessDoor, PlanStyle> style;
    private final com.legend.testplan.EngineTestText sqlTextArm;
    private final UnaryOperator<TypedQuery> marks;
    private final com.legend.testplan.UpstreamPlans plans;

    Harness(HarnessDoor byDefault, Set<HarnessDoor> doors, Sending sending, Function<HarnessDoor, PlanStyle> style,
            com.legend.testplan.EngineTestText sqlTextArm, UnaryOperator<TypedQuery> marks,
            com.legend.testplan.UpstreamPlans plans) {
        this.plans = plans;
        this.byDefault = byDefault;
        this.doors = doors;
        this.sending = sending;
        this.style = style;
        this.sqlTextArm = sqlTextArm;
        this.marks = marks;
    }

    /** The door this harness runs at when the property names none. */
    public HarnessDoor byDefault() {
        return byDefault;
    }

    /** The doors this harness runs at. */
    public Set<HarnessDoor> doors() {
        return doors;
    }

    /** {@code query} as this harness's program is sent at {@code door}: whole as upstream's harness sent it (a PCT case by
     *  legend-engine's adapter: the door writes it so, {@code HarnessDoor.sentWhole}; since the one-edition program's L5,
     *  2026-12-03, instead of choosing a style whose edition said so), or as written (a body on the host with its queries
     *  in the store). */
    public TypedQuery sent(HarnessDoor door, TypedQuery query, String runtime) {
        return sending.sent(door, query, runtime);
    }

    /** The plan style this harness's programs take at {@code door}: the door's body style, or, where this harness's setup
     *  SQL is written for H2 (legend-engine's tests'), the door's style in the harness's dialects. */
    public PlanStyle style(HarnessDoor door) {
        return style.apply(door);
    }

    /** The arm that judges this harness's asserts on legend-engine's SQL text ({@code sqlRemoveFormatting} and its kin),
     *  installed by a compatibility door ({@code EdgeEngineTestText}; the product's, which claims none, where the
     *  harness's tests assert no such text; the one-edition program's L8, 2026-12-02, census C09: until then a facet of
     *  the harness's styles). */
    public com.legend.testplan.EngineTestText sqlTextArm() {
        return sqlTextArm;
    }

    /** {@code admitted} with the final prints a compatibility door takes off an assert's argument marked (the print
     *  rule), where this harness's door takes them; as it is otherwise. */
    public TypedQuery marked(TypedQuery admitted) {
        return marks.apply(admitted);
    }

    /** The plan texts this harness's programs take at a compatibility door: legend-engine's, or, where its setup SQL is
     *  written for H2 (legend-engine's tests'), legend-engine's with that text translated for the session's database at
     *  the step after inlining ({@link H2SetupText}; spike A, 2026-12-03: until then the door's style in the harness's
     *  dialects). */
    public com.legend.testplan.UpstreamPlans plans() {
        return plans;
    }

    /** Whether {@code door} keeps this harness's reference pins (the default door's, on the reference database). */
    public boolean keepsTheReferencePins(HarnessDoor door) {
        return door == byDefault;
    }
}
