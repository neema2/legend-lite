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
 * compat.HarnessText}), and how a compatibility door marks a body: a final print off an assert's argument, and, for the
 * corpus, an assert on legend-engine's SQL text recognised at the door ({@link SqlTextAtTheDoor}; the arm that judged
 * those asserts in the test planner was a part until the one-seam program's build 1, 2026-12-04). Parts, never flags (the one-edition program's audit of 2026-12-03: four booleans
 * until then, each read by a branch in {@code HarnessDoor}). Nothing outside this file and {@code HarnessDoor} names a door or a harness's door
 * facts (the finish line's guard, {@code SystemOneEditionFinishLineTest.DOOR_NAMINGS}).
 */
public enum Harness {
    /** PCT's channel A: each case one query, sent by legend-engine's own PCT adapter to the database whole. */
    PCT_CASES(HarnessDoor.PURE, EnumSet.allOf(HarnessDoor.class), HarnessDoor::sentWhole, HarnessDoor::bodyStyle,
            UnaryOperator.identity()),
    /** PCT's channel B: legend-pure's tests' bodies, run whole. */
    PCT_BODIES(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.LITE), (door, query, runtime) -> query,
            HarnessDoor::bodyStyle, UpstreamPrints::marked),
    /** The edge's own tests (compatibility/test-runner): each door's parts tested one at a time, a body admitted with its
     *  prints as written (the review's to revisit: the print rule takes a final print off at every compatibility door). */
    EDGE_TESTS(HarnessDoor.PURE, EnumSet.of(HarnessDoor.PURE, HarnessDoor.ENGINE), (door, query, runtime) -> query,
            HarnessDoor::bodyStyle, UnaryOperator.identity()),
    /** legend-engine's own relational tests (the corpus): a body on the host, its execute()s' queries in the store, its
     *  setup SQL H2's, its asserts on legend-engine's SQL text recognised at the door ({@code SqlTextAtTheDoor}, after
     *  the print rule's marks; the one-seam program's build 1) and judged at the edge; legend-engine's door by
     *  default, legend-pure's a measurement (no pins of its own yet). */
    CORPUS(HarnessDoor.ENGINE, EnumSet.of(HarnessDoor.ENGINE, HarnessDoor.PURE), (door, query, runtime) -> query,
            HarnessDoor::harnessStyle,
            query -> SqlTextAtTheDoor.marked(UpstreamPrints.marked(query)));

    /** How a harness's program is sent at a door: as written, or whole as upstream's harness sent it. */
    public interface Sending {
        TypedQuery sent(HarnessDoor door, TypedQuery query, String runtime);
    }

    private final HarnessDoor byDefault;
    private final Set<HarnessDoor> doors;
    private final Sending sending;
    private final Function<HarnessDoor, PlanStyle> style;
    private final UnaryOperator<TypedQuery> marks;

    Harness(HarnessDoor byDefault, Set<HarnessDoor> doors, Sending sending, Function<HarnessDoor, PlanStyle> style,
            UnaryOperator<TypedQuery> marks) {
        this.byDefault = byDefault;
        this.doors = doors;
        this.sending = sending;
        this.style = style;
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

    /** {@code admitted} with the final prints a compatibility door takes off an assert's argument marked (the print
     *  rule), and for the corpus its SQL-text asserts recognised ({@link SqlTextAtTheDoor}), where this harness's door
     *  takes them; as it is otherwise. */
    public TypedQuery marked(TypedQuery admitted) {
        return marks.apply(admitted);
    }

    /** Whether {@code door} keeps this harness's reference pins (the default door's, on the reference database). */
    public boolean keepsTheReferencePins(HarnessDoor door) {
        return door == byDefault;
    }
}
