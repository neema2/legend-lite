// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.database.PlanStyle;
import com.legend.testplan.PlanningOptions.JudgeMode;

import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * THE DOORS, EACH DEFINED ONCE (the one-edition program's L8, 2026-12-02; the plan of record,
 * docs/records/edition-homework/one-edition-PLAN-2026-12-02.md, step L8). A test run is a harness ({@link Harness}:
 * which tests) at a door (this: whose rules read and judge them) on a database; the two are independent, each defined
 * in one place, and nothing else names either (the user, 2026-12-02: "I thought we wanted one PLACE that all decisions
 * were made not only that the Door is made once but that is also the only place that ever even references"; then of the
 * two axes, "Yes that is the design").
 *
 * <p>A door's parts are its constant's arguments: how it admits a test body and a query, its error words, how it lifts a
 * final print, its plan styles, its options' edge, its run hook, and the judges it allows. A harness asks its run's door
 * for its parts and never asks which door it is. The door is read from one property, {@value #PROPERTY}, here alone; it
 * replaced the harness's switches on who is asking (the code census's H01, H02 and H04), and each harness declares its
 * default door and the doors it runs in {@link Harness}.
 *
 * <p>Two styles remain for legend-engine's door until L5: a PCT case is sent to the database whole by legend-engine's
 * own adapter ({@code PureText.ENGINE_PCT}), a legend-engine test's body runs on the host with its store queries in the
 * database ({@code PureText.ENGINE_TESTS}). That is a fact of the harness ({@link Harness#wholeInTheStore}), not of the
 * door; the style it picks goes when the planner works out where code runs from the program's shape alone (P10, L5).
 */
public enum HarnessDoor {
    // lite's own door: the body and the query as written, lite's own words, no print lifted (lite's route prints in the
    // database), the product's style, no edge recorded and no appeal heard, any judge
    LITE(typed -> typed, typed -> typed, e -> String.valueOf(e.getMessage()), query -> null,
            PlanStyle.PRODUCT, PlanStyle.PRODUCT, null, false, EnumSet.allOf(JudgeMode.class), JudgeMode.BOTH),
    // legend-pure's door: a body read as legend-pure's tests read it (the edge's test-body door, B3 step 2, 2026-11-24),
    // a query's comparisons across types answered Pure's way, legend-pure's words, a final print lifted (a value's too),
    // legend-pure's style (UPSTREAM, in the harness's dialects where its setup SQL is H2's), the compatibility edge, the
    // host judge alone (rule 4 of the compatibility program's rules of record)
    PURE(UpstreamTestBodies::admittedForPure, com.legend.edge.PureComparisons::asPures,
            com.legend.edge.PureMessages::compile, query -> com.legend.edge.PrintedRelations.lift(query, true),
            com.legend.edge.PureText.UPSTREAM, com.legend.edge.PureText.UPSTREAM, HarnessText.UPSTREAM, true,
            EnumSet.of(JudgeMode.HOST), JudgeMode.HOST),
    // legend-engine's door: a body read and planned as the product's legend-engine door for a body reads and plans it
    // (EngineProjectAudience, a project's own tests: the door defined once there, this one built on it -- L8, C30, the
    // user's word of 2026-12-02 to option A), a query's comparisons the database's, legend-pure's words, a relation's
    // final print lifted (a value's stays in the query: its database's cast is legend-engine's own answer), a case sent
    // whole in its own style (see the class's note), the compatibility edge, the host judge alone
    ENGINE(EngineProjectAudience::read, com.legend.edge.EngineComparisons::asTheDatabases,
            com.legend.edge.PureMessages::compile, query -> com.legend.edge.PrintedRelations.lift(query, false),
            EngineProjectAudience.BODY_STYLE, com.legend.edge.PureText.ENGINE_PCT, HarnessText.ENGINE_TESTS,
            true, EnumSet.of(JudgeMode.HOST), JudgeMode.HOST);

    /** The property, read here alone. */
    public static final String PROPERTY = "legend.harness.door";

    /** A query's final print lifted to the door, or none. */
    public interface Lift {
        com.legend.edge.PrintedRelations.@Nullable Lifted of(TypedQuery query);
    }

    private final UnaryOperator<TypedQuery> admitsBody;
    private final UnaryOperator<TypedQuery> admitsQuery;
    private final Function<Throwable, String> words;
    private final Lift lifts;
    private final PlanStyle bodyStyle;
    private final PlanStyle caseStyle;
    private final @Nullable PlanStyle harnessStyle;
    private final boolean compatibility;
    private final Set<JudgeMode> judges;
    private final JudgeMode judge;

    HarnessDoor(UnaryOperator<TypedQuery> admitsBody, UnaryOperator<TypedQuery> admitsQuery,
            Function<Throwable, String> words, Lift lifts, PlanStyle bodyStyle, PlanStyle caseStyle,
            @Nullable PlanStyle harnessStyle, boolean compatibility, Set<JudgeMode> judges, JudgeMode judge) {
        this.admitsBody = admitsBody;
        this.admitsQuery = admitsQuery;
        this.words = words;
        this.lifts = lifts;
        this.bodyStyle = bodyStyle;
        this.caseStyle = caseStyle;
        this.harnessStyle = harnessStyle;
        this.compatibility = compatibility;
        this.judges = judges;
        this.judge = judge;
    }

    /** The door {@code harness} runs at: the property's, its default when the property names none; a door the harness
     *  does not run refused by name. */
    public static HarnessDoor current(Harness harness) {
        return named(System.getProperty(PROPERTY), harness);
    }

    /** {@code door}, where {@code harness}'s run is at it; any other refused by name (a lane that runs at one door). */
    public static HarnessDoor require(HarnessDoor door, Harness harness) {
        HarnessDoor current = current(harness);
        if (current != door) {
            throw new IllegalArgumentException("this lane runs " + harness + " at " + door.value() + "'s door alone: -D"
                    + PROPERTY + "=" + door.value() + ", not " + current.value());
        }
        return door;
    }

    /** The door {@code named} names for {@code harness} ({@link #current} without the property: tests). */
    public static HarnessDoor named(@Nullable String named, Harness harness) {
        HarnessDoor door;
        if (named == null) {
            door = harness.byDefault();
        } else {
            try {
                door = valueOf(named.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("-D" + PROPERTY + "=" + named + ": lite, pure or engine", e);
            }
        }
        if (!harness.doors().contains(door)) {
            throw new IllegalArgumentException("-D" + PROPERTY + "=" + door.value() + ": " + harness
                    + " runs at " + harness.doors() + " only");
        }
        return door;
    }

    /** This door's value for {@value #PROPERTY}. */
    public String value() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** The lane suffix of this door for {@code harness}: none at its default door, else the door's value. */
    public String laneSuffix(Harness harness) {
        return this == harness.byDefault() ? "" : "-" + value();
    }

    /** A test body as this door reads it, before it is planned; where the harness asks for it, each print that is an
     *  assert's argument taken off (the print rule, 2026-11-28: {@code compat.UpstreamPrints.marked}). */
    public TypedQuery admittedBody(TypedQuery typed, Harness harness) {
        TypedQuery admitted = admitsBody.apply(typed);
        return compatibility && harness.marksPrints() ? UpstreamPrints.marked(admitted) : admitted;
    }

    /** A query (a PCT case) as this door admits each comparison across types in it (B3 step 5, the one equality). */
    public TypedQuery admittedQuery(TypedQuery typed) {
        return admitsQuery.apply(typed);
    }

    /** Any error of a case in this door's words. */
    public String words(Throwable e) {
        return words.apply(e);
    }

    /** A query's final print lifted to the door ({@code edge.PrintedRelations}), or none. */
    public com.legend.edge.PrintedRelations.@Nullable Lifted lifted(TypedQuery query) {
        return lifts.of(query);
    }

    /** The plan style of this door for {@code harness}: its case style where upstream sent the program to the store
     *  whole, its body style otherwise; in the harness's dialects where the harness's setup SQL is H2's. */
    public PlanStyle style(Harness harness) {
        if (harness.setupSqlIsUpstreams()) {
            if (harnessStyle == null) {
                throw new IllegalArgumentException(harness + " at " + this + "'s door: no style of this door in the"
                        + " harness's dialects (its setup SQL is H2's)");
            }
            return harnessStyle;
        }
        return harness.wholeInTheStore() ? caseStyle : bodyStyle;
    }

    /** This door's style in the harness's dialects ({@code compat.HarnessText}: a test that sends legend-engine's H2
     *  text to another database plans in it); refused by name at a door that has none. */
    public PlanStyle harnessStyle() {
        if (harnessStyle == null) {
            throw new IllegalArgumentException(value() + "'s door has no style in the harness's dialects");
        }
        return harnessStyle;
    }

    /** The options a run of {@code harness} at this door starts from: the compatibility edge recording into
     *  {@code recorder} with {@code stores} at a compatibility door, the product's otherwise, with this door's planning
     *  parts for the harness ({@link #dressed}). */
    public com.legend.testdoor.ExecuteOptions options(Harness harness, RawLedger.Recorder recorder,
            com.legend.executionplan.DataStores stores) {
        return dressed(compatibility
                ? com.legend.testdoor.ExecuteOptions.recording(new CompatEdge(recorder, stores), stores)
                : com.legend.testdoor.ExecuteOptions.NONE, harness);
    }

    /** {@code options} with this door's planning parts for {@code harness}: its style ({@link #style}) and, at a
     *  compatibility door for a harness whose tests assert legend-engine's SQL text, the harness's arm that judges such
     *  an assert ({@code EdgeEngineTestText}; census C09, L8, 2026-12-02: until then a facet of the harness's styles,
     *  asked of the style by {@code PlanStyle.answers}); none otherwise. Lite's door installs none: where the arm runs a
     *  failed text is appealed, and no lite run judges legend-engine's text. A measure that plans a harness's bodies
     *  with options of its own takes the door's parts here. */
    public com.legend.testdoor.ExecuteOptions dressed(com.legend.testdoor.ExecuteOptions options, Harness harness) {
        return options.withStyle(style(harness))
                .withSqlTextArm(compatibility && harness.assertsUpstreamsSqlText() ? EdgeEngineTestText.INSTANCE : null);
    }

    /** The audience of one test of {@code harness} at this door, for the Pure test runner, which asks for one per test
     *  (census C30, the one-edition program's L8, 2026-12-02; the user's word to option A, "Okay"): this door's options for
     *  the harness ({@link #options}), its run hook ({@link #run}) and its body reader ({@link #admittedBody}), built here
     *  where the door is defined. The harness hands in its own per-test machinery alone: {@code recorderFor} makes the
     *  recorder the test's options record into, given whether the test runs on its package's shared session, and
     *  {@code refereeFor} the referee that decides an appeal from that recorder. Until L8 the corpus wrote this audience
     *  itself, in its tests' code, where the hooks' closed list could not see it. */
    public com.legend.test.Audience audience(Harness harness,
            java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor,
            java.util.function.Function<RawLedger.Recorder, SqlReplayReferee> refereeFor,
            com.legend.executionplan.DataStores stores) {
        return new HarnessAudience(this, harness, recorderFor, refereeFor, stores);
    }

    /** One test's audience at a door: its recorder and referee made when the runner asks for its options (the runner
     *  asks for them before the run hook), the run hook deciding by that referee. */
    private static final class HarnessAudience implements com.legend.test.Audience {
        private final HarnessDoor door;
        private final Harness harness;
        private final java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor;
        private final java.util.function.Function<RawLedger.Recorder, SqlReplayReferee> refereeFor;
        private final com.legend.executionplan.DataStores stores;
        private @Nullable SqlReplayReferee referee;

        HarnessAudience(HarnessDoor door, Harness harness,
                java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor,
                java.util.function.Function<RawLedger.Recorder, SqlReplayReferee> refereeFor,
                com.legend.executionplan.DataStores stores) {
            this.door = door;
            this.harness = harness;
            this.recorderFor = recorderFor;
            this.refereeFor = refereeFor;
            this.stores = stores;
        }

        @Override
        public com.legend.testdoor.ExecuteOptions options(boolean shared) {
            RawLedger.Recorder recorder = recorderFor.apply(shared);
            referee = refereeFor.apply(recorder);
            return door.options(harness, recorder, stores);
        }

        @Override
        public com.legend.testexec.EdgeRun edgeRun() {
            return door.run(referee);
        }

        @Override
        public TypedQuery admitted(TypedQuery typed) {
            return door.admittedBody(typed, harness);
        }
    }

    /** The run hook at this door: the compatibility edge's appeals, decided by {@code referee} where the harness has
     *  one; none at lite's own door. */
    public com.legend.testexec.EdgeRun run(@Nullable SqlReplayReferee referee) {
        return compatibility ? AppealRun.with(referee) : com.legend.testexec.NoEdgeRun.NONE;
    }

    /** The judge {@code asked} names ({@code null}: this door's own), refused by name where this door does not allow it
     *  (the host judge is compatibility's only judge, rule 4). */
    public JudgeMode judge(@Nullable String asked) {
        JudgeMode mode = asked == null ? judge : JudgeMode.valueOf(asked);
        if (!judges.contains(mode)) {
            throw new IllegalArgumentException("the judge " + mode + " at " + value() + "'s door: it allows " + judges
                    + " (the host judge is compatibility's only judge, rule 4 of the compatibility program's rules of"
                    + " record)");
        }
        return mode;
    }
}
