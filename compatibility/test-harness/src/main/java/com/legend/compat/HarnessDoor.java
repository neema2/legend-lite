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
 * final print, how it sends a case upstream sent to the store whole, its plan styles, its options' edge, its run hook,
 * and the judges it allows. A harness asks its run's door
 * for its parts and never asks which door it is. The door is read from one property, {@value #PROPERTY}, here alone; it
 * replaced the harness's switches on who is asking (the code census's H01, H02 and H04), and each harness declares its
 * default door and the doors it runs in {@link Harness}.
 *
 * <p>One style for each door. A PCT case is sent to the database whole by legend-engine's own adapter, under
 * {@code ->from(runtime)}; a legend-engine test's body runs on the host with its store queries in the database. Where
 * upstream sent the harness's programs whole ({@link Harness#wholeInTheStore}), legend-engine's door writes the case as
 * its adapter sends it ({@link #sent}), and the planner works out where its code runs from that shape alone (P10; the
 * one-edition program's L5, 2026-12-03: until then a second style of this door's, {@code PureText.ENGINE_PCT}, whose
 * edition said every program ran in the store).
 */
public enum HarnessDoor {
    // lite's own door: the body and the query as written, lite's own words, no print lifted (lite's route prints in the
    // database), the product's style, no edge recorded and no appeal heard, any judge
    // (lite's words of a case's error: the test runner's one function of them since the one-seam program's build C,
    // 2026-12-04; until then spelled here a second way, the same expression)
    LITE(typed -> typed, typed -> typed, e -> com.legend.testexec.LiteWords.caught(e), query -> null,
            (query, runtime) -> query,
            PlanStyle.PRODUCT, null, Edge.NONE, EnumSet.allOf(JudgeMode.class), JudgeMode.BOTH),
    // legend-pure's door: a body read as legend-pure's tests read it (the edge's test-body door, B3 step 2, 2026-11-24),
    // a query's comparisons across types answered Pure's way, legend-pure's words, a final print lifted (a value's too),
    // legend-pure's style (UPSTREAM, in the harness's dialects where its setup SQL is H2's), the compatibility edge, the
    // host judge alone (rule 4 of the compatibility program's rules of record); a case sent as written (legend-pure runs
    // its PCT with no store)
    PURE(UpstreamTestBodies::admittedForPure, com.legend.edge.PureComparisons::asPures,
            com.legend.edge.PureMessages::compile, query -> com.legend.edge.PrintedRelations.lift(query, true),
            (query, runtime) -> query, com.legend.edge.PureText.EDGE_CONNECTION, HarnessText.HARNESS_CONNECTION, Edge.COMPATIBILITY,
            EnumSet.of(JudgeMode.HOST), JudgeMode.HOST),
    // legend-engine's door: a body read and planned as the product's legend-engine door for a body reads and plans it
    // (EngineProjectAudience, a project's own tests: the door defined once there, this one built on it -- L8, C30, the
    // user's word of 2026-12-02 to option A), a query's comparisons the database's, legend-pure's words, a relation's
    // final print lifted (a value's stays in the query: its database's cast is legend-engine's own answer), a case sent
    // whole as its own PCT adapter sends it (see the class's note), the compatibility edge, the host judge alone
    ENGINE(EngineProjectAudience::read, com.legend.edge.EngineComparisons::asTheDatabases,
            com.legend.edge.PureMessages::compile, query -> com.legend.edge.PrintedRelations.lift(query, false),
            HarnessDoor::underTheRuntime, com.legend.edge.PureText.EDGE_CONNECTION, HarnessText.HARNESS_CONNECTION,
            Edge.COMPATIBILITY, EnumSet.of(JudgeMode.HOST), JudgeMode.HOST);

    /** The property, read here alone. */
    public static final String PROPERTY = "legend.harness.door";

    /** A query's final print lifted to the door, or none. */
    public interface Lift {
        com.legend.edge.PrintedRelations.@Nullable Lifted of(TypedQuery query);
    }

    /** A case as the door sends it to be run where upstream sent the harness's programs to the store whole. */
    /** A door's run hook, made with the referee of the harness's replays where it has one. */
    public interface Hearing {
        com.legend.testexec.EdgeRun with(@Nullable SqlReplayReferee referee);
    }

    public interface Send {
        TypedQuery of(TypedQuery query, String runtime);
    }

    private final UnaryOperator<TypedQuery> admitsBody;
    private final UnaryOperator<TypedQuery> admitsQuery;
    private final Function<Throwable, String> words;
    private final Lift lifts;
    private final Send sends;
    private final PlanStyle bodyStyle;
    private final @Nullable PlanStyle harnessStyle;
    private final Edge edge;
    private final Set<JudgeMode> judges;
    private final JudgeMode judge;

    HarnessDoor(UnaryOperator<TypedQuery> admitsBody, UnaryOperator<TypedQuery> admitsQuery,
            Function<Throwable, String> words, Lift lifts, Send sends, PlanStyle bodyStyle,
            @Nullable PlanStyle harnessStyle, Edge edge, Set<JudgeMode> judges, JudgeMode judge) {
        this.admitsBody = admitsBody;
        this.admitsQuery = admitsQuery;
        this.words = words;
        this.lifts = lifts;
        this.sends = sends;
        this.bodyStyle = bodyStyle;
        this.harnessStyle = harnessStyle;
        this.edge = edge;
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
        return admittedBody(typed, harness, SeedRows.NONE);
    }

    /** {@link #admittedBody(TypedQuery, Harness)} with the harness's seed rows for the test written first, typed by the
     *  type-checker ({@link SeedRows#writtenInto}): the door's one input step, the rows its data (the private-seeds
     *  build, 2026-12-05). */
    public TypedQuery admittedBody(TypedQuery typed, Harness harness, SeedRows seeds) {
        // the rows after the door's admission: it types the body in the door's edition (a new query), and the rows are
        // typed in that query's own context, the edition's
        return seeds.writtenInto(edge.marks().apply(harness).apply(admitsBody.apply(typed)));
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

    /** The plan style of this door for {@code harness}: its one style, in the harness's dialects where the harness's
     *  setup SQL is H2's. */
    public PlanStyle style(Harness harness) {
        return harness.style(this);
    }

    /** This door's own style for a test body (its harness's when its setup SQL is not H2's). */
    public PlanStyle bodyStyle() {
        return bodyStyle;
    }

    /** {@code query} (a case after its print is lifted, or the relation a lifted print reads) as this door sends it to be
     *  run under {@code runtime}: where upstream sent {@code harness}'s programs to the store whole, as its own harness
     *  wrote them (legend-engine's PCT adapter: the case under {@code ->from(runtime)}, {@link #underTheRuntime});
     *  itself otherwise. */
    public TypedQuery sent(TypedQuery query, Harness harness, String runtime) {
        return harness.sent(this, query, runtime);
    }

    /** {@code query} written as upstream's harness sent its programs whole (a PCT case by legend-engine's adapter): this
     *  door's own sending ({@link Harness#sent}). */
    public TypedQuery sentWhole(TypedQuery query, String runtime) {
        return sends.of(query, runtime);
    }

    /** {@code query} as legend-engine's own PCT adapter sends a case to the database
     *  ({@code testAdapterForRelationalExecution}: the case's expression under {@code ->from(runtime)}): its LAST
     *  statement's value under {@code runtime}'s execution context, as the type-checker binds a written
     *  {@code ->from(runtime)} over a runtime element, so the planner places it in a store query by its shape
     *  ({@code planner.Placement}, P10). The statements before it, the case's constants, are left as written: legend-engine
     *  computes a multi-statement case's constants first, in legend-pure ({@code routing.pure:625-628}), and the planner
     *  places a {@code let} that reads no store so by its shape (the query rule). A value that holds code is sent as
     *  written: its body runs where it is applied; one already under a {@code from} keeps its own. The one-edition
     *  program's L5, 2026-12-03: until then an edition of this door's said every program ran in the store. */
    private static TypedQuery underTheRuntime(TypedQuery query, String runtime) {
        var context = com.legend.compiler.spec.typed.ExecutionContext.NONE.withRuntime(java.util.Optional.of(
                new com.legend.compiler.spec.typed.TypedPackageableRef(runtime,
                        com.legend.compiler.element.type.ExprType.one(new com.legend.compiler.element.type.Type.ClassType(
                                com.legend.compiler.element.type.PlatformTypes.PACKAGEABLE_RUNTIME)))));
        java.util.List<com.legend.compiler.spec.typed.TypedSpec> body = new java.util.ArrayList<>(query.body());
        com.legend.compiler.spec.typed.TypedSpec last = body.get(body.size() - 1);
        body.set(body.size() - 1, last instanceof com.legend.compiler.spec.typed.TypedLet let
                ? new com.legend.compiler.spec.typed.TypedLet(let.name(), underTheRuntime(let.value(), context), let.info())
                : underTheRuntime(last, context));
        return query.withBody(body);
    }

    private static com.legend.compiler.spec.typed.TypedSpec underTheRuntime(com.legend.compiler.spec.typed.TypedSpec value,
            com.legend.compiler.spec.typed.ExecutionContext context) {
        if (value instanceof com.legend.compiler.spec.typed.TypedFrom || holdsCode(value.info().type())) {
            return value;
        }
        return new com.legend.compiler.spec.typed.TypedFrom(value, context, value.info());
    }

    private static boolean holdsCode(com.legend.compiler.element.type.Type t) {
        return t instanceof com.legend.compiler.element.type.Type.FunctionType
                || t instanceof com.legend.compiler.element.type.Type.GenericType g
                        && g.arguments().stream().anyMatch(HarnessDoor::holdsCode);
    }

    /** What this door installs of the compatibility edge ({@link Edge}): its parts, asked; never which door it is. */
    public Edge edge() {
        return edge;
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
        return dressed(edge.base().apply(recorder, stores), harness);
    }

    /** {@code options} with this door's planning parts for {@code harness}: its style ({@link #style}); (the arm that
     *  judged an assert on legend-engine's SQL text, the harness's own at a compatibility door: deleted with the arm,
     *  the one-seam program's build 1, 2026-12-04 -- the corpus's door recognises such an assert in its marks); the
     *  plan text its edge names ({@link Edge#plans}: legend-engine's, {@link EnginePlanTexts}, the step after inlining
     *  that answers the plan-text functions legend-engine's and legend-pure's tests call and their seeds' setup SQL in
     *  its text, census C07a and C07b, 2026-12-03 -- the product's at lite's door, which refuses each by name); and the
     *  judges this door allows, so options asking any other are refused by name wherever they are made, a test runner's
     *  own judge included (rule 4 of the compatibility program's rules of record at a compatibility door: census C26's
     *  link "onto the setting's judges", L8; until then the test planner asked the run's style whether it was the
     *  product's). Refused by name here where {@code options}' judge is not one of them. A measure that plans a harness's bodies with
     *  options of its own takes the door's parts here. */
    public com.legend.testdoor.ExecuteOptions dressed(com.legend.testdoor.ExecuteOptions options, Harness harness) {
        return options.withStyle(style(harness))
                .withUpstreamPlans(edge.plans())
                .withJudges(judges);
    }

    /** The audience of one test of {@code harness} at this door, for the Pure test runner, which asks for one per test
     *  (census C30, the one-edition program's L8, 2026-12-02; the user's word to option A, "Okay"): this door's options for
     *  the harness ({@link #options}), its run hook ({@link #run}) and its body reader ({@link #admittedBody}), built here
     *  where the door is defined. The harness hands in its own per-test machinery alone, and keeps it: {@code recorderFor}
     *  makes the recorder the test's options record into, given whether the test runs on its package's shared session
     *  (and the referee over it, which the harness keeps), and {@code referee} reads the referee that decides the test's
     *  appeals (the runner asks for the options before the run hook). Until L8 the corpus wrote this audience itself, in
     *  its tests' code, where the hooks' closed list could not see it. */
    public com.legend.test.Audience audience(Harness harness,
            java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor,
            java.util.function.Supplier<SqlReplayReferee> referee, com.legend.executionplan.DataStores stores) {
        return audience(harness, recorderFor, referee, stores, SeedRows.NONE);
    }

    /** {@link #audience(Harness, java.util.function.Function, java.util.function.Supplier,
     *  com.legend.executionplan.DataStores)} with the harness's seed rows for the test, its data, which the door writes
     *  into the body it admits (the private-seeds build, 2026-12-05). */
    public com.legend.test.Audience audience(Harness harness,
            java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor,
            java.util.function.Supplier<SqlReplayReferee> referee, com.legend.executionplan.DataStores stores,
            SeedRows seeds) {
        return new HarnessAudience(this, harness, recorderFor, referee, stores, seeds);
    }

    /** One test's audience at a door: the harness's recorder in the door's options, the door's run hook deciding by the
     *  harness's referee. It holds no state of its own: the harness keeps its per-test machinery. */
    private record HarnessAudience(HarnessDoor door, Harness harness,
            java.util.function.Function<Boolean, RawLedger.Recorder> recorderFor,
            java.util.function.Supplier<SqlReplayReferee> referee, com.legend.executionplan.DataStores stores,
            SeedRows seeds)
            implements com.legend.test.Audience {

        @Override
        public com.legend.testdoor.ExecuteOptions options(boolean shared) {
            return door.options(harness, recorderFor.apply(shared), stores);
        }

        @Override
        public com.legend.testexec.EdgeRun edgeRun() {
            return door.run(referee.get());
        }

        @Override
        public TypedQuery admitted(TypedQuery typed) {
            return door.admittedBody(typed, harness, seeds);
        }
    }

    /** The run hook at this door: the compatibility edge's appeals, decided by {@code referee} where the harness has
     *  one; none at lite's own door. */
    public com.legend.testexec.EdgeRun run(@Nullable SqlReplayReferee referee) {
        return edge.run().with(referee);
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

    /**
     * WHAT A DOOR INSTALLS OF THE COMPATIBILITY EDGE, as parts (the one-edition program's audit of 2026-12-03: a boolean
     * until then, read by five branches here, two of which handed out an absent hook that the test runner and the core
     * checked). Lite's door installs the product's objects, each refusing or claiming nothing by name ({@link #NONE});
     * legend-pure's and legend-engine's install the edge's ({@link #COMPATIBILITY}), and a harness's own parts (its
     * marks: the print rule's, and the corpus's SQL-text asserts recognised at the door) only through it. Nothing asks which of the two a door holds: each part is called.
     *
     * @param base       the run's options before the door dresses them: the product's, or the edge's recorder over the
     *                   referee's raw-SQL ledger
     * @param run        the run hook: no appeal heard, or the edge's appeals decided by the referee
     * @param plans      the plan text: the product's, which refuses each plan-text call, or the harness's
     * @param marks      a harness's marks at this door: none, or the harness's own
     * (sqlTextArm, a harness's arm for an assert on legend-engine's SQL text at this door: deleted with the arm, the
     * one-seam program's build 1, 2026-12-04)
     */
    public record Edge(
            java.util.function.BiFunction<RawLedger.Recorder, com.legend.executionplan.DataStores,
                    com.legend.testdoor.ExecuteOptions> base,
            Hearing run,
            com.legend.testplan.UpstreamPlans plans,
            Function<Harness, UnaryOperator<TypedQuery>> marks) {

        /** Lite's own door: the product's options, run hook and plan text; nothing marked. */
        static final Edge NONE = new Edge((recorder, stores) -> com.legend.testdoor.ExecuteOptions.NONE,
                referee -> com.legend.testexec.NoEdgeRun.NONE, com.legend.testplan.NoUpstreamPlans.NONE,
                harness -> UnaryOperator.identity());

        /** A compatibility door: the edge's recorder, its hearing, the harness's seed SQL, and its marks: legend-engine's
         *  deprecated toDDL texts written in the body (UpstreamDdlTexts; the planner's step after inlining answered them
         *  until build 3 of the one-edition program's commit Z, 2026-12-04), then the harness's own. */
        static final Edge COMPATIBILITY = new Edge(
                (recorder, stores) -> com.legend.testdoor.ExecuteOptions.recording(new CompatEdge(recorder, stores),
                        stores),
                AppealRun::with, EnginePlanTexts.INSTANCE,
                harness -> query -> harness.marked(UpstreamDdlTexts.answered(query)));
    }
}
