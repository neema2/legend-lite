// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.executionplan.DataRef;
import com.legend.executionplan.DataStores;
import com.legend.executionplan.ExecutionPlan;
import com.legend.sql.RawSql;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * THE REFEREE'S LEDGER, READ FROM THE PLANS IT HEARS (the referee spike of 2026-12-07; goal 1, "tests that test the
 * product"): the statements a test's session ran, as the replay referee replays them, taken from the test plans the
 * compatibility hearing is opened with -- each plan's own load and effect steps, in order, the steps before an SQL-text
 * assert recorded when the assert is judged, the rest once the harness knows the run went through. Until this spike the
 * test planner rendered every seed and effect a second time in the referee's dialect ({@code testplan.RefereeCopy},
 * {@code EffectPlanner}'s recorded text), planned the copies into the test plan ({@code TestPlan.extensionsByStep}),
 * and the test runner told the edge each step that ran ({@code testexecutionplan.Edge}); none of it is the test
 * runner's now.
 *
 * <p>The referee's database is H2. A plan whose target is H2 is read as it is: its texts are the ones the referee's H2
 * runs (lite's H2 dialect writes DDL and rows as the referee's copy did; a connection's setup text written for H2 is
 * sent as written). A plan on another database is read through its TWIN: the same admitted program planned by the
 * product's own planner for the referee's H2 ({@code twin}, the harness's), its steps lined up with the run's by the
 * SQL-text asserts' order.
 *
 * <p>What the referee does not see: which of a plan's steps the run skipped. A seed the session already held is not sent
 * by exec but is recorded here again -- a seed is planned whole (it drops or clears what it makes), as exec relies on when
 * it sends it again after a write, so the referee's copy holds the same rows. A step inside a branch is not recorded
 * (counted in {@link #BRANCHED}): which arm ran is the run's.
 */
public final class PlanLedger {

    /** The database the SQL-text replay referee runs on: its ledger is read in this database's spelling (the test
     *  runner's {@code testplan.RefereeCopy.DATABASE} until the referee spike of 2026-12-07). */
    public static final com.legend.model.ConnectionDefinition.DatabaseType DATABASE =
            com.legend.model.ConnectionDefinition.DatabaseType.H2;

    /** Load or effect steps inside a planned branch, not recorded (a measurement: the run alone knows the arm). */
    public static final java.util.concurrent.atomic.LongAdder BRANCHED = new java.util.concurrent.atomic.LongAdder();
    /** Twins planned. */
    public static final java.util.concurrent.atomic.LongAdder TWINNED = new java.util.concurrent.atomic.LongAdder();
    /** Plans with no twin, or one whose SQL-text asserts do not line up with the run's plan: nothing recorded for them
     *  (a measurement). */
    public static final java.util.concurrent.atomic.LongAdder UNALIGNED = new java.util.concurrent.atomic.LongAdder();

    private final DataStores stores;
    /** The admitted program planned for the referee's H2, or none (the harness's lane runs on H2). */
    private final @Nullable Function<TypedQuery, TestPlan> twin;
    private @Nullable RawLedger.Recorder recorder;
    /** The test's body's twin: the first program its door admitted, planned for the referee's H2 (or none: no twin,
     *  or the planner refused it, which refuses the run's own plan too). */
    private @Nullable Twin body;
    /** A setup admitted after the body and not yet opened, with its twin. */
    private @Nullable Twin setup;
    private boolean bodySeen;

    /** A program's twin, planned when its door admitted it -- planning is refused inside a run (the runtime wall,
     *  {@code base.RunScope}), and the hearing is opened inside one -- and whether the program has statement effects
     *  (a setup with none never runs). */
    private record Twin(@Nullable TestPlan plan, boolean effects) {
    }
    /** The plan opened last, and how far it is recorded. */
    private @Nullable Open open;

    /** A ledger reading plans that run on a database whose texts the referee's H2 runs as written ({@code twin} none),
     *  or planned again for it by {@code twin}; a file a load reads resolved through {@code stores}. */
    public PlanLedger(DataStores stores, @Nullable Function<TypedQuery, TestPlan> twin) {
        this.stores = stores;
        this.twin = twin;
    }

    /** The recorder this test's ledger records into (the harness makes it once it knows the test's session). */
    public void recordInto(RawLedger.Recorder r) {
        this.recorder = r;
    }

    /** A program the test's door admitted: the body first, then each setup. On a lane not on the referee's database,
     *  its twin is planned here, at the door, before any run. */
    public void admitted(TypedQuery q) {
        if (twin == null) {
            return;
        }
        boolean first = !bodySeen;
        bodySeen = true;
        boolean effects = first || com.legend.testdoor.TestExecution.statementEffects(q);
        TestPlan planned = null;
        if (effects) {
            try {
                planned = twin.apply(q);
                TWINNED.increment();
            } catch (RuntimeException refused) {
                // the product's planner refuses the program for the referee's H2: the twin is none, counted
                UNPLANNED.increment();
            }
        }
        if (first) {
            body = new Twin(planned, true);
        } else {
            setup = new Twin(planned, effects);
        }
    }

    /** Programs the product's planner refused to plan for the referee's H2 (a measurement). */
    public static final java.util.concurrent.atomic.LongAdder UNPLANNED = new java.util.concurrent.atomic.LongAdder();

    /** A plan is about to run: the plan opened before it ran through (a setup's: the runner opens the next only after
     *  it), recorded whole; this one recorded as its asserts are judged. */
    public void opened(TestPlan plan) {
        complete();
        @Nullable TestPlan source = plan;
        if (twin != null && !onReferee(plan)) {
            Twin from = setup != null && setup.effects() ? setup : body;
            setup = null;
            if (from == null) {
                throw new IllegalStateException("a plan opened with no program admitted to plan its twin from");
            }
            TestPlan h2 = from.plan();
            if (h2 == null || judged(h2).size() != judged(plan).size()) {
                // no twin, or one whose SQL-text asserts do not line up: nothing recorded for the plan, counted -- never
                // the run's own texts, which are another database's (no fallback, AGENTS.md invariant 4)
                UNALIGNED.increment();
                source = null;
            } else {
                source = h2;
            }
        } else {
            setup = null;
        }
        open = new Open(plan, source == null ? List.of() : flattened(source));
    }

    /** The SQL-text assert {@code j} of the open plan is judged: every load and effect step before it recorded. */
    public void upTo(HostJudgment.EdgeJudged j) {
        Open o = open;
        if (o == null) {
            return;
        }
        List<HostJudgment.EdgeJudged> mine = judged(o.plan);
        int k = -1;
        for (int i = 0; i < mine.size(); i++) {
            if (mine.get(i) == j) {
                k = i;
                break;
            }
        }
        if (k < 0) {
            k = mine.indexOf(j);
        }
        if (k < 0) {
            throw new IllegalStateException("an SQL-text assert judged that the open plan does not hold");
        }
        while (o.next < o.items.size()) {
            Item item = o.items.get(o.next);
            if (item instanceof Item.Judged at && at.ordinal() == k) {
                return;
            }
            o.next++;
            if (item instanceof Item.Step s) {
                record(s.node());
            }
        }
    }

    /** The open plan ran through: its steps not yet recorded, recorded. */
    public void complete() {
        Open o = open;
        open = null;
        if (o == null) {
            return;
        }
        for (; o.next < o.items.size(); o.next++) {
            if (o.items.get(o.next) instanceof Item.Step s) {
                record(s.node());
            }
        }
    }

    /** The open plan did not run through: what it recorded stays (the harness rolls an effectful attempt back). */
    public void abandon() {
        open = null;
    }

    // ---- reading a plan ---------------------------------------------------------------------------------------------

    private static final class Open {
        final TestPlan plan;
        final List<Item> items;
        int next;

        Open(TestPlan plan, List<Item> items) {
            this.plan = plan;
            this.items = items;
        }
    }

    private sealed interface Item {
        record Step(ExecutionPlan.Node node) implements Item {
        }

        record Judged(int ordinal) implements Item {
        }
    }

    /** Whether {@code plan} runs on the referee's own database: its texts are the referee's. */
    private static boolean onReferee(TestPlan plan) {
        return plan.session().database() instanceof ExecutionPlan.Database.Declared d
                && d.type().name().equals(DATABASE.name());
    }

    /** {@code plan}'s load and effect steps and its SQL-text asserts, in the order the run reaches them. */
    private static List<Item> flattened(TestPlan plan) {
        List<Item> out = new ArrayList<>();
        int[] ordinal = {0};
        flatten(plan.steps(), out, ordinal, false);
        return out;
    }

    private static void flatten(List<TestPlan.TestStep> steps, List<Item> out, int[] ordinal, boolean branched) {
        for (TestPlan.TestStep step : steps) {
            switch (step) {
                case TestPlan.Run r -> {
                    if (r.node() instanceof ExecutionPlan.Load || r.node() instanceof ExecutionPlan.Effect) {
                        if (branched) {
                            BRANCHED.increment();
                        } else {
                            out.add(new Item.Step(r.node()));
                        }
                    }
                }
                case TestPlan.FrameRun f -> {
                }
                case TestPlan.Verdicts v -> {
                    for (TestPlan.Verdict each : v.verdicts()) {
                        if (each.host() != null) {
                            List<HostJudgment.EdgeJudged> found = new ArrayList<>();
                            judgedIn(each.host().judgment(), found);
                            for (int i = 0; i < found.size(); i++) {
                                out.add(new Item.Judged(ordinal[0]++));
                            }
                        }
                    }
                }
                case TestPlan.Branch b -> {
                    flatten(b.then(), out, ordinal, true);
                    flatten(b.otherwise(), out, ordinal, true);
                }
                case TestPlan.Isolated i -> throw new IllegalStateException("the referee reads a plan of one judge");
            }
        }
    }

    /** {@code plan}'s SQL-text asserts, in the order {@link #flattened} counts them. */
    private static List<HostJudgment.EdgeJudged> judged(TestPlan plan) {
        List<HostJudgment.EdgeJudged> out = new ArrayList<>();
        judgedSteps(plan.steps(), out);
        return out;
    }

    private static void judgedSteps(List<TestPlan.TestStep> steps, List<HostJudgment.EdgeJudged> out) {
        for (TestPlan.TestStep step : steps) {
            switch (step) {
                case TestPlan.Verdicts v -> {
                    for (TestPlan.Verdict each : v.verdicts()) {
                        if (each.host() != null) {
                            judgedIn(each.host().judgment(), out);
                        }
                    }
                }
                case TestPlan.Branch b -> {
                    judgedSteps(b.then(), out);
                    judgedSteps(b.otherwise(), out);
                }
                case TestPlan.Run r -> {
                }
                case TestPlan.FrameRun f -> {
                }
                case TestPlan.Isolated i -> throw new IllegalStateException("the referee reads a plan of one judge");
            }
        }
    }

    private static void judgedIn(HostJudgment j, List<HostJudgment.EdgeJudged> out) {
        switch (j) {
            case HostJudgment.EdgeJudged e -> out.add(e);
            case HostJudgment.Messaged m -> judgedIn(m.inner(), out);
            case HostJudgment.Negated n -> judgedIn(n.inner(), out);
            case HostJudgment.Unrolled u -> u.parts().forEach(p -> judgedIn(p.judgment(), out));
            default -> {
            }
        }
    }

    // ---- recording a step -------------------------------------------------------------------------------------------

    /** {@code node}'s statements as the referee replays them: a load's each, a file's read over its verified bytes, an
     *  effect's script; the graph's system store's load is no body's and records nothing. */
    private void record(ExecutionPlan.Node node) {
        RawLedger.Recorder r = java.util.Objects.requireNonNull(recorder, "the test's recorder, made with its options");
        switch (node) {
            case ExecutionPlan.Load load -> {
                if (load.target().database() instanceof ExecutionPlan.Database.System) {
                    return;
                }
                for (ExecutionPlan.LoadStep step : load.steps()) {
                    switch (step) {
                        case ExecutionPlan.LoadStep.Statement s -> r.recordExecuted(s.sql(), RawSql.isSingleQuery(s.sql()));
                        case ExecutionPlan.LoadStep.Statements s -> {
                            for (var statement : load.plannedStatements(s)) {
                                r.recordExecuted(statement.text(), false);
                            }
                        }
                        case ExecutionPlan.LoadStep.File f -> {
                            switch (f.delivery()) {
                                case ExecutionPlan.LoadStep.Delivery.Reads reads -> r.recordRead(new RawLedger.FileRead(
                                        bytes(f, load), reads.statements(), reads.after()));
                            }
                        }
                        case ExecutionPlan.LoadStep.Bound b -> throw new IllegalStateException("the referee's ledger"
                                + " reads a host's bound statement, which no test's load holds: " + b.sql());
                        case ExecutionPlan.LoadStep.Stream s -> throw new IllegalStateException("the referee's ledger"
                                + " reads the remote plane " + s.plane() + ", which no test's load holds");
                        case ExecutionPlan.LoadStep.Attach a -> throw new IllegalStateException("the referee's ledger"
                                + " reads the host's value " + a.held() + ", which no test's load holds");
                    }
                }
            }
            case ExecutionPlan.Effect e -> {
                for (String statement : java.util.Objects.requireNonNull(e.script(),
                        "an effect step of a test plan carries its script").statements()) {
                    r.recordExecuted(statement, RawSql.isSingleQuery(statement));
                }
            }
            default -> throw new IllegalStateException("the referee's ledger records a load or an effect, not a "
                    + node.getClass().getSimpleName());
        }
    }

    /** The verified bytes of the file {@code f} names: a content text from the load's bundle, any other through the
     *  run's stores, its digest the reference's. */
    private byte[] bytes(ExecutionPlan.LoadStep.File f, ExecutionPlan.Load load) {
        DataRef ref = f.ref();
        byte[] bytes = ref.namespace() == DataRef.Namespace.CONTENT
                ? java.util.Objects.requireNonNull(load.content().get(ref.digest()),
                        "a load's bundle holds every content text it reads").getBytes(
                        java.nio.charset.StandardCharsets.UTF_8)
                : stores.read(ref.namespace(), ref.name());
        if (bytes.length != ref.size() || !DataStores.sha256(bytes).equals(ref.digest())) {
            throw new IllegalStateException("the referee's copy of the file '" + ref.name() + "' is not the data the"
                    + " plan's load read: " + bytes.length + " bytes of digest " + DataStores.sha256(bytes)
                    + ", where the plan names " + ref.size() + " bytes of digest " + ref.digest());
        }
        return bytes;
    }
}
