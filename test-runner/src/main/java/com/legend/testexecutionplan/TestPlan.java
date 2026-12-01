// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import com.legend.executionplan.ExecutionPlan;
import com.legend.executionplan.ExecutionPlan.Column;
import com.legend.executionplan.ExecutionPlan.Keyed;
import com.legend.executionplan.ExecutionPlan.Node;
import com.legend.executionplan.ExecutionPlan.TdsResult;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A TEST BODY'S PLAN (docs/PLAN_AS_DATA_2026_11_07.md 2.1, the design's step 3, 2026-11-08): the product's plan
 * ({@link ExecutionPlan}) keeps what a product query or service needs; a test body's program is this record around it --
 * its steps the product's nodes ({@link Run}), a frame let's eager run ({@link FrameRun}), and the steps only a test
 * holds: its asserts as verdict groups ({@link Verdicts}) and its branches over them ({@link Branch}). Data alone, read
 * back from its JSON ({@code TestPlanJson}) whole: the run reads nothing else. The judge it was planned for is the
 * plan's ({@link Judge}): one body is planned by one judge.
 *
 * @param parameters the body's declared parameters, the product plan's own
 * @param steps      the program's steps, in order
 * @param judge      the judge the body's asserts were planned for
 * @param extensionsByStep    the compatibility edge's records planned at a step, by the step's index (an effect's or a
 *                            seed's ledger texts: the plan-as-data design's step 8, 2.7); empty under lite's own rules
 * @param extensionsByVerdict the edge's records planned for a verdict, by its id; empty under lite's own rules
 * @param answersLastVerdict  the body's last statement is an assert: its verdict is the body's answer, written as host
 *                            rows to the caller's sink (a fact the planner decides; the slice 2 invariant audit's hole
 *                            3, 2026-11-08: the router decided it after the run from the planner's objects)
 * @param session             the target of the session the body runs on: its runtime's, planned (the plan-as-data
 *                            design's slice 5, 2026-11-09: until then the door planned it from the model beside the
 *                            plan, so a plan read back from its JSON could not open its own session)
 *                            (the answer's refusal of no rows is the run's record since stage B's B1, 2026-11-20:
 *                            no {@code answerSizeWords})
 *                            (the plan's {@code words}, the name of its audience's words: gone with item 3's S3,
 *                            2026-11-21 -- a failure is a record of one catalog, so a plan no longer depends on its
 *                            audience)
 */
public record TestPlan(List<ExecutionPlan.Parameter> parameters, List<TestStep> steps, Judge judge,
        Map<Integer, List<Extension>> extensionsByStep, Map<Integer, List<Extension>> extensionsByVerdict,
        boolean answersLastVerdict, ExecutionPlan.Target session, BodyFacts facts) {

    public TestPlan {
        Objects.requireNonNull(session, "session");
        // the body's facts (C5-J item 2, 2026-11-15): what a runner reads of the body, data the plan carries
        Objects.requireNonNull(facts, "facts");
        parameters = List.copyOf(parameters);
        steps = List.copyOf(steps);
        Objects.requireNonNull(judge, "judge");
        if (steps.isEmpty()) {
            throw new IllegalArgumentException("a test plan has at least one step");
        }
        extensionsByStep = copied(extensionsByStep);
        extensionsByVerdict = copied(extensionsByVerdict);
    }

    // (2026-11-08, the slice 3 invariant audit: the two shorter constructors went -- each defaulted answersLastVerdict
    // to false, a latent default that would drop hole 3's fact; every plan states it)

    /** The same plan carrying {@code byVerdict}, its verdicts' records (the appeals they name). */
    public TestPlan withExtensionsByVerdict(Map<Integer, List<Extension>> byVerdict) {
        return new TestPlan(parameters, steps, judge, extensionsByStep, byVerdict, answersLastVerdict, session, facts);
    }

    // (answerSizeWords and withAnswerSizeWords, the answer's refusal of no rows worded at planning: deleted with
    // stage B's B1, 2026-11-20, errors as records -- the run raises the refusal as its record)

    private static Map<Integer, List<Extension>> copied(Map<Integer, List<Extension>> m) {
        java.util.TreeMap<Integer, List<Extension>> out = new java.util.TreeMap<>();
        m.forEach((k, v) -> out.put(k, List.copyOf(v)));
        return java.util.Collections.unmodifiableMap(out);
    }

    /** Which judge a body's verdict steps were planned for: the DATABASE judge (each group's fused statement, or each
     *  verdict's wrapper), the HOST judge (each verdict's base sides), or both, the AGREEMENT judge. */
    public enum Judge { HOST, DATABASE, AGREEMENT }

    /** A step of a test body's program. */
    public sealed interface TestStep permits Run, FrameRun, Verdicts, Branch, Isolated {
    }

    /** BOTH JUDGES, ISOLATED (the user's judge model, 2026-11-17; the orchestrator's (b'), the same day): the body
     *  planned by the HOST judge alone and by the DATABASE judge alone -- each sub-plan byte-identical to what that
     *  judge plans by itself (TestPlannerIsolationTest) -- run each in its own run, and the two runs' assert outcomes
     *  compared by the runner, verdict and message, at this step. The one step of a plan whose judge is
     *  {@link Judge#AGREEMENT}. */
    public record Isolated(TestPlan host, TestPlan database) implements TestStep {
        public Isolated {
            Objects.requireNonNull(host, "host");
            Objects.requireNonNull(database, "database");
            if (host.judge() != Judge.HOST || database.judge() != Judge.DATABASE) {
                throw new IllegalArgumentException("an agreement holds a HOST plan and a DATABASE plan, not "
                        + host.judge() + " and " + database.judge());
            }
        }
    }

    /** A product step as the product's plan holds it (never a sequence: a program's steps are one list). */
    public record Run(Node node) implements TestStep {
        public Run {
            Objects.requireNonNull(node, "node");
            if (node instanceof ExecutionPlan.Sequence) {
                throw new IllegalArgumentException("a test plan's step is one node, never a sequence");
            }
        }
    }

    /** A frame let's EAGER RUN (the test-is-the-product plan's M9): a check sent where the let stands, its rows
     *  dropped, under the statement origin the walk marked for it, LET -- a fact of the plan, where it was the sink's
     *  answer for the step's place until the design's step 3. */
    public record FrameRun(ExecutionPlan.Check check) implements TestStep {
        public FrameRun {
            Objects.requireNonNull(check, "check");
        }
    }

    /** Whether this plan answers: a step that runs a typed result or a constant (a body ending on an assert answers
     *  no rows, its verdicts judged at their steps). */
    public boolean answers() {
        return steps.stream().anyMatch(s -> s instanceof Run r && answering(r.node()));
    }

    /** The product node that answers: its one answering step's, refused by name where it has none or several. */
    public Node answer() {
        List<Node> answers = steps.stream().filter(s -> s instanceof Run r && answering(r.node()))
                .map(s -> ((Run) s).node()).toList();
        if (answers.size() != 1) {
            throw new IllegalStateException("a test plan answers through one result step; this one has "
                    + answers.size());
        }
        return answers.get(0);
    }

    /** The shape of this plan's answer (the product's rule: {@link ExecutionPlan#answerShape}). */
    public TdsResult.Shape answerShape() {
        return ExecutionPlan.reading(parameters, answer()).answerShape();
    }

    /** Whether this plan's answer is a statement's rows, not a value the plan wrote. */
    public boolean sendsTheAnswer() {
        return !(answer() instanceof ExecutionPlan.Constant);
    }

    /** Whether this plan WRITES (the orchestrator's ruling on isolated BOTH, 2026-11-17): any statement that is not a
     *  pure read -- a DDL, a DML, a plan load, a temp or staged table -- decided from the plan's own data alone: the
     *  body's effects and inline-CSV seeds (its facts), its session target's loads, and every write node a step holds
     *  (an update, an effect, a load), a branch's sides and each judge's plan of a pair included -- a write to the
     *  graph's system database aside, which each run leases for itself. A plan that writes
     *  cannot run both judges in turn on one given session: the second would read the first's writes. */
    public boolean writes() {
        if (facts.effects() || facts.seedsInlineCsv() || !session.loads().isEmpty() && !system(session)) {
            return true;
        }
        return steps.stream().anyMatch(TestPlan::writes);
    }

    private static boolean writes(TestStep step) {
        return switch (step) {
            case Run r -> writes(r.node());
            case FrameRun f -> false;
            case Verdicts v -> false;
            case Branch b -> b.then().stream().anyMatch(TestPlan::writes)
                    || b.otherwise().stream().anyMatch(TestPlan::writes);
            case Isolated pair -> pair.host().writes() || pair.database().writes();
        };
    }

    private static boolean writes(Node node) {
        return switch (node) {
            case ExecutionPlan.Update u -> !system(u.sql().target());
            case ExecutionPlan.Effect e -> !system(e.sql().target());
            case ExecutionPlan.Load l -> !system(l.target());
            case ExecutionPlan.Sequence s -> s.steps().stream().anyMatch(TestPlan::writes);
            case ExecutionPlan.TdsResult t -> false;
            case ExecutionPlan.Keyed k -> false;
            case ExecutionPlan.Check c -> false;
            case ExecutionPlan.Constant c -> false;
        };
    }

    /** Whether {@code target} is the graph's system database: leased for each run, never the caller's session, so a
     *  write there (the system metamodel store's seed) is no write to the session two judges would share. */
    private static boolean system(ExecutionPlan.Target target) {
        return target.database() instanceof ExecutionPlan.Database.System;
    }

    /** The statements a verdict group or a branch may read, each a typed or keyed result: a group's fused statement,
     *  each verdict's wrapper, base sides and message; a branch's condition and both sides' steps' (whichever side
     *  runs). What the runner's callback for the step declares; a product step or a frame run has none here. */
    public static List<Node> statements(TestStep step) {
        List<Node> out = new java.util.ArrayList<>();
        statementsOf(step, out);
        return out;
    }

    /** The texts of the statements {@code step} sends, in order: a product step's or a frame run's node's, a verdict
     *  group's or a branch's statements' ({@link #statements}). A raise site's words are filed at a step by a text's
     *  index in this list (the K10 trim, 2026-11-18), and the hearing reads the text back through it; an isolated pair
     *  holds no records of its own (each judge's plan files its own), and is refused by name. */
    public static List<String> sentTexts(TestStep step) {
        List<String> out = new java.util.ArrayList<>();
        switch (step) {
            case Run r -> textsOf(r.node(), out);
            case FrameRun f -> textsOf(f.check(), out);
            case Verdicts v -> statements(v).forEach(n -> textsOf(n, out));
            case Branch b -> statements(b).forEach(n -> textsOf(n, out));
            case Isolated p -> throw new IllegalStateException("an isolated pair is assembled after its two plans, each"
                    + " filed at its own door");
        }
        return out;
    }

    /** The texts of the statements {@code node} sends, in order. */
    private static void textsOf(Node node, List<String> into) {
        switch (node) {
            case ExecutionPlan.Sequence s -> s.steps().forEach(step -> textsOf(step, into));
            case ExecutionPlan.TdsResult t -> into.add(t.sql().statement());
            case ExecutionPlan.Keyed k -> {
                into.add(k.keys().statement());
                into.add(k.body().statement());
            }
            case ExecutionPlan.Update u -> into.add(u.sql().statement());
            case ExecutionPlan.Check c -> into.add(c.sql().statement());
            case ExecutionPlan.Effect e -> into.add(e.sql().statement());
            case ExecutionPlan.Load l -> {
                for (ExecutionPlan.LoadStep step : l.steps()) {
                    if (step instanceof ExecutionPlan.LoadStep.File f
                            && f.delivery() instanceof ExecutionPlan.LoadStep.Delivery.Reads reads) {
                        into.addAll(reads.statements());
                    }
                }
            }
            case ExecutionPlan.Constant c -> {
                // rows, no statement
            }
        }
    }

    private static void statementsOf(TestStep step, List<Node> out) {
        switch (step) {
            case Verdicts v -> {
                if (v.fused() != null) {
                    out.add(v.fused());
                }
                for (Verdict each : v.verdicts()) {
                    if (each.wrapper() != null) {
                        out.add(each.wrapper());
                    }
                    each.base().forEach(side -> sideStatement(side, out));
                    if (each.message() != null) {
                        sideStatement(each.message(), out);
                    }
                    elementMessages(each, out);
                }
            }
            case Branch b -> {
                sideStatement(b.condition(), out);
                b.then().forEach(inner -> statementsOf(inner, out));
                b.otherwise().forEach(inner -> statementsOf(inner, out));
            }
            case Run r -> throw new IllegalArgumentException("a product step's statements are the product plan's");
            case FrameRun f -> throw new IllegalArgumentException("a frame run's statement is its check's");
            // each judge's plan is its own: its statements are its steps'
            case Isolated iso -> {
                iso.host().steps().forEach(each -> statementsOf(each, out));
                iso.database().steps().forEach(each -> statementsOf(each, out));
            }
        }
    }

    /**
     * The statements the test runner SENDS for {@code step} (2026-11-15, PR1's review: the judge-SQL pins counted the
     * fused statement and the base sides alone): a verdict group's fused statement, else each verdict's wrapper; every
     * raising verdict's wrapper (read with the raise's message bound, fused or not); each verdict's base and message
     * sides; a branch's condition, then both sides' judge steps (a measurement counts what either side may send; a side's
     * product steps are the product's).
     */
    public static List<Node> sent(TestStep step) {
        List<Node> out = new java.util.ArrayList<>();
        sentOf(step, out);
        return out;
    }

    private static void sentOf(TestStep step, List<Node> out) {
        switch (step) {
            case Verdicts v -> {
                if (v.fused() != null) {
                    out.add(v.fused());
                }
                for (Verdict each : v.verdicts()) {
                    if (each.wrapper() != null && (v.fused() == null || each.raises())) {
                        out.add(each.wrapper());
                    }
                    each.base().forEach(side -> sideStatement(side, out));
                    if (each.message() != null) {
                        sideStatement(each.message(), out);
                    }
                    elementMessages(each, out);
                }
            }
            case Branch b -> {
                sideStatement(b.condition(), out);
                b.then().forEach(inner -> sentInBranch(inner, out));
                b.otherwise().forEach(inner -> sentInBranch(inner, out));
            }
            case Run r -> throw new IllegalArgumentException("a product step's statements are the product plan's");
            case FrameRun f -> throw new IllegalArgumentException("a frame run's statement is its check's");
            case Isolated iso -> {
                iso.host().steps().forEach(each -> sentOf(each, out));
                iso.database().steps().forEach(each -> sentOf(each, out));
            }
        }
    }

    /** A branch side's step: its judge statements, a product step's (a Run, a FrameRun) being the product's, which a
     *  branch side holds beside its verdicts (round 55f, 2026-11-15: thrown here, two corpus bodies' judges measured
     *  as refused -- relationalMapper's testRelationalDatabaseMapper, projection::union's testSimpleRelationalUnion). */
    private static void sentInBranch(TestStep step, List<Node> out) {
        if (!(step instanceof Run) && !(step instanceof FrameRun)) {
            sentOf(step, out);
        }
    }

    /** An unrolled host verdict's elements' own caller's messages (item 3's S4 step 3, the user's decision 4): each a
     *  side of the plan, read only where its element fails. */
    private static void elementMessages(Verdict each, List<Node> out) {
        if (each.host() != null && each.host().judgment() instanceof HostJudgment.Unrolled u) {
            for (HostJudgment.Part part : u.parts()) {
                if (part.message() != null) {
                    sideStatement(part.message(), out);
                }
            }
        }
    }

    private static void sideStatement(Side side, List<Node> out) {
        switch (side) {
            case Side.Rows r -> out.add(r.result());
            case Side.KeyedRows k -> out.add(k.keyed());
            case Side.Constant c -> {
            }
            case Side.FusedCell f -> {
            }
            case Side.Printed p -> sideStatement(p.operand(), out);
        }
    }

    private static boolean answering(Node n) {
        return n instanceof TdsResult || n instanceof Keyed || n instanceof ExecutionPlan.Constant;
    }

    /**
     * A run of consecutive ASSERTS as one step (the planner-driver seam program's S1b, 2026-10-30,
     * docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md §3.3: a test body's verdicts as steps the database executes; a
     * test plan's step, run through the runner's callback, never a plan's answer; in the product's plan until the
     * plan-as-data design's step 3, 2026-11-08). Each {@link Verdict} is one assert.
     * {@code fused}: the group's wrapper over its verdicts' wrappers -- the verdict statements as ONE statement
     * answering one row per verdict, the verdict's index in the group first (the lowering's fusion, composed when the
     * plan was made); null where the planner made none, and then each verdict's own wrapper runs. {@code layout}: the
     * database judge's fused statement's columns that hold each verdict's row, in its order (its columns shared by type
     * across the members, item 3's S4, 2026-11-22); null on every other group. The test run sends
     * what the plan's judge asks ({@link Judge}) through the runner's open program; the runner judges nothing: the comparison rules and the messages are the judges' own code, reading the plan's
     * facts (the agreement's pairing among them, {@code agreement}). {@code roots}: the database judge's root loop of the segment this group closes (the plan-as-data
     * design's step 5, 2026-11-08), judged once the group's last verdict is in -- under the agreement judge, the
     * database half's loop of the asserts the group closes; null on every other group. {@code agreements}: under the
     * agreement judge, the pairings of the asserts this group closes (step 6), one per root of {@code roots} in root
     * order (E-5c, the user's ruling O5 of 2026-11-13: a segment's group may carry several asserts) -- or the one
     * assert of a group with no loop (a raising assert's, or one the database judge declines); empty otherwise.
     */
    public record Verdicts(List<Verdict> verdicts, @com.legend.base.Nullable TdsResult fused,
            @com.legend.base.Nullable Savepoint savepoint, @com.legend.base.Nullable RootLoop roots,
            @com.legend.base.Nullable List<List<Integer>> layout)
            implements TestStep {
        public Verdicts {
            verdicts = List.copyOf(verdicts);
            if (verdicts.isEmpty()) {
                throw new IllegalArgumentException("a verdict group holds at least one verdict");
            }
            if (layout != null) {
                // the database judge's fused statement (item 3's S4, 2026-11-22): a row per verdict, its member's
                // number first; each verdict's row the fused columns its layout names, in its own order
                layout = layout.stream().map(List::copyOf).toList();
                if (fused == null || layout.size() != verdicts.size()) {
                    throw new IllegalArgumentException("a fused layout of " + layout.size() + " members for "
                            + verdicts.size() + " verdicts" + (fused == null ? " and no fused statement" : ""));
                }
                if (fused.columns().isEmpty() || !"__m".equals(fused.columns().get(0).name())) {
                    throw new IllegalArgumentException("a fused layout over a statement whose first column is not the"
                            + " member's number (__m)");
                }
                for (List<Integer> member : layout) {
                    for (int c : member) {
                        if (c < 1 || c >= fused.columns().size()) {
                            throw new IllegalArgumentException("a member's row reads fused column " + c + " of "
                                    + fused.columns().size() + " (the first is the member's number)");
                        }
                    }
                }
            }
            if (fused != null && fused.shape() != TdsResult.Shape.RELATION) {
                throw new IllegalArgumentException("a fused verdict statement answers a relation, one row per verdict");
            }
            for (Verdict v : verdicts) {
                for (Side side : v.base()) {
                    // a printed side read from the batch is read where its operand is
                    Side read = side instanceof Side.Printed p ? p.operand() : side;
                    if (read instanceof Side.FusedCell cell) {
                        readsFused(fused, cell, v.name());
                    }
                }
            }
        }

        /** A fused-cell side of verdict {@code name} reads columns of its group's fused statement. */
        private static void readsFused(@com.legend.base.Nullable TdsResult fused, Side.FusedCell cell, String name) {
            if (fused == null) {
                throw new IllegalArgumentException(name + ": a side read from the fused row of a group with no fused"
                        + " statement");
            }
            if (cell.at() + cell.columns().size() > fused.columns().size()) {
                throw new IllegalArgumentException(name + ": a side reads the batch's columns from " + cell.at()
                        + ", past the " + fused.columns().size() + " it answers");
            }
        }

        /** A group with no savepoint: its database's transaction survives a failing statement, the group runs
         *  outside any transaction, or no failure of its statements is one the program survives but the fused
         *  statement's. */
        public Verdicts(List<Verdict> verdicts, @com.legend.base.Nullable TdsResult fused) {
            this(verdicts, fused, null, null, null);
        }

        /** A group that closes no database segment and pairs no assert. */
        public Verdicts(List<Verdict> verdicts, @com.legend.base.Nullable TdsResult fused,
                @com.legend.base.Nullable Savepoint savepoint) {
            this(verdicts, fused, savepoint, null, null);
        }

        /** The same group closing a database segment, judged by {@code r} once its last verdict is in. */
        public Verdicts withRoots(@com.legend.base.Nullable RootLoop r) {
            return new Verdicts(verdicts, fused, savepoint, r, layout);
        }

        /**
         * F11 (the test-is-the-product plan's B12): on a database that ABORTS a transaction on a failing statement,
         * each statement of the group whose failure the program survives, sent inside a transaction, is guarded by a
         * savepoint -- {@code set} before it, {@code rollbackTo} when the database rejects it, {@code release}
         * otherwise: each verdict's host side read (an {@code assertError}'s side, whose error is its verdict's
         * answer; the walker-deletion program, 2026-11-03). The fused statement has none: the split rung that retried
         * it is planning's alone, and a fused statement the database rejects fails the program (P1.2, 2026-11-07).
         * The texts are the dialect's ({@code SqlDialect.failureSavepoint}); the runner sends them only inside a
         * transaction.
         */
        public record Savepoint(String set, String rollbackTo, String release) {
            public Savepoint {
                Objects.requireNonNull(set, "set");
                Objects.requireNonNull(rollbackTo, "rollbackTo");
                Objects.requireNonNull(release, "release");
            }

            /** The three statements, as the test plan holds them: what a session sends
             *  ({@link com.legend.executionplan.PlannedSql}). */
            public com.legend.executionplan.PlannedSql plannedSet() {
                return com.legend.executionplan.PlannedSql.fromPlan(set);
            }

            public com.legend.executionplan.PlannedSql plannedRollbackTo() {
                return com.legend.executionplan.PlannedSql.fromPlan(rollbackTo);
            }

            public com.legend.executionplan.PlannedSql plannedRelease() {
                return com.legend.executionplan.PlannedSql.fromPlan(release);
            }
        }
    }

    // (JudgingRules: deleted 2026-11-18, train 17, the orchestrator's ruling -- a Float's tolerance and a Decimal's
    // scale are the two-form kinds' now, the style's VerdictNumbers and the run hook's HostForms; census C1's "the
    // judging rules are data" (2026-11-17) is superseded by them, and the plan carries no rules)

    /**
     * One assert of a {@link Verdicts} group, as data: {@code name}, the label the test listener reports under;
     * {@code arm}, the assert function's name as the program spells it ({@code assertEquals},
     * {@code assertSameElements}, ...), which comparison the judges apply -- the judges' own vocabulary, never read by
     * the runner (the assert's polarity is no longer here: the database judge's row answers holds and message itself
     * and the host judgment record carries its own, the test-is-the-product plan's M8b); {@code base}, the sides
     * in the assert's order, each a statement with its column facts (what the HOST judge runs) or a typed constant
     * the program wrote; {@code wrapper}, the verdict statement the planner composed around the base for the
     * DATABASE judge -- the canonical spelling of the cells and the comparison, answering one row of the verdict
     * schema (the verdict, the expected and actual texts, an unjudged reason, a leniency flag) -- null where the
     * database judge cannot express the arm, and then the database judges nothing here (the row the sink receives is
     * null); {@code message}, the caller's failure message where it READS (a let, a query: upstream's
     * {@code assert(condition, | message)}), a side the runner never reads on its own: the judge asks for it, through
     * the runner's reader (the run's open program), only where the verdict fails -- upstream evaluates the
     * message only there, so a message that would raise where the assert holds raises nothing (the assert bar,
     * 2026-11-04); null where the message is the judge's own. {@code raises}: an assertError's verdict (the user's
     * ruling S135, 2026-11-05: the host catches, the database judges) -- the runner reads {@code base}, the asserted
     * function's sides, under the group's savepoint and binds what reading them RAISED (its message, line and column,
     * each absent where it raised nothing or carried no position) to the parameters {@link #RAISED_MESSAGE},
     * {@link #RAISED_LINE} and {@link #RAISED_COLUMN} before it runs the wrapper, the verdict statement comparing them.
     * {@code inner}: where the asserted function IS one assert the database judge reads as a typed row (item 3's S4,
     * 2026-11-21), that row's report -- the base is its row, and where its verdict fails, its failure, recorded from the
     * row's values, is what the function raised; null otherwise.
     */
    public record Verdict(int id, String name, String arm, List<Side> base,
            @com.legend.base.Nullable Node wrapper, @com.legend.base.Nullable Side message, boolean raises,
            @com.legend.base.Nullable Host host, RootLoop.@com.legend.base.Nullable Report inner) {
        /** The parameter a raising verdict's statement reads the message its base raised from (absent: none). */
        public static final String RAISED_MESSAGE = "__raised_message";
        /** The parameter a raising verdict's statement reads the raise's line from (absent: none or no position). */
        public static final String RAISED_LINE = "__raised_line";
        /** The parameter a raising verdict's statement reads the raise's column from (absent: none or no position). */
        public static final String RAISED_COLUMN = "__raised_column";

        public Verdict {
            // the verdict's id, unique in its plan (the plan-as-data design's step 0, 2026-11-08): every reference to
            // a verdict -- the runner's row for it, its rules, its batch member, its agreement pair -- is by id, never
            // by the Java object, so a plan read back from its JSON names the same verdicts
            if (id < 1) {
                throw new IllegalArgumentException("a verdict's id is a positive number, unique in its plan: " + id);
            }
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(arm, "arm");
            if (arm.isEmpty()) {
                throw new IllegalArgumentException("a verdict names its arm");
            }
            base = List.copyOf(base);
            // a wrapper answers the verdict's one row: a typed relation, or a keyed one where it reads a raw grid's
            // column names or cells (the planner-driver seam program's S3c, 2026-10-30)
            if (wrapper != null && !(wrapper instanceof TdsResult t && t.shape() == TdsResult.Shape.RELATION)
                    && !(wrapper instanceof Keyed)) {
                throw new IllegalArgumentException("a verdict's wrapper answers a relation: the verdict's one row");
            }
            if (raises && (wrapper == null || message != null)) {
                throw new IllegalArgumentException("a raising verdict's statement compares what its base raised: it"
                        + " has one, and its message is the statement's");
            }
            if (inner != null && (!raises || base.size() != 1)) {
                throw new IllegalArgumentException("an inner assert's typed row is a raising verdict's one base side");
            }
        }

        /** A verdict with its host facts and no inner typed row. */
        public Verdict(int id, String name, String arm, List<Side> base, @com.legend.base.Nullable Node wrapper,
                @com.legend.base.Nullable Side message, boolean raises, @com.legend.base.Nullable Host host) {
            this(id, name, arm, base, wrapper, message, raises, host, null);
        }

        /** A verdict that reads its base as any assert does. */
        public Verdict(int id, String name, String arm, List<Side> base, @com.legend.base.Nullable Node wrapper,
                @com.legend.base.Nullable Side message) {
            this(id, name, arm, base, wrapper, message, false, null);
        }

        /** A verdict that reads its base as any assert does, or a raising one ({@code raises}); no host facts. */
        public Verdict(int id, String name, String arm, List<Side> base, @com.legend.base.Nullable Node wrapper,
                @com.legend.base.Nullable Side message, boolean raises) {
            this(id, name, arm, base, wrapper, message, raises, null);
        }

        /** This verdict judged by the HOST judge with {@code h}'s facts. */
        public Verdict withHost(@com.legend.base.Nullable Host h) {
            return new Verdict(id, name, arm, base, wrapper, message, raises, h, inner);
        }

        /** This raising verdict's base an inner assert's typed row, recorded by {@code report} where it fails. */
        public Verdict withInner(RootLoop.Report report) {
            return new Verdict(id, name, arm, base, wrapper, message, raises, host, report);
        }

        /** A verdict whose failure message is its judge's own (the family's, or one the plan spelled). */
        public Verdict(int id, String name, String arm, List<Side> base, @com.legend.base.Nullable Node wrapper) {
            this(id, name, arm, base, wrapper, null);
        }
    }

    /**
     * WHAT THE HOST JUDGE JUDGES A VERDICT BY (the plan-as-data design's step 4, 2026-11-08: 2.2 and 2.3, beside the
     * plan until then): the assert's facts (its listener name, family, polarity, a failure before its arm), its
     * judgment -- one of the closed list of comparisons, as data -- and how each side the step reads is shaped once read
     * (the base's sides, then a caller's message where the verdict carries one). Null on a verdict the database judge
     * alone judges.
     */
    public record Host(Assertion assertion, HostJudgment judgment, List<SideShape> shapes) {
        public Host {
            Objects.requireNonNull(assertion, "assertion");
            Objects.requireNonNull(judgment, "judgment");
            shapes = List.copyOf(shapes);
        }
    }

    /** A side of an assert: a result the database answers (typed rows, or a keyed result's), or a constant the
     *  program wrote. */
    public sealed interface Side permits Side.Rows, Side.KeyedRows, Side.Constant, Side.FusedCell, Side.Printed {

        /** A statement with its column facts, run as any typed result is. */
        record Rows(TdsResult result) implements Side {
            public Rows {
                Objects.requireNonNull(result, "result");
            }
        }

        /** A keyed result (a dynamic pivot's), its keys read first. */
        record KeyedRows(Keyed keyed) implements Side {
            public KeyedRows {
                Objects.requireNonNull(keyed, "keyed");
            }
        }

        /**
         * A side a compatibility door took a print off (AGENTS.md, "the print rule"; the edition program's step 8,
         * part A, 2026-11-30): {@code operand} is read as any side is (its own statement, or its group's batch row,
         * a {@link FusedCell}), and the run's edge prints its typed rows by
         * {@code print}, the edge's own typed record, which nothing between the door and the edge's printer reads.
         * {@code answers} is what the print answers, the side's shape planned as that value; {@code oneValue}: the
         * print is of one value, so an operand that holds none leaves the side empty where one value is declared.
         * Every other side carries nothing of a print (until 2026-11-30 every side's shape carried an empty one, and
         * the print was the edge's text note).
         */
        record Printed(Side operand, Answers answers, boolean oneValue, Extension print) implements Side {
            public Printed {
                Objects.requireNonNull(operand, "operand");
                Objects.requireNonNull(answers, "answers");
                Objects.requireNonNull(print, "print");
                if (operand instanceof Printed || operand instanceof Constant) {
                    throw new IllegalArgumentException("a printed side's operand is read from the database: "
                            + operand.getClass().getSimpleName());
                }
            }

            /** What a printed side answers: the text, the text's lines or pieces, or the Integer or Boolean the
             *  string functions after the print answer. */
            public enum Answers { TEXT, LINES, INTEGER, BOOLEAN }

            /** The one column the side answers, named {@code value}: of the type the print answers -- a String for a
             *  text or its lines, an Integer or a Boolean where the string functions after the print end in one --
             *  one value, or the lines, any number. What the print answers is mapped to a type here alone: the side's
             *  shape is planned from it ({@code testplan.JudgePlans.shapeOf}) and the run hands the judge the print
             *  under it ({@code testexec.TestRunner}); until the burn-down list of step 8's G8 each wrote the mapping
             *  itself. */
            public Column value() {
                boolean lines = answers == Answers.LINES;
                String type = switch (answers) {
                    case TEXT, LINES -> "String";
                    case INTEGER -> "Integer";
                    case BOOLEAN -> "Boolean";
                };
                return new Column("value", type,
                        new ExecutionPlan.Multiplicity(lines ? 0 : 1, lines ? null : Integer.valueOf(1)), null, null,
                        null);
            }
        }

        /**
         * A side read from its group's batch (the host plan's own batch, the orchestrator's (1), 2026-11-17: an
         * assert's sides read by one statement, no verdict in it; per assert, never across asserts): {@code index},
         * the side's place in the batch, its rows the batch's rows of that index in their order; {@code columns}, the side's own columns with
         * their names and type facts, read from the batch's columns at {@code at} on, in order. Nothing is sent for
         * it; its group's batch is read once, and the cells decode by these columns' facts as the side's own
         * statement's would. Only in a group with a batch that answers those columns ({@link Verdicts}' invariant).
         */
        record FusedCell(int index, int at, List<Column> columns) implements Side {
            public FusedCell {
                if (index < 0 || at < 0) {
                    throw new IllegalArgumentException("a batched side's index is its place in the batch, its columns"
                            + " a place among the batch's");
                }
                columns = List.copyOf(columns);
                if (columns.isEmpty()) {
                    throw new IllegalArgumentException("a fused-cell side reads at least one column");
                }
            }
        }
        /**
         * A constant the program wrote (a literal side: {@code assertEquals(3, ...)}'s 3): its columns with their
         * type facts, and its rows as TEXT cells, each cell the literal's spelling as the program wrote it (null an
         * absent value); nothing is sent for it, the sink reads the cells by the columns' facts. The program's own
         * text, never a value the runner computed. {@code folded} (the seam program's S2f, the user's ruling of
         * 2026-10-30: "it's okay to join CONSTANT strings only"): the cells are the COMPILER's join of the program's
         * constant tokens ({@code 'a' + 'b'}, {@code joinStrings}, {@code replace} over literals, nothing else:
         * {@code compiler.spec.typed.Literals}, its admitted set pinned), not the tokens verbatim; a reader of the plan
         * knows which. Since item 3's S7 (2026-11-23; the user's Q-D, superseding the 2026-10-30 ruling for compared
         * sides) only a ruled carve-out's side is joined -- a caller's message, the compatibility edge's text verdicts
         * until B3 ({@code testplan.HostSides.Fold}); a compared side holds the program's tokens, or is planned.
         */
        record Constant(List<Column> columns, List<List<String>> cells, boolean folded) implements Side {
            public Constant {
                columns = List.copyOf(columns);
                if (columns.isEmpty()) {
                    throw new IllegalArgumentException("a constant side has at least one column");
                }
                List<List<String>> copied = new java.util.ArrayList<>(cells.size());
                for (List<String> row : cells) {
                    if (row.size() != columns.size()) {
                        throw new IllegalArgumentException("a constant side's row of " + row.size() + " cells under "
                                + columns.size() + " columns");
                    }
                    // a cell may be null (an absent value), which List.of refuses
                    copied.add(java.util.Collections.unmodifiableList(new java.util.ArrayList<>(row)));
                }
                cells = java.util.Collections.unmodifiableList(copied);
            }
        }
    }

    /**
     * A BRANCH of a program (the asserts-as-plan-nodes program, step 4, 2026-11-04; docs/ASSERT_NODES_PLAN_2026_11_04.md:
     * the user's word, "we own the 'new' lite plan so we should do whatever we think is the cleanest way to represent
     * in our plan"): a test body's {@code if(condition, |then, |else)} whose sides hold asserts. The runner reads
     * {@code condition} -- one Boolean, a statement's one row or a constant the program wrote -- and runs the steps of
     * the side it names, and only those: the side not taken is never sent, as upstream never evaluates it. A side's
     * steps are verdict groups and branches (the asserts a side holds, as their judge planned them), possibly none (a
     * side that asserts nothing). A test plan's step, run through the runner's callback, never a plan's answer; a
     * product query's {@code if} stays the database's {@code CASE}.
     */
    public record Branch(Side condition, List<TestStep> then, List<TestStep> otherwise) implements TestStep {
        public Branch {
            Objects.requireNonNull(condition, "condition");
            then = List.copyOf(then);
            otherwise = List.copyOf(otherwise);
            for (TestStep step : then) {
                sideStep(step);
            }
            for (TestStep step : otherwise) {
                sideStep(step);
            }
        }

        private static void sideStep(TestStep step) {
            if (!(step instanceof Verdicts) && !(step instanceof Branch)) {
                throw new IllegalArgumentException("a branch's side holds verdict groups and branches, not "
                        + step.getClass().getSimpleName());
            }
        }
    }

}
