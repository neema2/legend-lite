// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.exec.PlanRunner;
import com.legend.exec.PlanSessions;
import com.legend.exec.ProgramRunner;
import com.legend.exec.StatementOrigin;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A TEST PLAN RUN (docs/PLAN_AS_DATA_2026_11_07.md 2.8, the design's step 3, 2026-11-08): the test's half of the one
 * walker. The plan is lowered to the runner's {@link ProgramRunner.Program} -- each product step a node, a frame run a
 * node under LET, each verdict group and branch a callback declaring every statement it may read -- and at each
 * callback this reads the step's statements through the open program as its judge asks, and hands the rows to the
 * judges ({@link Judges}). The runner judges nothing and knows no verdict; this decides nothing either: the judges do.
 * In the driver until the design's step 10 makes it {@code testexec}.
 */
final class TestRun {

    private TestRun() {
    }

    /** Where a verdict step's rows go: the judges, as the plan's judge asks. */
    interface Judges {

        // (verdict, the DATABASE judge's verdict row, and rejected, its rejection: deleted with the verdict rows, the
        // assert-as-product spike, 2026-12-07 -- every verdict's sides are read and handed to its judgment, the
        // database judge's the product's answer to the assert's condition)

        /** A verdict's sides for {@code verdict}: each base side's typed rows in the base's order. */
        void sides(TestPlan.Verdict verdict, List<Rows> sides) throws IOException;

        /** The HOST judge's sides for {@code verdict} could not be read ({@code failure}): judged as rows are. */
        void sidesFailed(TestPlan.Verdict verdict, RuntimeException failure);

        /** The program's reader, from its first verdict step on (null once the program has ended): a verdict's
         *  message read on demand, where the verdict fails. */
        void reader(@Nullable SideReader reader);
    }

    /** {@code plan} run: its steps in order on the program's session, its verdict steps judged by {@code judges}, its
     *  answer and its steps' doings to {@code sink}. (The origin a verdict step read an engine-text assert's text
     *  under, a function of the step's place: deleted with the door's census labels, the one-seam program's build 1
     *  and its audit, 2026-12-04.) */
    static void run(TestPlan plan, Map<String, ?> values, PlanSessions.Source sessions,
            com.legend.executionplan.DataStores stores, Judges judges, ProgramRunner.ProgramSink sink,
            java.util.UUID execution) throws IOException {
        Handler handler = new Handler(plan, judges);
        try {
            ProgramRunner.run(program(plan), values, sessions, stores, handler, sink, execution);
        } finally {
            judges.reader(null);
        }
    }

    /** The test runner's statement labels (exec's census, opened by step 9's S8, 2026-11-30): the body's own statement
     *  (an effect step's script, the database judge's fused verdict statement) and a frame let's eager run. A side the
     *  host judge reads is labelled by name in its plan ({@code SIDE}), as the referee's are. (The database judge's
     *  verdict statements under BODY: deleted with them, the assert-as-product spike, 2026-12-07.) */
    static final StatementOrigin BODY = StatementOrigin.named("BODY");
    static final StatementOrigin LET = StatementOrigin.named("LET");

    /** {@code plan} as the runner's program: a product step a node, a frame let's eager run a node under LET (M9),
     *  a verdict group or a branch a callback at its place, declaring its statements. */
    static ProgramRunner.Program program(TestPlan plan) {
        List<ProgramRunner.Step> steps = new ArrayList<>(plan.steps().size());
        for (int i = 0; i < plan.steps().size(); i++) {
            steps.add(switch (plan.steps().get(i)) {
                // an effect step is the body's statement, under the mark of the run (a fixture's seeding stands)
                case TestPlan.Run r -> new ProgramRunner.Node(r.node(),
                        r.node() instanceof ExecutionPlan.Effect ? BODY : null);
                case TestPlan.FrameRun f -> new ProgramRunner.Node(f.check(), LET);
                case TestPlan.Verdicts v -> new ProgramRunner.Callback(i, TestPlan.statements(v), null);
                case TestPlan.Branch b -> new ProgramRunner.Callback(i, TestPlan.statements(b), null);
                case TestPlan.Isolated p -> throw new IllegalStateException("an isolated pair is run at the top, as two plans");
            });
        }
        return new ProgramRunner.Program(plan.parameters(), steps);
    }

    /** The callbacks: each verdict step at its place. */
    private static final class Handler implements ProgramRunner.Callbacks {
        private final TestPlan plan;
        private final Judges judges;
        private boolean reading;

        Handler(TestPlan plan, Judges judges) {
            this.plan = plan;
            this.judges = judges;
        }

        @Override
        public void step(int id, ProgramRunner.OpenProgram open) throws IOException {
            if (!reading) {
                // the program's reader, handed once: the open program is the same at every callback
                reading = true;
                judges.reader(side -> sideRows(side, open));
            }
            switch (plan.steps().get(id)) {
                case TestPlan.Verdicts v -> verdicts(v, open);
                case TestPlan.Branch b -> branch(b, open);
                case TestPlan.Run r -> throw new IllegalStateException("a callback at a product step");
                case TestPlan.FrameRun f -> throw new IllegalStateException("a callback at a frame run");
                case TestPlan.Isolated p -> throw new IllegalStateException("an isolated pair is run at the top, as two plans");
            }
        }

        /** A branch: its condition read -- a statement of the body, as a value statement is (a mark in force stands)
         *  -- then the steps of the side it names, and only those: the side not taken is never sent. */
        private void branch(TestPlan.Branch b, ProgramRunner.OpenProgram open) throws IOException {
            // a constant condition read back by its column's declared type, through the one decode of a constant
            // (J10, 2026-11-12); a statement's by its column's, as every typed row is
            Rows condition = b.condition() instanceof TestPlan.Side.Constant c
                    ? new Rows(c.columns(), PlanRunner.constantRows(c.columns(), c.cells()))
                    : Rows.read(open, statement(b.condition()), StatementOrigin.STATEMENT, Map.of());
            for (TestPlan.TestStep inner : taken(condition) ? b.then() : b.otherwise()) {
                switch (inner) {
                    case TestPlan.Verdicts v -> verdicts(v, open);
                    case TestPlan.Branch ib -> branch(ib, open);
                    case TestPlan.Run r -> throw new IllegalStateException("a branch's side holds verdict groups and"
                            + " branches");
                    case TestPlan.FrameRun f -> throw new IllegalStateException("a branch's side holds verdict groups"
                            + " and branches");
                    case TestPlan.Isolated p -> throw new IllegalStateException("an isolated pair is run at the top, as two plans");
                }
            }
        }

        /** A verdict group: each verdict's sides read and handed to the judges in the group's order, its judgment
         *  the plan's (the host's comparison, or the database judge's reading of the product's answer: the
         *  assert-as-product spike, 2026-12-07, which deleted the database judge's verdict rows). */
        private void verdicts(TestPlan.Verdicts group, ProgramRunner.OpenProgram open) throws IOException {
            // F11 for the reads: inside the program's transaction a side whose failure the program may survive (an
            // assertError's) is read under the group's savepoint, so the transaction stays live for the steps after it
            ProgramRunner.Savepoint guard = guard(group, open);
            for (int at = 0; at < group.verdicts().size(); at++) {
                TestPlan.Verdict each = group.verdicts().get(at);
                // the read's own failure is the verdict's (its sides could not be read); a savepoint statement's is
                // the program's
                List<Rows> sides = open.guarded(guard, () -> hostSides(each, open), e -> {
                    judges.sidesFailed(each, e instanceof IOException io ? new UncheckedIOException(io)
                            : (RuntimeException) e);
                    return null;
                });
                if (sides != null) {
                    judges.sides(each, sides);
                }
            }
        }

        // (raisingVerdict, an assertError's verdict the database judge compared with a statement of its own over what
        // the base raised: deleted with the verdict rows, the assert-as-product spike, 2026-12-07 -- an assertError's
        // base is read as any side is, its error handed to its judgment, AssertErrorRuns)
    }

    /** {@code group}'s savepoint where the program's session is inside a transaction; else none. */
    private static ProgramRunner.@Nullable Savepoint guard(TestPlan.Verdicts group, ProgramRunner.OpenProgram open) {
        TestPlan.Verdicts.Savepoint sp = group.savepoint();
        return sp != null && open.insideATransaction()
                ? new ProgramRunner.Savepoint(sp.plannedSet(), sp.plannedRollbackTo(), sp.plannedRelease()) : null;
    }

    /** {@code each}'s base sides read for the host judge, in the base's order: a batched side from its group's
     *  {@code batch}, every other side its own statement. */
    private static List<Rows> hostSides(TestPlan.Verdict each, ProgramRunner.OpenProgram open) throws IOException {
        List<Rows> sides = new ArrayList<>(each.base().size());
        // a one-row read the verdict's sides share is sent once (the split design, the assert-as-product spike)
        java.util.Map<ExecutionPlan.TdsResult, Rows> shared = new java.util.HashMap<>();
        for (TestPlan.Side side : each.base()) {
            if (side instanceof TestPlan.Side.Cell c) {
                Rows row = shared.get(c.row());
                if (row == null) {
                    row = Rows.read(open, c.row(), null, Map.of());
                    shared.put(c.row(), row);
                }
                sides.add(cell(row, c));
            } else {
                sides.add(sideRows(side, open));
            }
        }
        return sides;
    }

    /** Column {@code c.column()} of a one-row read as the side's own read answers it: one row a value, a list cell's
     *  elements each a row, no value no row. */
    private static Rows cell(Rows row, TestPlan.Side.Cell c) {
        if (row.rows().size() != 1) {
            throw new IllegalStateException("a one-row read answered " + row.rows().size() + " rows");
        }
        Object v = row.rows().get(0).get(c.column());
        List<List<Object>> rows = new ArrayList<>();
        if (v instanceof java.util.Collection<?> l) {
            for (Object e : l) {
                rows.add(java.util.Collections.singletonList(e));
            }
        } else if (v != null) {
            rows.add(java.util.Collections.singletonList(v));
        }
        return new Rows(List.of(c.shaped()), rows);
    }

    /** A side's typed rows: a statement's or a keyed result's read through the open program, a constant's its TEXT
     *  cells as the program wrote them. */
    private static Rows sideRows(TestPlan.Side side, ProgramRunner.OpenProgram open) throws IOException {
        // a printed side's rows are its operand's: the run's edge prints them where the judge is handed them
        // (TestRunner.printed)
        return side instanceof TestPlan.Side.Constant c ? constantRows(c)
                : side instanceof TestPlan.Side.Printed p ? sideRows(p.operand(), open)
                : Rows.read(open, statement(side), null, Map.of());
    }

    /** The statement a side that sends one reads. */
    private static ExecutionPlan.Node statement(TestPlan.Side side) {
        return switch (side) {
            case TestPlan.Side.Rows r -> r.result();
            case TestPlan.Side.Cell c -> c.row();
            case TestPlan.Side.KeyedRows k -> k.keyed();
            case TestPlan.Side.Constant c -> throw new IllegalStateException("a constant side sends no statement");
            case TestPlan.Side.Printed p -> statement(p.operand());
        };
    }

    /** Which side of a branch runs: its condition's one Boolean, as the database answered it or the program wrote it
     *  (a constant's TEXT cell, its Pure spelling). An absent or many-valued condition is refused by name: Pure's
     *  {@code if} takes a {@code Boolean[1]}. */
    static boolean taken(Rows condition) {
        if (condition.rows().size() != 1 || condition.rows().get(0).size() != 1) {
            throw new IllegalStateException("a branch's condition answered " + condition.rows().size() + " rows: an"
                    + " if's condition is one Boolean");
        }
        Object cell = condition.rows().get(0).get(0);
        // the cell as its column's decode read it: a Boolean (the C final audit's J10, 2026-11-12: until then a text
        // "true" or "false" was parsed here -- a kind decided from text; a database that answers a Boolean as text is
        // its decode's to read, never this method's)
        return switch (cell) {
            case Boolean v -> v;
            case null -> throw new IllegalStateException("a branch's condition answered no value: an if's condition"
                    + " is one Boolean");
            default -> throw new IllegalStateException("a branch's condition answered a "
                    + cell.getClass().getSimpleName() + " (" + cell + "): an if's condition is one Boolean");
        };
    }

    /** A constant side's rows: its columns and its TEXT cells as the program wrote them. */
    static Rows constantRows(TestPlan.Side.Constant c) {
        List<List<Object>> rows = new ArrayList<>(c.cells().size());
        for (List<String> row : c.cells()) {
            rows.add(new ArrayList<Object>(row));
        }
        return new Rows(c.columns(), rows);
    }
}
