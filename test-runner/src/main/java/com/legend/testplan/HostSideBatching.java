// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;
import com.legend.sql.SqlQuery;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE HOST PLAN'S OWN SIDE BATCHES (the orchestrator's (1), ruled 2026-11-17): isolated BOTH sent each host assert's
 * sides as statements of their own, and the host's round trips were most of its cost (DuckDB channel B essential 2275
 * round trips against the fused agreement's 892). Each plain host assert -- one verdict, no savepoint, no raise, no
 * error for an answer -- has its sides read by ONE statement, the {@link HostSideBatch} of them, its step carrying the
 * verdict, each batched side a fused cell: its rows the batch's rows of its index. No verdict in it: the host judges
 * the cells as it judges a side's own rows. PER ASSERT, never across asserts (the orchestrator's ruling of 2026-11-17):
 * a raise in the statement is that assert's, and every assert before it was decided by an earlier statement, so a
 * failure names the assert upstream names. The split rung is at planning: a batch longer than the database takes, or
 * one the dialect refuses to write, leaves the assert's sides as they were (nothing retried at run, G7).
 */
final class HostSideBatching {

    /** The one-road spike's switch (part 3): no side batched. */
    private static final boolean UNFUSED = true;

    private HostSideBatching() {
    }

    /** The steps by statement: each batched run's merged step at its last statement and nothing at the others; every
     *  other statement absent (its own step stands). */
    static Map<Integer, List<TestPlan.TestStep>> steps(Map<Integer, HostAsserts.Planned> byStatement,
            BodyDriver.ExecEnv env) {
        Map<Integer, List<TestPlan.TestStep>> out = new LinkedHashMap<>();
        if (UNFUSED) {
            // 7.8 (the one-road spike, part 3, 2026-12-07): each side its own statement, as the product plans one
            // statement an expression
            return out;
        }
        for (Map.Entry<Integer, HostAsserts.Planned> e : byStatement.entrySet()) {
            if (plain(e.getValue())) {
                close(List.of(e.getKey()), byStatement, env, out);
            }
        }
        return out;
    }

    /** A plain host assert: one verdict, judged by the host, no savepoint, no raise -- and no judgment whose answer is
     *  an error (an assertError's side's raise is its answer, on a database with no savepoint as on one with, so it is
     *  read alone; a planned raise reads no side). */
    private static boolean plain(HostAsserts.Planned p) {
        TestPlan.Verdicts step = p.step();
        if (step == null) {
            // a verdict whose sides are statements of the body's program (piece 2's spike): read where it stands
            return false;
        }
        TestPlan.@Nullable Host host = p.verdict().host();
        return step.verdicts().size() == 1 && step.savepoint() == null && step.fused() == null
                && !p.verdict().raises() && host != null && p.verdict().wrapper() == null
                && p.assertion().beforeTheArm() == null
                && !(host.judgment() instanceof com.legend.testexecutionplan.HostJudgment.AssertError)
                && !(host.judgment() instanceof com.legend.testexecutionplan.HostJudgment.Raise);
    }

    private static void close(List<Integer> run, Map<Integer, HostAsserts.Planned> byStatement,
            BodyDriver.ExecEnv env, Map<Integer, List<TestPlan.TestStep>> out) {
        if (run.isEmpty()) {
            return;
        }
        List<HostAsserts.Planned> planned = new ArrayList<>(run.size());
        for (int statement : run) {
            planned.add(java.util.Objects.requireNonNull(byStatement.get(statement)));
        }
        List<HostSideBatch.BatchSide> sides = new ArrayList<>();
        List<com.legend.compiler.element.type.Type.RelationType.Column> schema = new ArrayList<>();
        var one = new com.legend.compiler.element.type.Multiplicity.Bounded(1, 1);
        schema.add(new com.legend.compiler.element.type.Type.RelationType.Column(HostSideBatch.INDEX,
                com.legend.compiler.element.type.Type.Primitive.INTEGER, one));
        schema.add(new com.legend.compiler.element.type.Type.RelationType.Column(HostSideBatch.ORDER,
                com.legend.compiler.element.type.Type.Primitive.INTEGER, one));
        List<Map<Integer, Fused>> cells = new ArrayList<>(run.size());
        for (HostAsserts.Planned p : planned) {
            cells.add(columns(p, env, sides, schema));
        }
        // the batch's cells decode by their sides' own planned columns (a UNION ALL's column takes the type its
        // branches share -- H2 read a literal grid's Integer as its VARCHAR slot's text, 2026-11-17)
        List<ExecutionPlan.Column> own = new ArrayList<>();
        // in the batch's order: each cell was made as its side was added, so in order of its index
        cells.forEach(m -> m.values().forEach(c -> own.addAll(c.cell().columns())));
        if (sides.size() < 2) {
            return;
        }
        SqlQuery batch = HostSideBatch.batch(sides);
        int chars;
        try {
            chars = JudgePlans.runner(env).chars(batch);
        } catch (com.legend.sql.DialectCapability refused) {
            // the split rung at planning: a batch the dialect cannot write (H2 writes no STRUCT slot) leaves each side
            // its own statement
            return;
        }
        if (chars > JudgePlans.runner(env).fusedBudget()) {
            if (run.size() == 1) {
                return;
            }
            // longer than the database takes in one statement: the run in two halves, each batched on its own
            int half = run.size() / 2;
            close(new ArrayList<>(run.subList(0, half)), byStatement, env, out);
            close(new ArrayList<>(run.subList(half, run.size())), byStatement, env, out);
            return;
        }
        ExecutionPlan.TdsResult statement;
        try {
            if (!(JudgePlans.rowsPlan(JudgePlans.withFrames(batch, env),
                    new com.legend.compiler.element.type.Type.RelationType(schema), env)
                    instanceof ExecutionPlan.TdsResult t)) {
                return;
            }
            List<ExecutionPlan.Column> columns = new ArrayList<>(t.columns().subList(0, 2));
            if (own.size() + 2 != t.columns().size()) {
                throw new IllegalStateException("a host batch's columns are its index, its order and its sides'");
            }
            for (int c = 0; c < own.size(); c++) {
                ExecutionPlan.Column col = own.get(c);
                columns.add(new ExecutionPlan.Column(t.columns().get(c + 2).name(), col.type(), col.multiplicity(),
                        col.slot(), col.store(), col.precision(), col.decimal()));
            }
            statement = new ExecutionPlan.TdsResult(t.shape(), columns, t.sql());
        } catch (com.legend.sql.DialectCapability refused) {
            // the split rung at planning: a batch the dialect cannot write leaves each side its own statement
            return;
        }
        List<TestPlan.Verdict> verdicts = new ArrayList<>(run.size());
        for (int i = 0; i < run.size(); i++) {
            TestPlan.Verdict v = planned.get(i).verdict();
            List<TestPlan.Side> base = new ArrayList<>(v.base());
            cells.get(i).forEach((k, f) -> base.set(k, f.side()));
            verdicts.add(new TestPlan.Verdict(v.id(), v.name(), v.arm(), base, v.wrapper(), v.message(), v.raises(),
                    v.host()));
        }
        for (int i = 0; i < run.size() - 1; i++) {
            out.put(run.get(i), List.of());
        }
        out.put(run.get(run.size() - 1), List.of(new TestPlan.Verdicts(verdicts, statement, null)));
    }

    /** A batched side: the cell it is read from, and the side the base holds in its place -- the cell, or a printed side
     *  whose operand is the cell. */
    private record Fused(TestPlan.Side.FusedCell cell, TestPlan.Side side) {
    }

    /** Assert {@code p}'s sides that can be batched, each added to {@code sides} (its columns named by its place there,
     *  their types to {@code schema}), as its fused cells by the side's place in the base; the rest keep their own
     *  statements. A side a compatibility door took a print off is batched as its operand is, and stays printed: its
     *  operand read from the batch (until the print's typed carrier, 2026-11-30, it was; the final audit of part A,
     *  finding 3, found the carrier had left an assert's printed sides a statement each). */
    private static Map<Integer, Fused> columns(HostAsserts.Planned p, BodyDriver.ExecEnv env,
            List<HostSideBatch.BatchSide> sides,
            List<com.legend.compiler.element.type.Type.RelationType.Column> schema) {
        List<TestPlan.Side> base = p.verdict().base();
        List<JudgePlans.PlannedSide> planned = p.sides().sides();
        Map<Integer, Fused> own = new LinkedHashMap<>();
        for (int k = 0; k < base.size() && k < planned.size(); k++) {
            JudgePlans.PlannedSide side = planned.get(k);
            BodyDriver.@Nullable WrappedSide w = side.wrapped();
            TestPlan.Side.@Nullable Printed printed = side.side() instanceof TestPlan.Side.Printed pr ? pr : null;
            TestPlan.Side read = printed == null ? side.side() : printed.operand();
            if (side.side() != base.get(k) || w == null || !(read instanceof TestPlan.Side.Rows rows)
                    || !w.storeFree() && !w.target().equals(env.target())) {
                continue;
            }
            List<com.legend.compiler.element.type.Type.RelationType.Column> typed = switch (side.kind()) {
                case VALUES -> com.legend.lowering.TypedRows.schema(w.shapeInfo()).columns();
                case TABULAR -> side.schema() == null ? null : side.schema().columns();
                default -> null;
            };
            List<ExecutionPlan.Column> columns = rows.result().columns();
            if (typed == null || columns.isEmpty() || typed.size() != columns.size()
                    || columns.stream().anyMatch(c -> c.slot() == null)) {
                continue;
            }
            // the side's statement as it is planned on its own, the body's frames attached to the batch instead
            SqlQuery statement = VerdictSql.inBranchOrder(w.plan());
            List<com.legend.sql.OutputCol> outputs = statement.outputs();
            if (outputs.size() != columns.size()) {
                continue;
            }
            int at = sides.size();
            List<String> names = new ArrayList<>(columns.size());
            boolean byName = true;
            for (int c = 0; c < columns.size(); c++) {
                byName &= outputs.get(c).name().equals(columns.get(c).name());
                names.add("__h" + at + "_" + c);
            }
            HostSideBatch.BatchSide batched = !byName ? null
                    : HostSideBatch.side(statement, "__h" + at + "_", names, w.storeFree());
            if (batched == null) {
                continue;
            }
            int place = schema.size();
            for (int c = 0; c < columns.size(); c++) {
                schema.add(new com.legend.compiler.element.type.Type.RelationType.Column(names.get(c),
                        typed.get(c).type(), new com.legend.compiler.element.type.Multiplicity.Bounded(0, 1)));
            }
            sides.add(batched);
            TestPlan.Side.FusedCell cell = new TestPlan.Side.FusedCell(at, place, columns);
            own.put(k, new Fused(cell, printed == null ? cell
                    : new TestPlan.Side.Printed(cell, printed.answers(), printed.oneValue(), printed.print())));
        }
        return own;
    }
}
