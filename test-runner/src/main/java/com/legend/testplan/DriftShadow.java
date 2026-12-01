// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.DriftLog;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * THROWAWAY MEASUREMENT PROBE (the drift probe, 2026-12-01; never landed). Off unless {@code LL_DRIFT} is set. For each
 * side an assert's judge plans (at a statement-root assert of the body, never inside a branch), the same expression is
 * planned the PRODUCT's way -- {@code typed.withBody(readLets ++ [arg]).executionPlan(runtime, features, style)} -- and
 * a verdict group of its own, named {@code __drift...}, is placed at the assert's statement, its base the lane's side and
 * the product's. The runner reads both on the body's open session and logs; it judges nothing
 * ({@code testexec.DriftRun}).
 */
final class DriftShadow {

    private DriftShadow() {
    }

    static final boolean ON = DriftLog.ON;
    /** The name every drift group's one verdict starts with; its fields are separated by {@link #SEP}. */
    static final String PREFIX = "__drift¦";
    static final String SEP = "¦";


    private static final class Ctx {
        final @Nullable Ctx outer;
        final TypedQuery typed;
        final String runtime;
        final String judge;
        int depth;
        int statement = -1;
        String assertName = "";
        int sides;
        /** The lets before the database side last shadowed (hook B reads them). */
        List<TypedSpec> lastLets = List.of();
        /** Drift verdict ids: far above any body's own (a body's ids count from 1), counted per plan. */
        int lastId = 900_000_000;
        final Map<Integer, List<TestPlan.TestStep>> steps = new HashMap<>();

        Ctx(@Nullable Ctx outer, TypedQuery typed, String runtime, String judge) {
            this.outer = outer;
            this.typed = typed;
            this.runtime = runtime;
            this.judge = judge;
        }
    }

    private static final ThreadLocal<@Nullable Ctx> CTX = new ThreadLocal<>();

    /** Opens the probe's context for one judge's planning of one body. */
    static void open(TypedQuery typed, @Nullable String runtime, String judge) {
        if (!ON || runtime == null) {
            return;
        }
        CTX.set(new Ctx(CTX.get(), typed, runtime, judge));
    }

    /** The drift steps the context gathered, by statement, and the context closed. */
    static Map<Integer, List<TestPlan.TestStep>> take() {
        Ctx c = CTX.get();
        if (!ON || c == null) {
            return Map.of();
        }
        CTX.set(c.outer);
        return c.steps;
    }

    /** Drops the context without taking it (a planning that raised). */
    static void drop(Map<Integer, List<TestPlan.TestStep>> taken) {
        // nothing: take() already closed it
    }

    static void enter() {
        Ctx c = CTX.get();
        if (c != null) {
            c.depth++;
        }
    }

    static void exit() {
        Ctx c = CTX.get();
        if (c != null) {
            c.depth--;
        }
    }

    /** Planning the statement-root assert at {@code statement} ({@code name}, its listener name) begins: its drift
     *  steps start afresh (an assert planned twice keeps its last planning's). Only at the body's own level. */
    static void at(int statement, String name) {
        Ctx c = CTX.get();
        if (c == null || c.depth != 1) {
            return;
        }
        c.statement = statement;
        c.assertName = statement + ":" + name;
        c.sides = 0;
        c.steps.remove(statement);
    }

    static void off() {
        Ctx c = CTX.get();
        if (c != null && c.depth == 1) {
            c.statement = -1;
        }
    }

    private static @Nullable Ctx active() {
        Ctx c = CTX.get();
        return c != null && c.depth == 1 && c.statement >= 0 ? c : null;
    }

    /** The host judge's side {@code p}, planned from {@code a}: shadowed. */
    static void hostSide(HostSides.Ask a, JudgePlans.PlannedSide p, List<TypedSpec> letPrefix, BodyDriver.ExecEnv env) {
        Ctx c = active();
        if (c == null) {
            return;
        }
        try {
            TestPlan.Side lane = p.side() instanceof TestPlan.Side.Printed pr ? pr.operand() : p.side();
            TypedSpec arg = a.arg() instanceof com.legend.compiler.spec.typed.TypedPrinted tp ? tp.operand() : a.arg();
            String flags = "id=" + a.identity() + ",fold=" + a.fold() + ",kind=" + p.kind()
                    + (p.side() instanceof TestPlan.Side.Printed ? ",printed" : "")
                    + (a.hook() != null ? ",hook" : "") + (a.at() != null ? ",at" : "");
            record(c, "side" + c.sides++, flags, lane, arg, letPrefix, env);
        } catch (RuntimeException e) {
            DriftLog.row(c.judge, c.assertName, "side?", "", "probe-error", "", "", "", String.valueOf(e), "");
        }
    }

    /** The database judge's side of {@code value}: {@code lane} as the judge plans it before its canon wrap. */
    static void databaseSide(TypedSpec value, @Nullable TestPlan.Side lane, @Nullable String laneFailure,
            List<TypedSpec> letPrefix, BodyDriver.ExecEnv env, String flags) {
        Ctx c = active();
        if (c == null) {
            return;
        }
        String role = "side" + c.sides++;
        c.lastLets = List.copyOf(letPrefix);
        if (lane == null) {
            DriftLog.row(c.judge, c.assertName, role, flags, "lane-unplanned", "", "", "", laneFailure, "");
            return;
        }
        try {
            record(c, role, flags, lane, value, letPrefix, env);
        } catch (RuntimeException e) {
            DriftLog.row(c.judge, c.assertName, role, flags, "probe-error", "", "", "", String.valueOf(e), "");
        }
    }

    /** A planning-time row for the assert being shadowed (a skip, or the assert's own row): only where one is. */
    static void note(String role, String kind, String detail) {
        Ctx c = active();
        if (c == null) {
            return;
        }
        DriftLog.row(c.judge, c.assertName, role, kind, role, detail, "", "", "", "");
    }

    /** HOOK B: the database judge's two sides AS BOUND for the product's comparison ({@code __e}, {@code __a}: the
     *  canon wrap's egress, unprinted, read as its kind), each beside the product's plan of the same side. */
    static void bound(com.legend.lowering.SideEqualities.Compared compared, TypedSpec eSpec,
            com.legend.compiler.element.type.Type eKind, TypedSpec aSpec, com.legend.compiler.element.type.Type aKind,
            BodyDriver.ExecEnv env, BodyDriver.ExecEnv runOn) {
        Ctx c = active();
        if (c == null) {
            return;
        }
        for (com.legend.sql.SqlWith.Cte cte : compared.ctes()) {
            boolean e = cte.name().equals("__e");
            if (!e && !cte.name().equals("__a")) {
                continue;
            }
            String role = e ? "bound-e" : "bound-a";
            com.legend.compiler.element.type.Type kind = e ? eKind : aKind;
            try {
                String type = kind instanceof com.legend.compiler.element.type.Type.PrecisionDecimal ? "Decimal"
                        : kind instanceof com.legend.compiler.element.type.Type.Primitive p ? p.typeName() : null;
                if (type == null || kind == com.legend.compiler.element.type.Type.Primitive.NUMBER) {
                    DriftLog.row(c.judge, c.assertName, role, "kind=" + kind.typeName(), "bound-unsupported", "", "",
                            "", "", "");
                    continue;
                }
                com.legend.sql.SqlQuery rows = cte.query();
                List<ExecutionPlan.Column> columns = new ArrayList<>();
                for (com.legend.sql.OutputCol o : rows.outputs()) {
                    String t = o.name().equals(com.legend.lowering.SideEqualities.O) ? type
                            : o.name().equals(com.legend.lowering.SideEqualities.RN) ? "Integer" : null;
                    if (t == null) {
                        throw new IllegalStateException("a bound side's output " + o.name());
                    }
                    columns.add(new ExecutionPlan.Column(o.name(), t, new ExecutionPlan.Multiplicity(0, 1),
                            com.legend.executionplan.ColumnFacts.slot(o.type()), null, null));
                }
                ExecutionPlan.TdsResult read = new ExecutionPlan.TdsResult(ExecutionPlan.TdsResult.Shape.RELATION,
                        columns, com.legend.planner.PlanMaker.sql(runOn.read(rows), runOn.dialect(), runOn.target()));
                record(c, role, "kind=" + type + ",sqltype=" + rows.outputs().get(0).type(),
                        new TestPlan.Side.Rows(read), e ? eSpec : aSpec, c.lastLets, env);
            } catch (RuntimeException ex) {
                DriftLog.row(c.judge, c.assertName, role, "kind=" + kind.typeName(), "bound-unplanned", "", "", "",
                        String.valueOf(ex), "");
            }
        }
    }

    /** Whether the database side planning is being shadowed now (a hook's cheap check). */
    static boolean shadowing() {
        return active() != null;
    }

    private static void record(Ctx c, String role, String flags, TestPlan.Side lane, TypedSpec arg,
            List<TypedSpec> letPrefix, BodyDriver.ExecEnv env) {
        ExecutionPlan.Target ref = targetOf(lane);
        if (ref == null) {
            ref = env.target();
        }
        Product pr = product(c, arg, letPrefix, env, ref);
        List<TestPlan.Side> base = pr.side == null ? List.of(lane) : List.of(lane, pr.side);
        String name = PREFIX + c.judge + SEP + c.assertName + SEP + role + SEP + flags + pr.flags + SEP
                + (pr.refusal == null ? "" : pr.refusal);
        TestPlan.Verdict v = new TestPlan.Verdict(++c.lastId, name, "drift", base, null, null);
        com.legend.sql.dialect.SqlDialect.Savepoint s = env.dialect().failureSavepoint();
        TestPlan.Verdicts g = new TestPlan.Verdicts(List.of(v), null,
                s == null ? null : new TestPlan.Verdicts.Savepoint(s.set(), s.rollbackTo(), s.release()));
        c.steps.computeIfAbsent(c.statement, k -> new ArrayList<>()).add(g);
    }

    private record Product(@Nullable TestPlan.Side side, String flags, @Nullable String refusal) {
    }

    private static Product product(Ctx c, TypedSpec arg, List<TypedSpec> letPrefix, BodyDriver.ExecEnv env,
            ExecutionPlan.Target ref) {
        String flags = "";
        try {
            List<TypedSpec> body = new ArrayList<>(readLets(letPrefix, arg));
            if (body.size() != letPrefix.size()) {
                flags += ",lets=" + body.size() + "/" + letPrefix.size();
            }
            body.add(arg);
            ExecutionPlan plan = c.typed.withBody(body).executionPlan(c.runtime, env.options().features(),
                    env.options().style());
            if (plan.writes()) {
                return new Product(null, flags, "product-writes");
            }
            ExecutionPlan.Node answer = plan.root();
            if (answer instanceof ExecutionPlan.Sequence s) {
                List<ExecutionPlan.Node> answers = s.steps().stream().filter(n -> n instanceof ExecutionPlan.TdsResult
                        || n instanceof ExecutionPlan.Keyed || n instanceof ExecutionPlan.Constant).toList();
                if (answers.size() != 1) {
                    return new Product(null, flags, "product-sequence of " + answers.size() + " answers");
                }
                flags += ",staged" + (s.steps().size() - 1);
                answer = answers.get(0);
            }
            String why = null;
            TestPlan.Side side;
            switch (answer) {
                case ExecutionPlan.TdsResult t -> {
                    Retarget r = retarget(t.sql().target(), ref);
                    if (r.refusal != null) {
                        return new Product(null, flags, r.refusal);
                    }
                    flags += r.flag;
                    side = new TestPlan.Side.Rows(new ExecutionPlan.TdsResult(t.shape(), t.columns(),
                            onTarget(t.sql(), r.to)));
                }
                case ExecutionPlan.Keyed k -> {
                    Retarget r = retarget(k.keys().target(), ref);
                    if (r.refusal != null) {
                        return new Product(null, flags, r.refusal);
                    }
                    flags += r.flag;
                    side = new TestPlan.Side.KeyedRows(new ExecutionPlan.Keyed(onTarget(k.keys(), r.to), k.keysOf(),
                            k.admitted(), k.keyFields(), k.outputs(), k.perKeyAt(), onTarget(k.body(), r.to),
                            k.snapshot(), k.maxColumns(), k.shape()));
                }
                case ExecutionPlan.Constant k -> {
                    flags += ",pconst";
                    side = new TestPlan.Side.Constant(k.columns(), k.cells(), false);
                }
                default -> {
                    return new Product(null, flags, "product-answer " + answer.getClass().getSimpleName());
                }
            }
            if (side instanceof TestPlan.Side.Rows || side instanceof TestPlan.Side.KeyedRows) {
                ExecutionPlan.Node node = side instanceof TestPlan.Side.Rows rr ? rr.result()
                        : ((TestPlan.Side.KeyedRows) side).keyed();
                String diff = com.legend.executionplan.PlanJson.roundTripDifference(
                        ExecutionPlan.reading(plan.parameters(), node));
                if (diff != null) {
                    return new Product(null, flags, "product-json " + diff);
                }
            }
            return new Product(side, flags, why);
        } catch (RuntimeException | StackOverflowError | com.legend.base.RunScope.Refused e) {
            return new Product(null, flags, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private record Retarget(@Nullable ExecutionPlan.Target to, String flag, @Nullable String refusal) {
    }

    private static Retarget retarget(ExecutionPlan.Target product, ExecutionPlan.Target ref) {
        if (product.equals(ref)) {
            return new Retarget(product, "", null);
        }
        boolean ps = product.database() instanceof ExecutionPlan.Database.System;
        boolean rs = ref.database() instanceof ExecutionPlan.Database.System;
        if (ps && rs && product.database().equals(ref.database())) {
            // the one catalog, its target's loads or session written otherwise: the lane's
            String key = "retarget-system|" + product + "|" + ref;
            if (TARGETS.add(key)) {
                DriftLog.row("target", "retarget-system", "target-diff", "", "target-diff", "lane=" + diff(ref, product),
                        "product=" + diff(product, ref), "", "", "");
            }
            return new Retarget(ref, ",retarget-system", null);
        }
        if (ps || rs) {
            return new Retarget(null, "", "skipped-target product " + product.database() + " lane " + ref.database());
        }
        String kind = product.bare().equals(ref.bare()) ? "retarget-loads"
                : product.database().equals(ref.database()) ? "retarget-session" : "retarget-db";
        String key = kind + "|" + product + "|" + ref;
        if (TARGETS.add(key)) {
            DriftLog.row("target", kind, "target-diff", "", "target-diff", "lane=" + diff(ref, product),
                    "product=" + diff(product, ref), "", "", "");
        }
        return new Retarget(ref, "," + kind, null);
    }

    private static final Set<String> TARGETS = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** What {@code a} holds that {@code b} does not: its database, session statements, loads, settings. */
    private static String diff(ExecutionPlan.Target a, ExecutionPlan.Target b) {
        StringBuilder out = new StringBuilder();
        if (!a.database().equals(b.database())) {
            out.append("db=").append(a.database()).append(' ');
        }
        List<String> session = new ArrayList<>(a.session());
        session.removeAll(b.session());
        if (!session.isEmpty() || a.session().size() != b.session().size()) {
            out.append("session+").append(session).append(" n=").append(a.session().size()).append(' ');
        }
        List<String> loads = new ArrayList<>();
        for (ExecutionPlan.Load l : a.loads()) {
            loads.add(l.identity());
        }
        List<String> other = new ArrayList<>();
        for (ExecutionPlan.Load l : b.loads()) {
            other.add(l.identity());
        }
        if (!loads.equals(other)) {
            out.append("loads=").append(loads).append(' ');
        }
        if (!java.util.Objects.equals(a.settings(), b.settings())) {
            out.append("settings=").append(a.settings()).append(' ');
        }
        if (!java.util.Objects.equals(a.raiseReadBack(), b.raiseReadBack())) {
            out.append("raise=").append(a.raiseReadBack()).append(' ');
        }
        if (!java.util.Objects.equals(a.transaction(), b.transaction())) {
            out.append("txn=").append(a.transaction()).append(' ');
        }
        return out.toString();
    }

    private static ExecutionPlan.Sql onTarget(ExecutionPlan.Sql s, @Nullable ExecutionPlan.Target t) {
        if (t == null || t.equals(s.target())) {
            return s;
        }
        return new ExecutionPlan.Sql(s.statement(), s.slots(), t, s.tree(), s.regions(), s.stamp(), s.content(),
                s.sites());
    }

    /** The target a side's statement runs on, or null where it sends none. */
    static ExecutionPlan.@Nullable Target targetOf(TestPlan.Side side) {
        return switch (side) {
            case TestPlan.Side.Rows r -> r.result().sql().target();
            case TestPlan.Side.KeyedRows k -> k.keyed().keys().target();
            case TestPlan.Side.Printed p -> targetOf(p.operand());
            case TestPlan.Side.Constant c -> null;
            case TestPlan.Side.FusedCell f -> null;
        };
    }

    /** The lets of {@code letPrefix} {@code arg} reads, closed backwards over the lets' own reads, in order. */
    static List<TypedSpec> readLets(List<TypedSpec> letPrefix, TypedSpec arg) {
        Set<String> needed = new java.util.HashSet<>(com.legend.compiler.spec.typed.FreeVars.of(arg));
        boolean[] keep = new boolean[letPrefix.size()];
        for (int i = letPrefix.size() - 1; i >= 0; i--) {
            if (letPrefix.get(i) instanceof TypedLet let && needed.contains(let.name())) {
                keep[i] = true;
                needed.remove(let.name());
                needed.addAll(com.legend.compiler.spec.typed.FreeVars.of(let.value()));
            }
        }
        List<TypedSpec> out = new ArrayList<>();
        for (int i = 0; i < letPrefix.size(); i++) {
            if (keep[i]) {
                out.add(letPrefix.get(i));
            }
        }
        return out;
    }

    /** {@code inner} with each statement's drift steps placed ahead of its own; null where the inner planned none. */
    static TestDoor.Asserts decorate(TestDoor.Asserts inner, Map<Integer, List<TestPlan.TestStep>> drift) {
        if (!ON || drift.isEmpty()) {
            return inner;
        }
        return new TestDoor.Asserts() {
            @Override
            public @Nullable List<? extends TestPlan.TestStep> at(int statement) {
                List<? extends TestPlan.TestStep> own = inner.at(statement);
                List<TestPlan.TestStep> extra = drift.get(statement);
                if (own == null || extra == null) {
                    return own;
                }
                List<TestPlan.TestStep> out = new ArrayList<>(extra);
                out.addAll(own);
                return out;
            }

            @Override
            public TestPlan.Judge judge() {
                return inner.judge();
            }

            @Override
            public boolean runsFrames() {
                return inner.runsFrames();
            }

            @Override
            public @Nullable String frameStamp(int statement) {
                return inner.frameStamp(statement);
            }
        };
    }

    /** {@code plan} with each drift group's statements dropped where the program without them sends nothing (it would
     *  open a session it never opened). */
    static TestPlan finish(TestPlan plan) {
        if (!ON) {
            return plan;
        }
        boolean drifts = false;
        boolean sends = false;
        for (TestPlan.TestStep step : plan.steps()) {
            if (step instanceof TestPlan.Verdicts v && isDrift(v)) {
                drifts = true;
            } else if (step instanceof TestPlan.Run r) {
                sends |= !(r.node() instanceof ExecutionPlan.Constant);
            } else if (step instanceof TestPlan.FrameRun) {
                sends = true;
            } else if (step instanceof TestPlan.Verdicts || step instanceof TestPlan.Branch) {
                sends |= !TestPlan.statements(step).isEmpty();
            }
        }
        if (!drifts || sends) {
            return plan;
        }
        List<TestPlan.TestStep> steps = new ArrayList<>(plan.steps().size());
        for (TestPlan.TestStep step : plan.steps()) {
            if (step instanceof TestPlan.Verdicts v && isDrift(v) && !TestPlan.statements(v).isEmpty()) {
                TestPlan.Verdict d = v.verdicts().get(0);
                List<TestPlan.Side> kept = d.base().stream().filter(s -> targetOf(s) == null).toList();
                String name = d.name() + " skipped-notarget";
                steps.add(new TestPlan.Verdicts(List.of(new TestPlan.Verdict(d.id(), name, d.arm(), kept, null, null)),
                        null, v.savepoint()));
            } else {
                steps.add(step);
            }
        }
        return new TestPlan(plan.parameters(), steps, plan.judge(), plan.extensionsByStep(),
                plan.extensionsByVerdict(), plan.answersLastVerdict(), plan.session(), plan.facts());
    }

    static boolean isDrift(TestPlan.Verdicts v) {
        return v.verdicts().size() == 1 && v.verdicts().get(0).name().startsWith(PREFIX);
    }
}
