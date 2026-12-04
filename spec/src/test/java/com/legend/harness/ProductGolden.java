// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.harness;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.executionplan.ExecutionPlan;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testexecutionplan.TypedSide;
import com.legend.testexec.Equality;
import com.legend.testexec.HostRules;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * SPIKE (the referee rebuild, step 1, 2026-12-04): legend-engine's golden SQL READ BY THE PRODUCT and JUDGED BY THE
 * PRODUCT'S COMPARISON. The golden is run as an ordinary test body, {@code executeInDb(<golden>, <an H2 connection>)},
 * planned by the test planner and run by exec on the referee's own connection (lite's H2, legend-engine's settings: the
 * plan's target carries them as connection data, {@code PureText.EDGE_CONNECTION}); its rows come back typed as exec
 * types a raw grid's (the driver's own kinds). The two sides are then compared by the host judge's {@code Equality}
 * (lite's rules: same kind and same value, an Integer and a Decimal by value; in order where our chain is ordered, as a
 * multiset where it is not), columns by position (the door would write the golden side's rename to our names: counted
 * where they differ). What this stands in for, in the design: the door's rewrite of the assert into a program over two
 * connections; here only the golden's read and the comparison are the product's, the plumbing is the harness's.
 */
public final class ProductGolden {

    private ProductGolden() {
    }

    /** The reference's model: no store, one runtime on H2 (a connection whose SQL the golden's language is). */
    private static final String RUNTIME = com.legend.testbackend.StorelessRuntime.RUNTIME;

    private static volatile ModelContext ctx;

    private static ModelContext ctx() {
        ModelContext c = ctx;
        if (c == null) {
            c = Compiler.compileModel(com.legend.testbackend.StorelessRuntime.with("", DatabaseType.H2));
            ctx = c;
        }
        return c;
    }

    /** One golden the referee compared during a body's run, kept for the product's read after it. */
    record Deferred(String golden, TypedSide ours, com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            Map<Integer, Map<String, String>> enumDecode, String old,
            List<com.legend.compat.RawLedger.Raw> seeds, List<String> extras) {
    }

    private record Replaying(List<com.legend.compat.RawLedger.Raw> seeds, List<String> extras) {
    }

    private static final ThreadLocal<Replaying> REPLAYING = new ThreadLocal<>();
    private static final ThreadLocal<List<Deferred>> DEFERRED = ThreadLocal.withInitial(ArrayList::new);

    /** What the referee's next verify replays (its seeds and its per-verify extras). */
    static void replaying(java.util.@com.legend.base.Nullable List<com.legend.compat.RawLedger.Raw> seeds,
            java.util.@com.legend.base.Nullable List<String> extras) {
        REPLAYING.set(new Replaying(seeds == null ? List.of() : List.copyOf(seeds),
                extras == null ? List.of() : List.copyOf(extras)));
    }

    /** A golden the referee compared, kept with what it replayed; one with no replay context (a plan's replay) is
     *  counted and not kept. */
    static void defer(String golden, TypedSide ours, com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            Map<Integer, Map<String, String>> enumDecode, String old) {
        Replaying r = REPLAYING.get();
        REPLAYING.remove();
        if (r == null) {
            System.err.println("[referee-spike] new\t" + com.legend.base.Attribution.now() + "\t" + old
                    + "\tUNMEASURED\tno replay context (a plan's replay)");
            return;
        }
        DEFERRED.get().add(new Deferred(golden, ours, facts, enumDecode, old, r.seeds(), r.extras()));
    }

    /** Each golden {@code test}'s referee compared, read by the product on a fresh referee connection (the product's
     *  own H2, legend-engine's settings) replayed from the test's ledger, and judged by the product's comparison: one
     *  {@code [referee-spike] new} line each. Outside any run (the body's has returned). */
    public static void judgeDeferred(String test) {
        List<Deferred> all = new ArrayList<>(DEFERRED.get());
        DEFERRED.get().clear();
        for (Deferred d : all) {
            String now;
            String why;
            try (Connection c = com.legend.testbackend.RefereeBackend.instance().openReferee("spike"
                    + System.nanoTime()); java.sql.Statement st = c.createStatement()) {
                for (com.legend.compat.RawLedger.Raw seed : d.seeds()) {
                    ReplayReferee.replay(st, seed);
                }
                for (String x : d.extras()) {
                    st.execute(x);
                }
                if (d.facts().population() != null) {
                    now = "DECLINED";
                    why = "paged: page membership is not a comparison the product has";
                } else {
                    Read g = read(c, d.golden());
                    why = judge(g, d.ours(), d.facts().ordered(), d.enumDecode(), false);
                    now = why == null ? "MATCH" : "DIVERGED";
                    if (why != null) {
                        // the door's cast of each golden column to our column's declared type (one cast a value)
                        String cast = judge(g, d.ours(), d.facts().ordered(), d.enumDecode(), true);
                        why = (cast == null ? "cast:MATCH " : "cast:DIVERGED ") + why;
                    }
                }
            } catch (Refused e) {
                now = "DECLINED";
                why = e.getMessage();
            } catch (java.sql.SQLException | RuntimeException e) {
                now = "SETUP";
                why = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            System.err.println("[referee-spike] new\t" + test + "\t" + d.old() + "\t" + now + "\t"
                    + (why == null ? "" : why.replace('\t', ' ').replace('\n', ' ')));
        }
    }

    /** A golden's rows as the product reads them. */
    record Read(List<ExecutionPlan.Column> columns, List<List<Object>> rows) {
    }

    /** The product's refusal of a golden (it could not be planned or run as a raw read). */
    static final class Refused extends RuntimeException {
        Refused(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** {@code golden} run on {@code referee} by the product. */
    static Read read(Connection referee, String golden) {
        String text = golden.replace("\\", "\\\\").replace("'", "\\'").replaceAll("\r?\n", " ");
        String body = "{|let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType.H2);\n"
                + "meta::relational::metamodel::execute::executeInDb('" + text + "', $c, 0, 1000);}";
        com.legend.testexec.Collector collector = new com.legend.testexec.Collector();
        try {
            ModelContext c = ctx();
            com.legend.protocol.spec.ValueSpecification parsed = Compiler.parseQuery(body);
            List<com.legend.protocol.spec.ValueSpecification> statements =
                    parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                            ? lf.body() : List.of(parsed);
            com.legend.TypedQuery typed = Compiler.queryResolved(c, Compiler.resolveQuery(statements,
                    new com.legend.model.ImportScope(List.of()), c));
            com.legend.testdoor.ExecuteOptions options = com.legend.testdoor.ExecuteOptions.NONE
                    .withJudgeMode(com.legend.testplan.PlanningOptions.JudgeMode.HOST)
                    .withStyle(com.legend.edge.PureText.EDGE_CONNECTION);
            com.legend.testdoor.TestExecution.runProgram(typed, RUNTIME,
                    com.legend.exec.SessionSource.given(com.legend.testbackend.TestSessions.over(referee)), null,
                    com.legend.testexec.NoEdgeRun.NONE, options, new com.legend.result.Output.Rows(collector));
        } catch (RuntimeException e) {
            String m = String.valueOf(e.getMessage());
            int nl = m.indexOf('\n');
            throw new Refused(e.getClass().getSimpleName() + ": " + (nl < 0 ? m : m.substring(0, nl)), e);
        }
        com.legend.testexec.Collector.Collected got = collector.collected();
        return new Read(got.columns(), got.rows());
    }

    /** {@code v} cast to {@code declared} (our column's type) where the cast is one a database writes per value: a
     *  number to Float, Decimal or Integer; a text to a Boolean. Anything else as it is. */
    private static @com.legend.base.Nullable Object cast(@com.legend.base.Nullable Object v,
            @com.legend.base.Nullable String declared) {
        if (v == null || declared == null) {
            return v;
        }
        if (v instanceof Number n) {
            if (declared.equals("Float")) {
                return n.doubleValue();
            }
            if (declared.equals("Decimal") || declared.startsWith("Decimal(")) {
                return n instanceof java.math.BigDecimal b ? b : new java.math.BigDecimal(String.valueOf(n));
            }
            if (declared.equals("Integer") && (n instanceof java.math.BigDecimal b)) {
                try {
                    return b.longValueExact();
                } catch (ArithmeticException notIntegral) {
                    return v;
                }
            }
        }
        if (v instanceof String t && declared.equals("Boolean") && (t.equalsIgnoreCase("true")
                || t.equalsIgnoreCase("false"))) {
            return Boolean.valueOf(t);
        }
        return v;
    }

    /** The product's verdict of {@code golden} against {@code ours}: null where equal, else why not. */
    static @com.legend.base.Nullable String judge(Read golden, TypedSide ours, boolean ordered,
            Map<Integer, Map<String, String>> enumDecode, boolean cast) {
        int w = ours.columns().size();
        if (golden.columns().size() != w) {
            return "arity: golden " + golden.columns().size() + " vs ours " + w;
        }
        List<Object> g = new ArrayList<>();
        for (List<Object> row : golden.rows()) {
            for (int i = 0; i < w; i++) {
                Object v = row.get(i);
                Map<String, String> dec = enumDecode.get(i);
                if (dec != null && v != null && dec.containsKey(String.valueOf(v))) {
                    v = dec.get(String.valueOf(v));
                }
                g.add(cast ? cast(v, ours.columns().get(i).pureType()) : v);
            }
        }
        List<Object> o = new ArrayList<>();
        for (com.legend.testexecutionplan.Row r : ours.rows()) {
            o.addAll(r.values());
        }
        List<String> gk = cast ? ours.columns().stream().map(com.legend.testexecutionplan.Column::pureType).toList()
                : golden.columns().stream().map(ExecutionPlan.Column::type).toList();
        List<String> ok = ours.columns().stream().map(com.legend.testexecutionplan.Column::pureType).toList();
        List<Equality.Typed> ge = Equality.grid(g, gk);
        List<Equality.Typed> oe = Equality.grid(o, ok);
        boolean equal = ordered ? Equality.ordered(ge, oe, HostRules.LITE)
                : Equality.rowMultiset(ge, oe, w, HostRules.LITE);
        if (equal) {
            return null;
        }
        if (golden.rows().size() != ours.rows().size()) {
            return "row-count: golden " + golden.rows().size() + " vs ours " + ours.rows().size();
        }
        if (ordered && Equality.rowMultiset(ge, oe, w, HostRules.LITE)) {
            return "order: the same rows in another order";
        }
        for (int i = 0; i < w; i++) {
            if (!java.util.Objects.equals(gk.get(i), ok.get(i))) {
                return "kind: column " + i + " golden " + gk.get(i) + " vs ours " + ok.get(i);
            }
        }
        return "values";
    }
}
