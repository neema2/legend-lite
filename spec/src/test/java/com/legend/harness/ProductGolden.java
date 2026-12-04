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
 * SPIKE (the referee rebuild, step 1 and round 2, 2026-12-04): legend-engine's golden SQL READ BY THE PRODUCT and judged
 * by the HOST JUDGE's comparison (testexec.Equality, compatibility's one judge; not the database's comparison). The golden is run as an ordinary test body, {@code executeInDb(<golden>, <an H2 connection>)},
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

    /** One golden the referee compared during a body's run, kept for the product's read after it: with the door's
     *  context of its assert ({@code compat.SqlReplayReferee.SPIKE_CONTEXT}: its sequence number, name and features). */
    record Deferred(String context, String golden, TypedSide ours, com.legend.compat.SqlReplayReferee.ReplayFacts facts,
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

    /** A plan's replay begins: no replay context of a flat verify carries over to it. */
    static void noReplaying() {
        REPLAYING.remove();
    }

    /** A golden the referee compared, kept with what it replayed; one with no replay context (a plan's replay) is
     *  counted and not kept. */
    static void defer(String golden, TypedSide ours, com.legend.compat.SqlReplayReferee.ReplayFacts facts,
            Map<Integer, Map<String, String>> enumDecode, String old) {
        Replaying r = REPLAYING.get();
        REPLAYING.remove();
        String context = String.valueOf(com.legend.compat.SqlReplayReferee.SPIKE_CONTEXT.get());
        if (r == null) {
            System.err.println("[referee-spike] new2\t" + com.legend.base.Attribution.now() + "\t" + context + "\t"
                    + old + "\tUNMEASURED:no-replay-context");
            return;
        }
        DEFERRED.get().add(new Deferred(context, golden, ours, facts, enumDecode, old, r.seeds(), r.extras()));
    }

    /** The equalities a verdict is asked under: lite's, and the corpus's own (legend-engine's code: the database's
     *  equality as written in place; an Integer and a Decimal of one value NOT equal). */
    private static final HostRules LITE = HostRules.LITE;
    private static final HostRules ENGINE = new HostRules(com.legend.testexec.HostEquality.AS_WRITTEN_IN_PLACE);

    /**
     * ROUND 2 (the audit of 2026-12-04, M1-M5): each golden the test's referee compared, read by the product (a test body
     * run by exec on a session the harness opens on legend-engine's own H2 2.1.214, the reference, and hands in --
     * the audit's S8 branch) after the body's run, and judged under each comparison the design could write. One
     * {@code [referee-spike] new2} line each, tab-separated: the test, the door's context (sequence, assert, features),
     * the referee's verdict, the read's outcome, whether the read needed the referee's per-verify extras (its in-list
     * temp tables: an emulation the design has no counterpart for), whether the golden's labels differ from our names,
     * whether an enum decode changed a cell, and the verdicts: lite's rules as ordered today; the corpus's rules as
     * ordered today; the corpus's rules unordered (assertSameElements, the form that plans); the corpus's rules with
     * the golden sorted by our sort keys; the corpus's rules unordered without the enum decode; the corpus's rules
     * unordered with the Java cast stand-in; then the first column whose values differ.
     */
    public static void judgeDeferred(String test) {
        List<Deferred> all = new ArrayList<>(DEFERRED.get());
        DEFERRED.get().clear();
        for (Deferred d : all) {
            List<String> out = new ArrayList<>();
            out.add(d.old());
            try (Connection c = com.legend.testbackend.RefereeBackend.instance().openReferee("spike"
                    + System.nanoTime()); java.sql.Statement st = c.createStatement()) {
                for (com.legend.compat.RawLedger.Raw seed : d.seeds()) {
                    ReplayReferee.replay(st, seed);
                }
                for (String x : d.extras()) {
                    st.execute(x);
                }
                Read g;
                try {
                    g = read(c, d.golden());
                    out.add("READ");
                } catch (Refused e) {
                    out.add("REFUSED:" + e.getMessage());
                    g = null;
                }
                out.add(d.extras().isEmpty() ? "-" : "needs-extras");
                if (g == null) {
                    out.add("-");
                    out.add("-");
                } else {
                    out.add(namesDiffer(g, d.ours()) ? "names-differ" : "-");
                    out.add(decodes(g, d.enumDecode()) ? "decoded" : "-");
                    boolean ordered = d.facts().ordered();
                    out.add("liteAsNow=" + v(judge(g, d.ours(), ordered, d.enumDecode(), false, LITE)));
                    out.add("engAsNow=" + v(judge(g, d.ours(), ordered, d.enumDecode(), false, ENGINE)));
                    String unordered = judge(g, d.ours(), false, d.enumDecode(), false, ENGINE);
                    out.add("engUnordered=" + v(unordered));
                    out.add("engSorted=" + (ordered ? v(sorted(g, d)) : "n/a"));
                    out.add("engNoDecode=" + v(judge(g, d.ours(), false, Map.of(), false, ENGINE)));
                    out.add("engCast=" + v(judge(g, d.ours(), false, d.enumDecode(), true, ENGINE)));
                    String pc;
                    if (g.columns().size() != d.ours().columns().size()) {
                        pc = "DIVERGED";
                    } else {
                        try {
                            Read gc = read(c, d.golden(), castChain(g, d.ours()));
                            pc = v(judge(gc, d.ours(), false, d.enumDecode(), false, ENGINE));
                        } catch (Refused e) {
                            pc = "REFUSED(" + e.getMessage().replace('\t', ' ') + ")";
                        }
                    }
                    out.add("engProductCast=" + pc);
                    out.add(unordered == null ? "" : unordered);
                }
            } catch (java.sql.SQLException | RuntimeException e) {
                out.add("SETUP:" + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
            System.err.println("[referee-spike] new2\t" + test + "\t" + d.context() + "\t"
                    + String.join("\t", out).replace('\n', ' '));
        }
    }

    private static String v(@com.legend.base.Nullable String why) {
        return why == null ? "MATCH" : "DIVERGED";
    }

    private static boolean namesDiffer(Read g, TypedSide ours) {
        for (int i = 0; i < Math.min(g.columns().size(), ours.columns().size()); i++) {
            if (!g.columns().get(i).name().equals(ours.columns().get(i).name())) {
                return true;
            }
        }
        return false;
    }

    private static boolean decodes(Read g, Map<Integer, Map<String, String>> enumDecode) {
        for (List<Object> row : g.rows()) {
            for (var e : enumDecode.entrySet()) {
                Object v = e.getKey() < row.size() ? row.get(e.getKey()) : null;
                if (v != null && e.getValue().containsKey(String.valueOf(v))) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The golden's rows sorted by our sort keys (the columns of ours they name, by name, case folded), as a
     *  {@code ->sort()} the door wrote on the golden would order them (nulls last, as legend-engine's H2's
     *  DEFAULT_NULL_ORDERING=HIGH), then compared in order under the corpus's rules; null where no key maps. */
    private static @com.legend.base.Nullable String sorted(Read g, Deferred d) {
        List<String> keys = d.facts().sortKeys() == null ? List.of() : d.facts().sortKeys();
        List<Integer> idx = new ArrayList<>();
        for (String k : keys) {
            for (int i = 0; i < d.ours().columns().size(); i++) {
                if (d.ours().columns().get(i).name().equalsIgnoreCase(k)) {
                    idx.add(i);
                    break;
                }
            }
        }
        if (idx.isEmpty()) {
            return "no sort key maps to a column";
        }
        List<List<Object>> rows = new ArrayList<>(g.rows());
        rows.sort((a, b) -> {
            for (int i : idx) {
                int c = compare(i < a.size() ? a.get(i) : null, i < b.size() ? b.get(i) : null);
                if (c != 0) {
                    return c;
                }
            }
            return 0;
        });
        return judge(new Read(g.columns(), rows), d.ours(), true, d.enumDecode(), false, ENGINE);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compare(@com.legend.base.Nullable Object a, @com.legend.base.Nullable Object b) {
        if (a == null || b == null) {
            return a == null ? (b == null ? 0 : 1) : -1;
        }
        if (a instanceof Number x && b instanceof Number y) {
            return new java.math.BigDecimal(String.valueOf(x)).compareTo(new java.math.BigDecimal(String.valueOf(y)));
        }
        if (a instanceof Comparable ca && a.getClass().isInstance(b)) {
            return ca.compareTo(b);
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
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
        return read(referee, golden, "");
    }

    /** The product's own per-column cast, as the door would write it after the raw read: {@code ->extend(~[c0:r|$r.'<the
     *  golden's column>'->cast(@<our declared type>), ...])->select(~[c0, ...])}; a column whose declared type names no
     *  type to cast to (Number, Any, an enumeration) is carried as it is. */
    static String castChain(Read golden, TypedSide ours) {
        StringBuilder ext = new StringBuilder("->extend(~[");
        StringBuilder sel = new StringBuilder("->select(~[");
        for (int i = 0; i < ours.columns().size(); i++) {
            String t = ours.columns().get(i).pureType();
            String col = "$r.'" + golden.columns().get(i).name().replace("\\", "\\\\").replace("'", "\\'") + "'";
            boolean castable = t != null && (t.equals("Float") || t.equals("Integer") || t.equals("Decimal")
                    || t.startsWith("Decimal(") || t.equals("String") || t.equals("Boolean") || t.equals("StrictDate")
                    || t.equals("DateTime") || t.equals("Date"));
            String cast = t != null && t.startsWith("Decimal(") ? "Decimal" : t;
            ext.append(i == 0 ? "" : ", ").append("c").append(i).append(":r|").append(col)
                    .append(castable ? "->cast(@" + cast + ")" : "");
            sel.append(i == 0 ? "" : ", ").append("c").append(i);
        }
        return ext.append("])").append(sel).append("])").toString();
    }

    static Read read(Connection referee, String golden, String chain) {
        String text = golden.replace("\\", "\\\\").replace("'", "\\'").replaceAll("\r?\n", " ");
        String body = "{|let c = ^meta::external::store::relational::runtime::TestDatabaseConnection("
                + "type=meta::relational::runtime::DatabaseType.H2);\n"
                + "meta::relational::metamodel::execute::executeInDb('" + text + "', $c, 0, 1000)" + chain + ";}";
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
            Map<Integer, Map<String, String>> enumDecode, boolean cast, HostRules rules) {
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
        boolean equal = ordered ? Equality.ordered(ge, oe, rules) : Equality.rowMultiset(ge, oe, w, rules);
        if (equal) {
            return null;
        }
        if (golden.rows().size() != ours.rows().size()) {
            return "row-count: golden " + golden.rows().size() + " vs ours " + ours.rows().size();
        }
        if (ordered && Equality.rowMultiset(ge, oe, w, rules)) {
            return "order: the same rows in another order";
        }
        // the first column whose own values differ as a multiset (the audit's S1: the column that diverged, with the
        // kinds of its first differing values, never the first column whose type NAMES differ)
        for (int i = 0; i < w; i++) {
            List<Equality.Typed> gc = new ArrayList<>(), oc = new ArrayList<>();
            for (int r = i; r < ge.size(); r += w) {
                gc.add(ge.get(r));
            }
            for (int r = i; r < oe.size(); r += w) {
                oc.add(oe.get(r));
            }
            if (!Equality.rowMultiset(gc, oc, 1, rules)) {
                Object gv = firstNonNull(gc), ov = firstNonNull(oc);
                return "column " + i + ": golden " + gk.get(i) + "/" + cls(gv) + " vs ours " + ok.get(i) + "/" + cls(ov);
            }
        }
        return "rows: every column agrees alone, the rows pair differently";
    }

    private static @com.legend.base.Nullable Object firstNonNull(List<Equality.Typed> c) {
        for (Equality.Typed t : c) {
            if (t.value() != null) {
                return t.value();
            }
        }
        return null;
    }

    private static String cls(@com.legend.base.Nullable Object v) {
        return v == null ? "null" : v.getClass().getSimpleName();
    }
}
