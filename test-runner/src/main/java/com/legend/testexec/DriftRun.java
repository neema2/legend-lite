// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.base.Nullable;
import com.legend.exec.ProgramRunner;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.DriftLog;
import com.legend.testexecutionplan.TestPlan;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * THROWAWAY MEASUREMENT PROBE (the drift probe, 2026-12-01; never landed): a drift group ({@code testplan.DriftShadow})
 * read on the body's open session -- the lane's side and the product's -- compared in Java and logged. It judges
 * nothing: the judges never see it, and a failure of either read is logged, never raised.
 */
final class DriftRun {

    private DriftRun() {
    }

    static final String PREFIX = "__drift¦";
    static final String SEP = "¦";

    static boolean isDrift(TestPlan.Verdicts group) {
        return group.verdicts().size() == 1 && group.verdicts().get(0).name().startsWith(PREFIX);
    }

    /** {@code group} read and logged; nothing raised but a savepoint statement's failure (the program's). */
    static void run(TestPlan.Verdicts group, ProgramRunner.OpenProgram open) throws IOException {
        TestPlan.Verdict v = group.verdicts().get(0);
        String[] f = v.name().split(SEP, -1);
        String judge = f.length > 1 ? f[1] : "?";
        String assertName = f.length > 2 ? f[2] : "?";
        String role = f.length > 3 ? f[3] : "?";
        String flags = f.length > 4 ? f[4] : "";
        String refusal = f.length > 5 ? f[5] : "";
        List<TestPlan.Side> base = v.base();
        String laneSql = base.isEmpty() ? "" : sqlOf(base.get(0));
        String productSql = base.size() > 1 ? sqlOf(base.get(1)) : "";
        String sqlEqual = base.size() < 2 ? "" : laneSql.equals(productSql) ? "true"
                : aliases(laneSql).equals(aliases(productSql)) ? "alias" : "false";
        if (base.isEmpty()) {
            DriftLog.row(judge, assertName, role, flags, "skipped-notarget", "", "", "", "", refusal);
            return;
        }
        boolean sends = base.stream().anyMatch(s -> !(s instanceof TestPlan.Side.Constant));
        // H2 keeps its transaction through a failing statement (statement-level rollback): a read there needs no guard
        boolean h2 = base.stream().anyMatch(s -> s instanceof TestPlan.Side.Rows r
                && r.result().sql().target().database().type() == com.legend.executionplan.DatabaseType.H2);
        if (sends && open.insideATransaction() && group.savepoint() == null && !h2) {
            DriftLog.row(judge, assertName, role, flags, "skipped-txn", laneSql, productSql, sqlEqual, "", refusal);
            return;
        }
        TestPlan.Verdicts.Savepoint sp = group.savepoint();
        ProgramRunner.Savepoint guard = sp != null && open.insideATransaction()
                ? new ProgramRunner.Savepoint(sp.plannedSet(), sp.plannedRollbackTo(), sp.plannedRelease()) : null;
        Read lane = read(base.get(0), open, guard);
        if (base.size() < 2) {
            String outcome = refusal.contains("skipped-notarget") ? "skipped-notarget"
                    : refusal.startsWith("skipped-target") ? "skipped-target" : "product-refused";
            DriftLog.row(judge, assertName, role, flags, outcome, laneSql, productSql, sqlEqual, lane.text(),
                    refusal);
            return;
        }
        Read product = read(base.get(1), open, guard);
        String outcome;
        if (lane.error != null && product.error != null) {
            outcome = "both-raised" + (message(lane.error).equals(message(product.error)) ? "(same)" : "(differ)");
        } else if (lane.error != null) {
            outcome = "lane-raised";
        } else if (product.error != null) {
            outcome = "product-raised";
        } else {
            outcome = compare(java.util.Objects.requireNonNull(lane.rows), java.util.Objects.requireNonNull(product.rows));
        }
        DriftLog.row(judge, assertName, role, flags, outcome, laneSql, productSql, sqlEqual, lane.text(),
                product.text());
    }

    /** A side's read: its rows, or the error reading it raised. */
    private record Read(@Nullable Rows rows, @Nullable Exception error) {
        String text() {
            if (error != null) {
                return "!" + error.getClass().getSimpleName() + ": " + message(error);
            }
            return render(java.util.Objects.requireNonNull(rows));
        }
    }

    private static Read read(TestPlan.Side side, ProgramRunner.OpenProgram open,
            ProgramRunner.@Nullable Savepoint guard) throws IOException {
        if (side instanceof TestPlan.Side.Constant c) {
            List<List<Object>> rows = new ArrayList<>(c.cells().size());
            for (List<String> row : c.cells()) {
                rows.add(new ArrayList<Object>(row));
            }
            return new Read(new Rows(c.columns(), rows), null);
        }
        Exception[] caught = new Exception[1];
        Rows rows = open.guarded(guard, () -> Rows.read(open, statement(side), null, Map.of()), e -> {
            caught[0] = e;
            return null;
        });
        return new Read(rows, caught[0]);
    }

    private static ExecutionPlan.Node statement(TestPlan.Side side) {
        return switch (side) {
            case TestPlan.Side.Rows r -> r.result();
            case TestPlan.Side.KeyedRows k -> k.keyed();
            case TestPlan.Side.Printed p -> statement(p.operand());
            case TestPlan.Side.Constant c -> throw new IllegalStateException("a constant sends nothing");
            case TestPlan.Side.FusedCell c -> throw new IllegalStateException("a fused cell sends nothing");
        };
    }

    static String sqlOf(TestPlan.Side side) {
        return switch (side) {
            case TestPlan.Side.Rows r -> r.result().sql().statement();
            case TestPlan.Side.KeyedRows k -> k.keyed().keys().statement() + " ;; " + k.keyed().body().statement();
            case TestPlan.Side.Printed p -> sqlOf(p.operand());
            case TestPlan.Side.Constant c -> "const" + c.cells();
            case TestPlan.Side.FusedCell c -> "fused";
        };
    }

    private static final java.util.regex.Pattern ALIAS = java.util.regex.Pattern.compile("\\b([A-Za-z_]+?)(\\d+)\\b");

    /** {@code sql} with each generated name ({@code _tds2}, {@code t8}, {@code __s5}) renumbered by its first
     *  appearance per prefix: two statements that differ only in their counters read the same. */
    static String aliases(String sql) {
        java.util.regex.Matcher m = ALIAS.matcher(sql);
        Map<String, Map<String, Integer>> seen = new java.util.HashMap<>();
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            Map<String, Integer> byNumber = seen.computeIfAbsent(m.group(1), k -> new java.util.HashMap<>());
            int n = byNumber.computeIfAbsent(m.group(2), k -> byNumber.size());
            m.appendReplacement(out, java.util.regex.Matcher.quoteReplacement(m.group(1) + "#" + n));
        }
        m.appendTail(out);
        return out.toString();
    }

    private static String message(Exception e) {
        String m = e.getMessage();
        return m == null ? "" : m;
    }

    // ---- comparison ---------------------------------------------------------------------------------------------

    /** The columns compared: every one whose name does not start with "__" (an ordinal, an identity lane's). */
    private static List<Integer> kept(Rows r) {
        List<Integer> out = new ArrayList<>();
        for (int i = 0; i < r.columns().size(); i++) {
            String n = r.columns().get(i).name();
            if (!n.startsWith("__") || n.equals("__o")) {
                out.add(i);
            }
        }
        return out;
    }

    private static List<List<String>> cells(Rows r, boolean byValue) {
        return cells(r, byValue, true);
    }

    /** The rows' cells spelled; {@code synthetic} false drops every map key starting with "__" (an identity lane's
     *  id, a type tag, a canon text), at any depth. */
    private static List<List<String>> cells(Rows r, boolean byValue, boolean synthetic) {
        List<Integer> kept = kept(r);
        List<List<String>> out = new ArrayList<>(r.rows().size());
        for (List<Object> row : r.rows()) {
            List<String> cells = new ArrayList<>(kept.size());
            for (int i : kept) {
                cells.add(i < row.size() ? spell(synthetic ? row.get(i) : unsynthetic(row.get(i)), byValue)
                        : "<missing>");
            }
            out.add(cells);
        }
        return out;
    }

    private static @Nullable Object unsynthetic(@Nullable Object cell) {
        if (cell instanceof Map<?, ?> m) {
            java.util.TreeMap<String, Object> out = new java.util.TreeMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                String k = String.valueOf(e.getKey());
                if (!k.startsWith("__")) {
                    out.put(k, unsynthetic(e.getValue()));
                }
            }
            return out;
        }
        if (cell instanceof List<?> l) {
            List<Object> out = new ArrayList<>(l.size());
            for (Object o : l) {
                out.add(unsynthetic(o));
            }
            return out;
        }
        return cell;
    }

    private static String spell(@Nullable Object cell, boolean byValue) {
        if (cell == null) {
            return "<null>";
        }
        if (byValue) {
            BigDecimal n = number(cell);
            if (n != null) {
                return n.signum() == 0 ? "0" : n.stripTrailingZeros().toPlainString();
            }
            if (cell instanceof String s) {
                String t = s.trim();
                if ((t.startsWith("{") || t.startsWith("[")) && t.length() > 1) {
                    try {
                        return "json:" + canon(com.legend.json.Json.parse(t));
                    } catch (RuntimeException e) {
                        return s;
                    }
                }
            }
        }
        if (cell instanceof byte[] b) {
            return java.util.HexFormat.of().formatHex(b);
        }
        return String.valueOf(cell);
    }

    /** A JSON value's canonical text: an object's keys sorted, a number by its value. */
    private static String canon(com.legend.json.Json.Node n) {
        return switch (n) {
            case com.legend.json.Json.Obj o -> {
                java.util.TreeMap<String, String> sorted = new java.util.TreeMap<>();
                o.fields().forEach((k, v) -> sorted.put(k, canon(v)));
                StringBuilder b = new StringBuilder("{");
                sorted.forEach((k, v) -> b.append('"').append(k).append("\":").append(v).append(','));
                yield b.append('}').toString();
            }
            case com.legend.json.Json.Arr a -> {
                List<String> items = new ArrayList<>();
                for (com.legend.json.Json.Node i : a.items()) {
                    items.add(canon(i));
                }
                yield items.toString();
            }
            case com.legend.json.Json.Str s -> "\"" + s.value() + "\"";
            case com.legend.json.Json.Num x -> x.isInteger() ? String.valueOf(x.longValue())
                    : BigDecimal.valueOf(x.doubleValue()).stripTrailingZeros().toPlainString();
            case com.legend.json.Json.Bool x -> String.valueOf(x.value());
            case com.legend.json.Json.Null x -> "null";
        };
    }

    private static @Nullable BigDecimal number(Object cell) {
        try {
            return switch (cell) {
                case BigDecimal d -> d;
                case Double d -> d.isNaN() || d.isInfinite() ? null : BigDecimal.valueOf(d);
                case Float d -> d.isNaN() || d.isInfinite() ? null : BigDecimal.valueOf(d.doubleValue());
                case Long l -> BigDecimal.valueOf(l);
                case Integer l -> BigDecimal.valueOf(l);
                case Short l -> BigDecimal.valueOf(l);
                case java.math.BigInteger l -> new BigDecimal(l);
                case String s -> s.matches("-?\\d+(\\.\\d+)?([eE][-+]?\\d+)?") ? new BigDecimal(s) : null;
                default -> null;
            };
        } catch (RuntimeException e) {
            return null;
        }
    }

    static String compare(Rows lane, Rows product) {
        List<List<String>> l = cells(lane, false);
        List<List<String>> p = cells(product, false);
        String cols = kept(lane).size() == kept(product).size() ? "" : "(cols " + kept(lane).size() + "/"
                + kept(product).size() + ")";
        if (l.equals(p)) {
            return "same" + cols;
        }
        if (multiset(l).equals(multiset(p))) {
            return "same-unordered" + cols;
        }
        List<List<String>> lv = cells(lane, true);
        List<List<String>> pv = cells(product, true);
        if (lv.equals(pv)) {
            return "same-by-value" + cols;
        }
        if (multiset(lv).equals(multiset(pv))) {
            return "same-by-value-unordered" + cols;
        }
        List<List<String>> ls = cells(lane, false, false);
        List<List<String>> ps = cells(product, false, false);
        if (ls.equals(ps)) {
            return "same-but-synthetic" + cols;
        }
        if (multiset(ls).equals(multiset(ps))) {
            return "same-but-synthetic-unordered" + cols;
        }
        List<List<String>> lsv = cells(lane, true, false);
        List<List<String>> psv = cells(product, true, false);
        if (multiset(lsv).equals(multiset(psv))) {
            return "same-but-synthetic-by-value" + cols;
        }
        // a row of no value (every cell null) against no row: an empty value spelled two ways
        List<List<String>> ln = lv.stream().filter(r -> !r.stream().allMatch("<null>"::equals)).toList();
        List<List<String>> pn = pv.stream().filter(r -> !r.stream().allMatch("<null>"::equals)).toList();
        if ((ln.size() != lv.size() || pn.size() != pv.size()) && multiset(ln).equals(multiset(pn))) {
            return "same-null-as-empty" + cols;
        }
        // a graph's one JSON array cell against the product's objects one per row
        if (lv.size() == 1 && lv.get(0).size() == 1 && pv.stream().allMatch(r -> r.size() == 1)) {
            String one = lv.get(0).get(0);
            String joined = "[" + String.join(",", product.rows().stream().map(r -> String.valueOf(r.get(kept(product)
                    .get(0)))).toList()) + "]";
            if (one.startsWith("json:")) {
                try {
                    com.legend.json.Json.Node an = com.legend.json.Json.parse(String.valueOf(lane.rows().get(0)
                            .get(kept(lane).get(0))));
                    com.legend.json.Json.Node bn = com.legend.json.Json.parse(joined);
                    if (canon(an).equals(canon(bn))) {
                        return "same-as-json" + cols;
                    }
                    if (an instanceof com.legend.json.Json.Arr aa && bn instanceof com.legend.json.Json.Arr ba) {
                        Map<String, Integer> am = new java.util.HashMap<>();
                        Map<String, Integer> bm = new java.util.HashMap<>();
                        aa.items().forEach(i -> am.merge(canon(i), 1, Integer::sum));
                        ba.items().forEach(i -> bm.merge(canon(i), 1, Integer::sum));
                        if (am.equals(bm)) {
                            return "same-as-json-unordered" + cols;
                        }
                    }
                } catch (RuntimeException e) {
                    // not JSON
                }
            }
        }
        return "different" + cols;
    }

    private static Map<List<String>, Integer> multiset(List<List<String>> rows) {
        Map<List<String>, Integer> out = new java.util.HashMap<>();
        for (List<String> r : rows) {
            out.merge(r, 1, Integer::sum);
        }
        return out;
    }

    private static String render(Rows r) {
        StringBuilder b = new StringBuilder();
        List<String> names = new ArrayList<>();
        for (ExecutionPlan.Column c : r.columns()) {
            names.add(c.name() + ":" + c.type());
        }
        b.append(names).append(' ').append(r.rows().size()).append("r ");
        int n = 0;
        for (List<Object> row : r.rows()) {
            if (n++ >= 8) {
                b.append("...");
                break;
            }
            List<String> cells = new ArrayList<>();
            for (Object o : row) {
                cells.add(o == null ? "<null>" : o.getClass().getSimpleName() + ":" + spell(o, false));
            }
            b.append(cells);
        }
        return b.toString();
    }
}
