// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparity;

import com.legend.ExecuteOptions;
import com.legend.TestExecution;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.database.PlanStyle;
import com.legend.lowering.EditionTable;
import com.legend.lowering.NamedRule;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.planner.Edition;
import com.legend.platform.Feature;
import com.legend.sql.dialect.SqlDialect;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * THE PROOF THAT A COMPATIBILITY DOOR WRITES NO PRESENTATION SQL (A10 of step 8, part B, round 1; the user, 2026-11-30:
 * "Is there some helpful/useful guard we can have after A to prove no presentation sql?", then "yes A10 in round 1").
 * Planning only, no database: a test body as the door admits it is planned twice, in the door's style and in the
 * product's, and the statements the two plans send are compared.
 *
 * <p>THE PROGRAM IS HELD FIXED. The door's body -- admitted by the test-body door, each print at an assert's argument
 * taken off by the print door, each comparison across types answered under the door's setting -- is the one typed
 * program both plans read: the product's plan reads it through a query typed under lite's own setting
 * ({@code TypedQuery.withBody}), so the product's planner accepts it, and the functions the program reaches are typed
 * under each door's setting as each plan reaches them. What differs between the two plans is the door's planning alone:
 * its style (its dialects, forms and facets) and its edition (its table, its stamps). The body-level rewrites are typed
 * programs, each a register row, and write no SQL of their own: a print taken off is planned as its operand on both
 * sides.
 *
 * <p>THE DOOR MAY SEND LESS, NEVER MORE. A door whose statements are each one the product's plan sends, in order, writes
 * no SQL of its own ({@link Verdict#FEWER}): what it leaves out it does in Java at the edge (a SQL text legend-engine's
 * tests compare is judged there, not by a statement). Every comparison below asks this, not equality.
 *
 * <p>A DIFFERENCE IS EXPLAINED ONLY BY THE DOOR'S EDITION. Where the two plans' statements differ, the difference is
 * attributed to the parts of the door's style that write it: the body is planned again in the door's style with
 * parts of it answering as the product's style answers -- its dialect, its graph keys' spelling, its judging of
 * upstream's SQL text, its trace cell, each two-form it is asked for ({@code form:<kind>}), its edition (the stamps it
 * puts on the program and the table it hands the lowering) and its table's rows alone. With every part the product's,
 * the plan must be the product's (else the body is UNEXPLAINED "beyond the style"); then each part is given back to
 * the door in turn, the door's own parts first and its edition last, and kept only where the plan stops being the
 * product's without it. A body whose difference needs nothing but the edition and its rows is EXPLAINED, the rows its
 * table named and the checks it left out recorded as the plan asked them ({@code EditionTable.lowersAs} answering a
 * {@link NamedRule}, {@code checks} answering false); one that needs any other part is UNEXPLAINED -- SQL the door's
 * style writes that its edition does not name: a finding, with the parts that write it.
 *
 * <p>The observers wrap the door's style; a wrapped style is not the edge's by identity ({@code PureText.isEdgeStyle}),
 * so each body's observed plan is checked to send the door's own statements, and a body whose observation moved them
 * is reported as such ({@link Verdict#OBSERVER_MOVED}), never counted as proved.
 */
public final class DoorParity {

    private DoorParity() {
    }

    /** A body's verdict. */
    public enum Verdict {
        /** The door's plan sends the product's statements. */
        IDENTICAL,
        /** The door sends fewer statements, each of them one the product's plan sends, in order: work the product does
         *  in a statement the door does in Java at the edge (a SQL text judged there), and nothing the door writes. */
        FEWER,
        /** They differ, and the door's edition (its stamps, its table's rows) accounts for the difference. */
        EXPLAINED,
        /** They differ where no row of the door's table is asked: SQL the door writes that no row names. */
        UNEXPLAINED,
        /** The door's planning refuses the body (the door's own refusal, a body neither runs). */
        DOOR_REFUSES,
        /** The product's planning refuses the door's body, the door's plans it: reported, not proved either way. */
        PRODUCT_REFUSES,
        /** The observed plan does not send the door's statements: the observation perturbed the plan. */
        OBSERVER_MOVED
    }

    /** One body's comparison: its verdict, what explains a difference, and the two plans' statements where they
     *  differ (empty where they do not). */
    public record Result(String test, Verdict verdict, List<String> explanations, List<String> door,
            List<String> product, String note) {

        /** The result's line in a findings file: the test, its verdict, its explanations. */
        public String line() {
            String n = note.replace('\n', ' ').replace('\t', ' ');
            return test + "\t" + verdict + "\t" + String.join(",", explanations)
                    + (n.isEmpty() ? "" : "\t" + (n.length() > 160 ? n.substring(0, 160) + "..." : n));
        }
    }

    /**
     * {@code door}, a body as the door admitted it, planned in the door's options and in the product's.
     *
     * @param test     the body's test, for the result
     * @param door     the body as the door admitted it, typed under the door's comparison setting
     * @param product  the same model and text typed under lite's own setting (nothing read yet): its body is replaced
     *                 by the door's
     * @param runtime  the runtime both plans name
     * @param doorOptions    the door's options (its style)
     * @param productOptions the product's options (the product's style), the same judge as the door's
     */
    public static Result compare(String test, TypedQuery door, TypedQuery product, @Nullable String runtime,
            ExecuteOptions doorOptions, ExecuteOptions productOptions) {
        List<String> doorSql;
        try {
            TestPlan doorPlan = TestExecution.planBody(door, runtime, doorOptions);
            if (Boolean.getBoolean("doorparity.dump")) {
                // a debugging aid: the door's plan as JSON
                System.out.println("DOOR PLAN " + test + "\n" + com.legend.testexecutionplan.TestPlanJson.write(doorPlan));
            }
            doorSql = statements(doorPlan);
        } catch (RuntimeException e) {
            return new Result(test, Verdict.DOOR_REFUSES, List.of(), List.of(), List.of(), refusal(e));
        }
        List<String> productSql;
        try {
            productSql = statements(TestExecution.planBody(product.withBody(door.body()), runtime, productOptions));
        } catch (RuntimeException e) {
            return new Result(test, Verdict.PRODUCT_REFUSES, List.of(), List.of(), List.of(), refusal(e));
        }
        if (doorSql.equals(productSql)) {
            return new Result(test, Verdict.IDENTICAL, List.of(), List.of(), List.of(), "");
        }
        if (writesNothingMore(doorSql, productSql)) {
            return new Result(test, Verdict.FEWER, List.of(), List.of(), List.of(),
                    doorSql.size() + " of the product's " + productSql.size() + " statements");
        }
        PlanStyle style = doorOptions.planning().style();
        // the door's plan observed: the forms its style is asked for, each row its table names and each check it
        // leaves out
        Observed observed = new Observed(style, Set.of());
        List<String> observedSql;
        try {
            observedSql = statements(TestExecution.planBody(door, runtime, doorOptions.withStyle(observed)));
        } catch (RuntimeException e) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorSql, productSql, refusal(e));
        }
        if (!observedSql.equals(doorSql)) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorSql, observedSql,
                    "the observed plan sends other statements than the door's (the product's column holds the"
                            + " observed plan's)");
        }
        // every part of the door's style the plan reads, each of which can be given the product's answer instead
        List<String> parts = new ArrayList<>(List.of(DIALECT, GRAPH_KEYS, ENGINE_TEXT, TRACE_CELL));
        parts.addAll(observed.forms);
        parts.add(EDITION);
        parts.add(ROWS);
        List<String> allProduct = plannedOrRefused(door, runtime, doorOptions, style, Set.copyOf(parts));
        if (!writesNothingMore(allProduct, productSql)) {
            return new Result(test, Verdict.UNEXPLAINED, List.copyOf(observed.asked), doorSql, productSql,
                    "beyond the style: the door's plan with every part of its style the product's still differs: "
                            + firstDifference(allProduct, productSql));
        }
        // the parts the difference needs: each dropped where the plan is the product's without it, the door's own
        // parts first and its edition (its stamps, its table's rows) last, so they are kept only where needed
        Set<String> needed = new java.util.LinkedHashSet<>(parts);
        for (String part : parts) {
            Set<String> without = new java.util.LinkedHashSet<>(needed);
            without.remove(part);
            if (writesNothingMore(plannedOrRefused(door, runtime, doorOptions, style, without), productSql)) {
                needed = without;
            }
        }
        List<String> explanations = new ArrayList<>(needed);
        if (needed.contains(ROWS)) {
            explanations.addAll(observed.asked);
        }
        boolean edition = needed.stream().allMatch(p -> p.equals(EDITION) || p.equals(ROWS));
        return new Result(test, edition ? Verdict.EXPLAINED : Verdict.UNEXPLAINED, explanations, doorSql, productSql,
                edition ? "" : "the style's own parts write it: " + needed);
    }

    /** The parts of a door's style: its dialect, its graph keys' spelling, its judging of upstream's SQL text, its trace
     *  cell, its edition (the stamps and the table), its table's rows alone, and each two-form it is asked for
     *  ({@code form:<kind>}). */
    static final String DIALECT = "dialect";
    static final String GRAPH_KEYS = "graphKeys";
    static final String ENGINE_TEXT = "engineText";
    static final String TRACE_CELL = "traceCell";
    static final String EDITION = "edition";
    static final String ROWS = "rows";

    /** The door's plan with each part in {@code product} given the product's answer; a refusal as one statement. */
    private static List<String> plannedOrRefused(TypedQuery door, @Nullable String runtime, ExecuteOptions options,
            PlanStyle style, Set<String> product) {
        try {
            return statements(TestExecution.planBody(door, runtime, options.withStyle(new Observed(style, product))));
        } catch (RuntimeException e) {
            return List.of("<refused: " + refusal(e) + ">");
        }
    }

    /** Whether {@code door}'s statements are each one of {@code product}'s, in order: the door writes no statement the
     *  product's plan does not send (it may send fewer: work done in Java at the edge). */
    static boolean writesNothingMore(List<String> door, List<String> product) {
        int at = 0;
        for (String statement : door) {
            while (at < product.size() && !product.get(at).equals(statement)) {
                at++;
            }
            if (at == product.size()) {
                return false;
            }
            at++;
        }
        return true;
    }

    /** Where two plans' statements first differ, each side's statement there cut short. */
    public static String firstDifference(List<String> a, List<String> b) {
        for (int i = 0; i < Math.max(a.size(), b.size()); i++) {
            String x = i < a.size() ? a.get(i) : "<none>";
            String y = i < b.size() ? b.get(i) : "<none>";
            if (!x.equals(y)) {
                int at = 0;
                while (at < Math.min(x.length(), y.length()) && x.charAt(at) == y.charAt(at)) {
                    at++;
                }
                int from = Math.max(0, at - 40);
                return "statement " + i + " at " + at + ": "
                        + x.substring(from, Math.min(x.length(), at + 80)).replace('\n', ' ') + " | "
                        + y.substring(from, Math.min(y.length(), at + 80)).replace('\n', ' ');
            }
        }
        return "";
    }

    /** A refusal's class and its first line. */
    private static String refusal(RuntimeException e) {
        String m = String.valueOf(e.getMessage());
        int nl = m.indexOf('\n');
        return e.getClass().getSimpleName() + ": " + (nl < 0 ? m : m.substring(0, nl));
    }

    /** Every statement a test plan's steps send, in the order its JSON holds them (a load's data is no statement).
     *  The plan's extensions are not read: they are the edge's hearing of a verdict (an appeal's rows leg re-reads a
     *  side the product planned, on a failed verdict alone, at the edge's style alone: {@code SqlTextVerdicts.appeals}),
     *  which the product's plan has no place for. */
    public static List<String> statements(TestPlan plan) {
        List<String> out = new ArrayList<>();
        com.legend.json.Json.Node json = com.legend.json.Json.parse(com.legend.testexecutionplan.TestPlanJson.write(plan));
        if (json instanceof com.legend.json.Json.Obj o) {
            for (java.util.Map.Entry<String, com.legend.json.Json.Node> e : o.fields().entrySet()) {
                if (!e.getKey().equals("extensions")) {
                    statements(e.getValue(), out);
                }
            }
        } else {
            statements(json, out);
        }
        return out;
    }

    private static void statements(com.legend.json.Json.Node n, List<String> out) {
        if (n instanceof com.legend.json.Json.Obj o) {
            for (java.util.Map.Entry<String, com.legend.json.Json.Node> e : o.fields().entrySet()) {
                if (e.getKey().equals("statement") && e.getValue() instanceof com.legend.json.Json.Str s) {
                    out.add(s.value());
                } else {
                    statements(e.getValue(), out);
                }
            }
        } else if (n instanceof com.legend.json.Json.Arr a) {
            for (com.legend.json.Json.Node item : a.items()) {
                statements(item, out);
            }
        }
    }

    /** A door's style, observed: everything its own but each part named in {@code product}, which answers as the
     *  product's style does; the forms it is asked for and the rows and checks its table answers are recorded. */
    private static final class Observed implements PlanStyle {
        private final PlanStyle base;
        private final Set<String> product;
        final Set<String> asked = new TreeSet<>();
        final Set<String> forms = new TreeSet<>();

        Observed(PlanStyle base, Set<String> product) {
            this.base = base;
            this.product = product;
        }

        @Override
        public SqlDialect dialect(DatabaseType type) {
            return product.contains(DIALECT) ? PlanStyle.PRODUCT.dialect(type) : base.dialect(type);
        }

        @Override
        public @Nullable TraceCell traceCell() {
            return product.contains(TRACE_CELL) ? PlanStyle.PRODUCT.traceCell() : base.traceCell();
        }

        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            if (kind == Edition.class) {
                // the product's edition in its stamps and its table, the door's comparison setting kept (the body was
                // typed under it, and the planner refuses a body planned under another's)
                return kind.cast(new Watched((Edition) base.twoForm(kind, productForm), (Edition) productForm, this));
            }
            String part = "form:" + kind.getSimpleName();
            forms.add(part);
            return product.contains(part) ? productForm : base.twoForm(kind, productForm);
        }

        @Override
        public String graphKeyDate(String written) {
            return product.contains(GRAPH_KEYS) ? PlanStyle.PRODUCT.graphKeyDate(written) : base.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return product.contains(GRAPH_KEYS) ? PlanStyle.PRODUCT.graphKeyString(value)
                    : base.graphKeyString(value);
        }

        @Override
        public <F> F facet(Class<F> kind) {
            return base.facet(kind);
        }

        @Override
        public boolean judgesEngineText() {
            return product.contains(ENGINE_TEXT) ? PlanStyle.PRODUCT.judgesEngineText() : base.judgesEngineText();
        }

        @Override
        public <F> F facet(Class<F> kind, java.util.function.Supplier<? extends RuntimeException> refusal) {
            return base.facet(kind, refusal);
        }
    }

    /** An edition: the door's ({@code base}), or where the product's edition is asked for ({@link #EDITION}) the
     *  product's ({@code lite}) in all but its comparison setting, which stays the door's; its table observed. */
    private record Watched(Edition base, Edition lite, Observed by) implements Edition {

        private Edition answering() {
            return by.product.contains(EDITION) ? lite : base;
        }

        @Override
        public boolean stampsOutsideStore() {
            return answering().stampsOutsideStore();
        }

        @Override
        public boolean stampsTestBodies() {
            return answering().stampsTestBodies();
        }

        @Override
        public boolean constraintsOutsideStore() {
            return answering().constraintsOutsideStore();
        }

        @Override
        public boolean transformsOutsideStore(boolean fetchesAGraph, boolean chained) {
            return answering().transformsOutsideStore(fetchesAGraph, chained);
        }

        @Override
        public Set<Feature> writtenFlagsRead() {
            return answering().writtenFlagsRead();
        }

        @Override
        public com.legend.compiler.spec.CrossTypeRule setting() {
            return base.setting();
        }

        @Override
        public boolean rowsByDatabase() {
            return answering().rowsByDatabase();
        }

        @Override
        public EditionTable table(@Nullable DatabaseType database) {
            EditionTable table = answering().table(database);
            return new EditionTable() {
                @Override
                public @Nullable NamedRule lowersAs(TypedNativeCall call, Set<Feature> features) {
                    NamedRule rule = table.lowersAs(call, features);
                    if (by.product.contains(ROWS)) {
                        return null;
                    }
                    if (rule != null) {
                        by.asked.add("row:" + rule);
                    }
                    return rule;
                }

                @Override
                public boolean checks(com.legend.sql.RaiseKind kind, @Nullable TypedNativeCall call) {
                    boolean checks = table.checks(kind, call);
                    if (by.product.contains(ROWS)) {
                        return true;
                    }
                    if (!checks) {
                        by.asked.add("unchecked:" + kind);
                    }
                    return checks;
                }

                @Override
                public String emptyCellWord() {
                    return table.emptyCellWord();
                }
            };
        }
    }
}
