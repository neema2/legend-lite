// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparity;

import com.legend.ExecuteOptions;
import com.legend.TestExecution;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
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
 * <p>A DIFFERENCE IS EXPLAINED ONLY BY THE DOOR'S NAMED ROWS. Where the two plans' statements differ, the body is
 * planned once more in the door's style with its edition's table emptied (no row, every check written): if that plan's
 * statements are the product's, the difference is exactly the rows the door's table named, recorded as the plan asked
 * them ({@code EditionTable.lowersAs} answering a {@link NamedRule}, {@code checks} answering false). A body that
 * differs still where the table is emptied is EXPLAINED only where it calls one of the doors' own comparison functions
 * ({@code Pure.DOORS_COMPARISONS}), whose lowering reads the door's stamp; anything else is UNEXPLAINED -- SQL the
 * door's style writes that no row names: a finding.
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
        /** They differ, and the door's named rows (or its comparison functions) account for the difference. */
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
            return test + "\t" + verdict + "\t" + String.join(",", explanations)
                    + (note.isEmpty() ? "" : "\t" + note.replace('\n', ' ').replace('\t', ' '));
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
        PlanStyle style = doorOptions.planning().style();
        // the door's plan observed: each row its table names and each check it leaves out, as the plan asks them
        Observed observed = new Observed(style, false);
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
        List<String> explanations = new ArrayList<>(observed.asked);
        // the door's plan with its table emptied: the door's style and stamps, no row
        List<String> emptied;
        try {
            emptied = statements(TestExecution.planBody(door, runtime, doorOptions.withStyle(new Observed(style, true))));
        } catch (RuntimeException e) {
            emptied = List.of("<refused: " + refusal(e) + ">");
        }
        if (!explanations.isEmpty() && emptied.equals(productSql)) {
            return new Result(test, Verdict.EXPLAINED, explanations, doorSql, productSql, "");
        }
        Set<String> doorFunctions = new TreeSet<>();
        for (TypedSpec s : door.body()) {
            doorComparisons(s, doorFunctions);
        }
        if (!doorFunctions.isEmpty()) {
            for (String f : doorFunctions) {
                explanations.add("fn:" + f.substring(f.lastIndexOf(':') + 1));
            }
            return new Result(test, Verdict.EXPLAINED, explanations, doorSql, productSql,
                    explanations.size() > doorFunctions.size() ? "rows and a door comparison" : "a door comparison");
        }
        return new Result(test, Verdict.UNEXPLAINED, explanations, doorSql, productSql,
                explanations.isEmpty() ? "" : "rows asked, but the plan with them emptied still differs");
    }

    /** A refusal's class and its first line. */
    private static String refusal(RuntimeException e) {
        String m = String.valueOf(e.getMessage());
        int nl = m.indexOf('\n');
        return e.getClass().getSimpleName() + ": " + (nl < 0 ? m : m.substring(0, nl));
    }

    /** Each call in {@code n} to one of the doors' own comparison functions. */
    private static void doorComparisons(TypedSpec n, Set<String> into) {
        String name = n instanceof TypedNativeCall c ? c.callee().qualifiedName()
                : n instanceof TypedUserCall u ? u.callee().qualifiedName() : null;
        if (name != null && com.legend.builtin.Pure.DOORS_COMPARISONS.contains(name)) {
            into.add(name);
        }
        for (TypedSpec k : n.children()) {
            doorComparisons(k, into);
        }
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

    /** A door's style, observed: everything its own, but the planner handed its edition through {@link Watched},
     *  whose table records what it is asked (or, {@code emptied}, names no row and leaves out no check). */
    private static final class Observed implements PlanStyle {
        private final PlanStyle base;
        private final boolean emptied;
        final Set<String> asked = new TreeSet<>();

        Observed(PlanStyle base, boolean emptied) {
            this.base = base;
            this.emptied = emptied;
        }

        @Override
        public SqlDialect dialect(DatabaseType type) {
            return base.dialect(type);
        }

        @Override
        public @Nullable TraceCell traceCell() {
            return base.traceCell();
        }

        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            F form = base.twoForm(kind, productForm);
            return kind == Edition.class ? kind.cast(new Watched((Edition) form, this)) : form;
        }

        @Override
        public String graphKeyDate(String written) {
            return base.graphKeyDate(written);
        }

        @Override
        public String graphKeyString(String value) {
            return base.graphKeyString(value);
        }

        @Override
        public <F> F facet(Class<F> kind) {
            return base.facet(kind);
        }

        @Override
        public boolean judgesEngineText() {
            return base.judgesEngineText();
        }

        @Override
        public <F> F facet(Class<F> kind, java.util.function.Supplier<? extends RuntimeException> refusal) {
            return base.facet(kind, refusal);
        }
    }

    /** An edition, its every answer the base's but its table's, which is observed. */
    private record Watched(Edition base, Observed by) implements Edition {

        @Override
        public boolean stampsOutsideStore() {
            return base.stampsOutsideStore();
        }

        @Override
        public boolean stampsTestBodies() {
            return base.stampsTestBodies();
        }

        @Override
        public boolean constraintsOutsideStore() {
            return base.constraintsOutsideStore();
        }

        @Override
        public boolean transformsOutsideStore(boolean fetchesAGraph, boolean chained) {
            return base.transformsOutsideStore(fetchesAGraph, chained);
        }

        @Override
        public Set<Feature> writtenFlagsRead() {
            return base.writtenFlagsRead();
        }

        @Override
        public com.legend.compiler.spec.CrossTypeRule setting() {
            return base.setting();
        }

        @Override
        public boolean rowsByDatabase() {
            return base.rowsByDatabase();
        }

        @Override
        public EditionTable table(@Nullable DatabaseType database) {
            EditionTable table = base.table(database);
            return new EditionTable() {
                @Override
                public @Nullable NamedRule lowersAs(TypedNativeCall call, Set<Feature> features) {
                    NamedRule rule = table.lowersAs(call, features);
                    if (by.emptied) {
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
                    if (by.emptied) {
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
