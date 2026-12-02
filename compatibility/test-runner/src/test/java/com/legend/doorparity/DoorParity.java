// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparity;

import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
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
 * A COMPATIBILITY DOOR'S PLANS COMPARED WITH THE PRODUCT'S (A10 of step 8, part B, round 1; the user, 2026-11-30: "Is
 * there some helpful/useful guard we can have after A to prove no presentation sql?", then "yes A10 in round 1"): every
 * door-versus-product plan difference attributed to a named part of the door's style and pinned. Not a proof that the
 * door writes no presentation SQL: the unexplained differences are findings (BURNDOWN's A10), and its gaps are named
 * there (a facet's SQL compared door to door where the product refuses; a second leak through a part already named).
 * Planning only, no database: a test body as the door admits it is planned in the door's style and in the product's,
 * and the two test plans are compared WHOLE -- every field of the plan's JSON, its statements, its loads (their SQL,
 * their prepares, a delivery's statements and seed rows), each slot's binding, a constant node's cells -- but the
 * fields {@link #UNCOMPARED} names, each with its reason.
 *
 * <p>THE PROGRAM IS HELD FIXED. The door's body -- admitted by the test-body door, each print at an assert's argument
 * taken off by the print door, each comparison across types answered under the door's setting -- is the one typed
 * program both plans read: the product's plan reads it through a query typed under lite's own setting
 * ({@code TypedQuery.withBody}), so the product's planner accepts it. What differs between the two plans is the door's
 * planning alone: its style (its dialects, forms and facets) and its edition (its table, its stamps). Where the
 * product's planner refuses the door's body (a function it reaches typed under lite's strict setting), the door's own
 * query is planned with every part of its style answering as the product's style does ({@link #ALL}), and the door is
 * compared with that.
 *
 * <p>A DIFFERENCE IS EXPLAINED ONLY BY THE DOOR'S EDITION, and the rule asks no order. The body is planned again with
 * parts of the door's style answering as the product's style answers -- its dialect, its graph keys' spelling, its
 * judging of upstream's SQL text, its trace cell, each two-form it is asked for ({@code form:<kind>}), its edition (its
 * stamps and its table) and its table's rows alone. The body is EXPLAINED only where (a) with every one of the door's
 * own parts the product's and its edition the door's, the plan is the door's exactly, and (b) with every part the
 * product's, the plan is the product's; where its table's rows are not needed for (a) it is {@link Verdict#STAMPS}.
 * Otherwise each part whose product answer alone moves the door's plan is named, and the body is FEWER (the door's
 * statements are each one the product's sends, in order: the door writes no SQL of its own and does the rest in Java)
 * or UNEXPLAINED (a finding: SQL the door's style writes that its edition does not name). The parts named are held
 * with the body, so a leak through a part NOT named yet moves its pin; a second leak through a part already named does
 * not (the pins hold the part's name, not its SQL: a gap, BURNDOWN's A10).
 *
 * <p>The observers wrap the door's style; each body's observed plan is checked to be the door's own, and a body whose
 * observation moved it is reported as such ({@link Verdict#OBSERVER_MOVED}), never counted as proved. (Until
 * 2026-12-02 a wrapped style was not the edge's by identity, {@code PureText.isEdgeStyle}, so an engine-text assert's
 * appeal was not planned under an observer; the one-edition program's L8 deleted that identity gate with census C09:
 * the arm is the run's options', installed by the door, and the {@link #ENGINE_TEXT} part leaves it out.)
 */
public final class DoorParity {

    private DoorParity() {
    }

    /** The plan JSON's fields not compared, each with its reason:
     *  <ul>
     *    <li>{@code extensions}: the edge's hearing of a verdict (an appeal's rows leg re-reads a side the product
     *        planned, on a failed verdict alone, at the edge's style alone, {@code SqlTextVerdicts.appeals}): the
     *        product's plan has no place for it. Recorded as a gap in BURNDOWN's A10.</li>
     *    <li>{@code appeal}: an edge-judged verdict's appeal number ({@code HostJson}), its key into the extensions
     *        above, written at the edge's style alone.</li>
     *    <li>{@code settings}: the target's session settings, one per lane and not per body (on H2 the door's are
     *        legend-engine's, {@code MODE=LEGACY}, the product's lite's, {@code REGULAR}: {@code EngineDatabaseSettings},
     *        the SETTINGS kind of {@code ArchitectureTest.EDGE_SQL}); compared once, by the lane's own runs, and
     *        recorded as one finding in BURNDOWN's A10, not body by body, where it would mask every other
     *        difference.</li>
     *    <li>{@code equality}: the equality function the body's code compares by, a fact of the body's plan, the
     *        function the type-checker chose for the edition its code was typed in, which the host judge implements
     *        (the one-edition program's P7, reworked in its L3, 2026-12-02; until then the style's form
     *        {@code HostForms.exactNumbersByValue}, a part this comparison named): one per door, as {@code settings}
     *        is one per lane, so not body by body, where it would mask every other difference; the body itself is
     *        typed once, under the door's edition, and both plans read it.</li>
     *  </ul> */
    public static final Set<String> UNCOMPARED = Set.of("extensions", "appeal", "settings", "equality");

    /** A body's verdict. */
    public enum Verdict {
        /** The door's plan is the product's. */
        IDENTICAL,
        /** The door's statements are each one the product's plan sends, in order, and fewer: work the product does in a
         *  statement the door does in Java at the edge (a SQL text judged there). Attributed and held. */
        FEWER,
        /** The door's edition (its stamps, its table's rows) accounts for the whole difference. */
        EXPLAINED,
        /** The door's edition accounts for the whole difference with no row of its table: its stamps alone. */
        STAMPS,
        /** A difference the door's edition does not account for: SQL the door's style writes. A finding. */
        UNEXPLAINED,
        /** The door's planning refuses the body. */
        DOOR_REFUSES,
        /** Neither the product's planning of the door's body nor the door's query in the product's style plans it. */
        PRODUCT_REFUSES,
        /** The observed plan is not the door's: the observation perturbed the plan. */
        OBSERVER_MOVED
    }

    /** One body's comparison: its verdict, the parts (and rows) that account for a difference, the two plans' first
     *  differing texts (each cut to the difference; empty where they do not differ), and a note. */
    public record Result(String test, Verdict verdict, List<String> explanations, List<String> door,
            List<String> product, String note) {

        public Result {
            // only the first difference is kept, cut short: a corpus run holds every result (a plan's texts hold its
            // seed rows; holding them all ran out of memory, 2026-12-01)
            int i = 0;
            while (i < door.size() && i < product.size() && door.get(i).equals(product.get(i))) {
                i++;
            }
            String d = i < door.size() ? door.get(i) : null;
            String p = i < product.size() ? product.get(i) : null;
            door = d == null ? List.of() : List.of(cut(d, p == null ? "" : p));
            product = p == null ? List.of() : List.of(cut(p, d == null ? "" : d));
        }

        /** The result's line in a pins file: the test, its verdict, its explanations, its note cut short. */
        public String line() {
            String n = note.replace('\n', ' ').replace('\t', ' ');
            return test + "\t" + verdict + "\t" + String.join(",", explanations)
                    + (n.isEmpty() ? "" : "\t" + (n.length() > 160 ? n.substring(0, 160) + "..." : n));
        }
    }

    /** A plan as compared: its JSON with the uncompared fields taken out, and its string fields in order (the
     *  statements, the loads' SQL, the bindings, the cells), the texts a door could write. */
    record Planned(String json, List<String> texts) {
    }

    /** {@code query} planned with {@code options}; its refusal thrown. */
    static Planned planned(TypedQuery query, @Nullable String runtime, ExecuteOptions options) {
        TestPlan plan = TestExecution.planBody(query, runtime, options);
        String json = com.legend.testexecutionplan.TestPlanJson.write(plan);
        com.legend.json.Json.Node kept = without(com.legend.json.Json.parse(json));
        List<String> texts = new ArrayList<>();
        texts(kept, texts);
        return new Planned(com.legend.json.Json.toCompact(kept), texts);
    }

    /** {@code n} with the uncompared fields taken out. */
    private static com.legend.json.Json.Node without(com.legend.json.Json.Node n) {
        if (n instanceof com.legend.json.Json.Obj o) {
            java.util.LinkedHashMap<String, com.legend.json.Json.Node> kept = new java.util.LinkedHashMap<>();
            for (java.util.Map.Entry<String, com.legend.json.Json.Node> e : o.fields().entrySet()) {
                if (!UNCOMPARED.contains(e.getKey())) {
                    kept.put(e.getKey(), without(e.getValue()));
                }
            }
            return new com.legend.json.Json.Obj(kept);
        }
        if (n instanceof com.legend.json.Json.Arr a) {
            List<com.legend.json.Json.Node> kept = new ArrayList<>();
            for (com.legend.json.Json.Node item : a.items()) {
                kept.add(without(item));
            }
            return new com.legend.json.Json.Arr(kept);
        }
        return n;
    }

    private static void texts(com.legend.json.Json.Node n, List<String> out) {
        if (n instanceof com.legend.json.Json.Obj o) {
            o.fields().values().forEach(v -> texts(v, out));
        } else if (n instanceof com.legend.json.Json.Arr a) {
            a.items().forEach(v -> texts(v, out));
        } else if (n instanceof com.legend.json.Json.Str s) {
            out.add(s.value());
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
        Planned doorPlan;
        try {
            doorPlan = planned(door, runtime, doorOptions);
        } catch (RuntimeException e) {
            return new Result(test, Verdict.DOOR_REFUSES, List.of(), List.of(), List.of(), refusal(e));
        }
        PlanStyle style = doorOptions.planning().style();
        Planned productPlan;
        String against = "";
        try {
            productPlan = planned(product.withBody(door.body()), runtime, productOptions);
        } catch (RuntimeException e) {
            // the product's planner refuses the door's body: the door's own query in the product's style
            try {
                productPlan = planned(door, runtime, observedIn(doorOptions, style, ALL));
                against = "against the door's query in the product's style (the product refuses: " + refusal(e) + ")";
            } catch (RuntimeException again) {
                return new Result(test, Verdict.PRODUCT_REFUSES, List.of(), List.of(), List.of(), refusal(e));
            }
        }
        if (doorPlan.json().equals(productPlan.json())) {
            return new Result(test, Verdict.IDENTICAL, List.of(), List.of(), List.of(), against);
        }
        // the door's plan observed: the forms its style is asked for, each row its table names and each check it
        // leaves out
        Observed observed = new Observed(style, Set.of());
        Planned observedPlan;
        try {
            observedPlan = planned(door, runtime, doorOptions.withStyle(observed));
        } catch (RuntimeException e) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorPlan.texts(), List.of(), refusal(e));
        }
        if (!observedPlan.json().equals(doorPlan.json())) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorPlan.texts(), observedPlan.texts(),
                    "the observed plan is not the door's: " + cut(doorPlan.json(), observedPlan.json()) + " | "
                            + cut(observedPlan.json(), doorPlan.json()));
        }
        // the door's own parts: every part of its style the plan reads but its edition
        List<String> own = new ArrayList<>(List.of(DIALECT, GRAPH_KEYS, ENGINE_TEXT, TRACE_CELL));
        own.addAll(observed.forms);
        Set<String> all = new java.util.LinkedHashSet<>(own);
        all.add(EDITION);
        all.add(ROWS);
        Planned allProduct = plannedOrRefused(door, runtime, doorOptions, style, all);
        if (!allProduct.json().equals(productPlan.json())) {
            return new Result(test, Verdict.UNEXPLAINED, List.copyOf(observed.asked), doorPlan.texts(),
                    productPlan.texts(), "beyond the style: the door's plan with every part of its style the product's"
                            + " is not the product's: " + firstDifference(allProduct.texts(), productPlan.texts())
                            + (against.isEmpty() ? "" : "; " + against));
        }
        // (a): the door's own parts the product's, its edition and rows the door's
        boolean edition = plannedOrRefused(door, runtime, doorOptions, style, Set.copyOf(own)).json()
                .equals(doorPlan.json());
        boolean rowsNeeded = !plannedOrRefused(door, runtime, doorOptions, style, Set.of(ROWS)).json()
                .equals(doorPlan.json());
        if (edition) {
            List<String> explanations = new ArrayList<>(List.of(EDITION));
            if (rowsNeeded) {
                // every row and unchecked kind the plan asked, not only those the difference needs
                explanations.addAll(observed.asked);
            }
            return new Result(test, rowsNeeded ? Verdict.EXPLAINED : Verdict.STAMPS, explanations, doorPlan.texts(),
                    productPlan.texts(), against);
        }
        // each part whose product answer alone moves the door's plan
        List<String> moving = new ArrayList<>();
        for (String part : own) {
            if (!plannedOrRefused(door, runtime, doorOptions, style, Set.of(part)).json().equals(doorPlan.json())) {
                moving.add(part);
            }
        }
        if (!plannedOrRefused(door, runtime, doorOptions, style, Set.of(EDITION, ROWS)).json()
                .equals(doorPlan.json())) {
            moving.add(EDITION);
        }
        if (rowsNeeded) {
            moving.add(ROWS);
        }
        boolean fewer = writesNothingMore(doorPlan.texts(), productPlan.texts());
        return new Result(test, fewer ? Verdict.FEWER : Verdict.UNEXPLAINED, moving, doorPlan.texts(),
                productPlan.texts(), (fewer ? "" : "the style's own parts write it")
                        + (against.isEmpty() ? "" : (fewer ? "" : "; ") + against));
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

    /** Every part the product's: the product's style but the door's facets and its comparison setting. A two-form is
     *  named by {@link Observed} as it is asked; {@link #ANY_FORM} stands for all of them. */
    static final String ANY_FORM = "form:*";
    static final Set<String> ALL = Set.of(DIALECT, GRAPH_KEYS, ENGINE_TEXT, TRACE_CELL, EDITION, ROWS, ANY_FORM);

    /** {@code options} with the door's style observed, each part in {@code product} given the product's answer: the
     *  style's parts by the observer, and the SQL-text arm ({@link #ENGINE_TEXT}) left out of the options, as the
     *  product's options carry none (L8, 2026-12-02: until then a facet of the style, its answer the observer's). */
    private static ExecuteOptions observedIn(ExecuteOptions options, PlanStyle style, Set<String> product) {
        ExecuteOptions observed = options.withStyle(new Observed(style, product));
        return product.contains(ENGINE_TEXT) ? observed.withSqlTextArm(null) : observed;
    }

    /** The door's plan with each part in {@code product} given the product's answer; a refusal as its own text. */
    private static Planned plannedOrRefused(TypedQuery door, @Nullable String runtime, ExecuteOptions options,
            PlanStyle style, Set<String> product) {
        try {
            return planned(door, runtime, observedIn(options, style, product));
        } catch (RuntimeException e) {
            String r = "<refused: " + refusal(e) + ">";
            return new Planned(r, List.of(r));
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

    /** {@code x} cut to 400 characters around where it parts from {@code y}. */
    private static String cut(String x, String y) {
        int at = 0;
        while (at < Math.min(x.length(), y.length()) && x.charAt(at) == y.charAt(at)) {
            at++;
        }
        int from = Math.max(0, at - 120);
        return (from > 0 ? "..." : "") + x.substring(from, Math.min(x.length(), at + 280));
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
            return product.contains(part) || product.contains(ANY_FORM) ? productForm : base.twoForm(kind, productForm);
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
        public boolean programsRunInTheStore() {
            return answering().programsRunInTheStore();
        }

        @Override
        public boolean marksOutsideStore() {
            return answering().marksOutsideStore();
        }

        @Override
        public Set<Feature> writtenFlagsRead() {
            return answering().writtenFlagsRead();
        }

        @Override
        public com.legend.compiler.spec.edition.Edition typedIn() {
            return base.typedIn();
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
