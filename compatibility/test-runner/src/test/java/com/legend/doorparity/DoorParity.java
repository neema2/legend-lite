// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.doorparity;

import com.legend.testdoor.ExecuteOptions;
import com.legend.testdoor.TestExecution;
import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.model.ConnectionData;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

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
 * planning alone: its style (its dialects, forms and facets). (And its edition, until the one-edition program's L4 and
 * L5, 2026-12-02 and 12-03, made each of the door's meanings a function the type-checker writes and placed every program
 * by its shape, so both plans read the one body the same way.) Where the
 * product's planner refuses the door's body (a function it reaches typed under lite's strict setting), the door's own
 * query is planned with every part of its style answering as the product's style does ({@link #ALL}), and the door is
 * compared with that.
 *
 * <p>A DOOR'S PLAN DIFFERS FROM THE PRODUCT'S BY ITS STYLE ALONE. The body is planned again with parts of the door's
 * style answering as the product's style answers -- its dialect, its judging of upstream's SQL
 * text and its object references' connection (until build 4, 2026-12-04, also each two-form it was asked for,
 * {@code form:<kind>}: the style is data since, nothing to ask); with every part the product's, the plan
 * must be the product's. The door's edition is the body's, held fixed with it: since the one-edition program's L5
 * (2026-12-03) the planner reads of it only which edition the code was typed in, so no planning differs by it. (Until
 * then a difference the door's edition alone accounted for was EXPLAINED, its part {@code edition}: its table's rows,
 * the STAMPS of a difference with no row, until L4 deleted both, 2026-12-02; where its programs ran, until L5 placed
 * every program by its shape.)
 * Each part whose product answer alone moves the door's plan is named, and the body is FEWER (the door's
 * statements are each one the product's sends, in order: the door writes no SQL of its own and does the rest in Java)
 * or UNEXPLAINED (a finding: SQL the door's style writes). The parts named are held
 * with the body, so a leak through a part NOT named yet moves its pin; a second leak through a part already named does
 * not (the pins hold the part's name, not its SQL: a gap, BURNDOWN's A10).
 *
 * <p>The observers wrap the door's style; each body's observed plan is checked to be the door's own, and a body whose
 * observation moved it is reported as such ({@link Verdict#OBSERVER_MOVED}), never counted as proved. (Until
 * 2026-12-02 a wrapped style was not the edge's by identity, {@code PureText.isEdgeStyle}, so an engine-text assert's
 * appeal was not planned under an observer; the one-edition program's L8 deleted that identity gate with census C09:
 * the arm was the run's options', installed by the door, and the engine-text part left it out; the arm and that part
 * went with the one-seam program's build 1, 2026-12-04: the corpus's door recognises such an assert as it admits the
 * body.)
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
     *        legend-engine's, {@code MODE=LEGACY}, the product's lite's, {@code REGULAR}: the data each door's H2 is
     *        made with, {@code PureText.dialect} and {@code H2.PRODUCT_SETTINGS}); compared once, by the lane's own runs, and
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
        // (EXPLAINED, a difference the door's edition accounted for whole: gone 2026-12-03 with the edition's last
        // planning read, the one-edition program's L5; STAMPS before it, 2026-12-02, L4)
        /** A difference the door's style writes. A finding. */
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
        // the door's connection data, which its admitted body carries, and the product's, the connections as the model
        // declares them (2026-12-06: the options' styles until then); read inside the refusal's net, never aborting the run
        ConnectionData style;
        ConnectionData products;
        try {
            doorPlan = planned(door, runtime, doorOptions);
            style = dataOf(door, runtime);
            products = dataOf(product, runtime);
        } catch (RuntimeException e) {
            return new Result(test, Verdict.DOOR_REFUSES, List.of(), List.of(), List.of(), refusal(e));
        }
        Planned productPlan;
        String against = "";
        try {
            productPlan = planned(product.withBody(door.body()), runtime, productOptions);
        } catch (RuntimeException e) {
            // the product's planner refuses the door's body: the door's own query in the product's style
            try {
                productPlan = planned(observedIn(door, style, products, ALL), runtime, doorOptions);
                against = "against the door's query in the product's style (the product refuses: " + refusal(e) + ")";
            } catch (RuntimeException again) {
                return new Result(test, Verdict.PRODUCT_REFUSES, List.of(), List.of(), List.of(), refusal(e));
            }
        }
        if (doorPlan.json().equals(productPlan.json())) {
            return new Result(test, Verdict.IDENTICAL, List.of(), List.of(), List.of(), against);
        }
        // the door's plan observed: its style rebuilt part by part, each its own
        Planned observedPlan;
        try {
            observedPlan = planned(observedIn(door, style, products, Set.of()), runtime, doorOptions);
        } catch (RuntimeException e) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorPlan.texts(), List.of(), refusal(e));
        }
        if (!observedPlan.json().equals(doorPlan.json())) {
            return new Result(test, Verdict.OBSERVER_MOVED, List.of(), doorPlan.texts(), observedPlan.texts(),
                    "the observed plan is not the door's: " + cut(doorPlan.json(), observedPlan.json()) + " | "
                            + cut(observedPlan.json(), doorPlan.json()));
        }
        // the door's own parts: every part of its style the plan reads
        List<String> own = new ArrayList<>(List.of(DIALECT, CONNECTION));
        Set<String> all = new java.util.LinkedHashSet<>(own);
        Planned allProduct = plannedOrRefused(door, runtime, doorOptions, style, products, all);
        if (!allProduct.json().equals(productPlan.json())) {
            return new Result(test, Verdict.UNEXPLAINED, List.of(), doorPlan.texts(),
                    productPlan.texts(), "beyond the style: the door's plan with every part of its style the product's"
                            + " is not the product's: " + firstDifference(allProduct.texts(), productPlan.texts())
                            + (against.isEmpty() ? "" : "; " + against));
        }
        // each part whose product answer alone moves the door's plan
        List<String> moving = new ArrayList<>();
        for (String part : own) {
            if (!plannedOrRefused(door, runtime, doorOptions, style, products, Set.of(part)).json().equals(doorPlan.json())) {
                moving.add(part);
            }
        }
        boolean fewer = writesNothingMore(doorPlan.texts(), productPlan.texts());
        return new Result(test, fewer ? Verdict.FEWER : Verdict.UNEXPLAINED, moving, doorPlan.texts(),
                productPlan.texts(), (fewer ? "" : "the style's own parts write it")
                        + (against.isEmpty() ? "" : (fewer ? "" : "; ") + against));
    }

    /** The parts of a door's style: its dialect (its writers and H2's session settings), its judging of upstream's SQL
     *  text, and its object references' connection. (Each two-form it was asked for, {@code form:<kind>}: gone with
     *  the two-form, build 4, 2026-12-04. ROWS, its table's rows alone: gone 2026-12-02
     *  with the table, the one-edition program's L4; EDITION, its edition: gone 2026-12-03, L5.) */
    static final String DIALECT = "dialect";
    /** The connection its object references name, the door's connection data beside its dialect (census C12d,
     *  2026-12-03: until then the two-form part {@code form:LoweringForms}). */
    static final String CONNECTION = "connection";
    // (GRAPH_KEYS, its graph keys' spelling: gone 2026-12-03, C06 of the one-edition program -- a key is the call as
    // Pure writes it on every door, and legend-engine's presenter re-spells it, nothing of the style)
    // (ENGINE_TEXT, the SQL-text arm's part: gone with the arm, the one-seam program's build 1, 2026-12-04)
    // (the style's trace cell part: gone 2026-12-03, C05 of the one-edition program -- an activity's comment in
    // legend-engine's words is its edition's, written by the type-checker)

    /** Every part the product's. ({@code ANY_FORM}, every two-form: gone with the two-form, build 4, 2026-12-04;
     *  {@code ENGINE_TEXT}, the SQL-text arm: gone with the arm, the one-seam program's build 1, 2026-12-04.) */
    static final Set<String> ALL = Set.of(DIALECT, CONNECTION);

    /** {@code door} with the door's connection data observed, each part in {@code product} given the product's answer by the
     *  observer (the SQL-text arm left out of the options for its part until the one-seam program's build 1,
     *  2026-12-04). */
    private static TypedQuery observedIn(TypedQuery door, ConnectionData style, ConnectionData products,
            Set<String> product) {
        return door.withConnectionData(observed(style, products, product));
    }

    /** {@code query}'s connection data as its target reads it: its session settings, and the name its object references
     *  give the connection -- none where the target refuses to name one (a reference over it is refused the same way
     *  on both sides, so the measure compares like with like). */
    private static ConnectionData dataOf(TypedQuery query, @Nullable String runtime) {
        com.legend.database.Target target = com.legend.Compiler.executesOn(query.context(), runtime);
        String name;
        try {
            name = target.objectReferenceName();
        } catch (RuntimeException e) {
            name = null;
        }
        return new ConnectionData(target.sessionSettings(), name);
    }

    /** The door's plan with each part in {@code product} given the product's answer; a refusal as its own text. */
    private static Planned plannedOrRefused(TypedQuery door, @Nullable String runtime, ExecuteOptions options,
            ConnectionData style, ConnectionData products, Set<String> product) {
        try {
            return planned(observedIn(door, style, products, product), runtime, options);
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

    /** A door's style, observed: everything its own but each part named in {@code product}, which takes the product's
     *  datum. Build 4, 2026-12-04: until then a style of its own that answered each question asked of it and recorded
     *  the two-forms asked; the style is data since, rebuilt here part by part. */
    private static ConnectionData observed(ConnectionData base, ConnectionData products, Set<String> product) {
        // the product's part is the product's own connection data, read from its query (2026-12-06, the independent
        // audit of the PlanStyle build: a null name stood for the product's until then, which refuses instead of naming)
        return new ConnectionData(product.contains(DIALECT) ? products.sessionSettings()
                : base.sessionSettings(), product.contains(CONNECTION) ? products.objectReferenceName()
                        : base.objectReferenceName());
    }

    // (Watched, the door's edition or the product's in its place where the part EDITION was asked for: deleted
    // 2026-12-03 with the part, the one-edition program's L5)
}
