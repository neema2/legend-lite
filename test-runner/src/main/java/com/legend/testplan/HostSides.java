// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testplan;

import com.legend.testexecutionplan.HostJudgment;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.executionplan.ExecutionPlan;
import com.legend.testexecutionplan.TestPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The host judge's sides as a verdict step's BASE (the planner-driver seam program's S2f, 2026-10-30; the plan's
 * §3.3): an arm names its sides before any run -- each the argument and the three flags its fetch passed (the
 * identity lane, the fold, the splice hook) -- they are planned ({@link JudgePlans#plannedSide}) into one
 * {@link TestPlan.Verdict}'s base (typed rows, a keyed result, or the program's constant), run through
 * {@link PlanRunner#program} under {@link PlanRunner.Judging#HOST} on the sides' one session, and each is handed
 * back by its position, shaped as the one-side route shapes it ({@link JudgePlans#shape}). One statement per side,
 * in the arm's order, under the arm's origin: the sequence the one-side route sent. The host judge stays the
 * receiver: this class carries rows to it and judges nothing (the user's ruling D7: the host judge is the exception
 * the receiver calls, never Java in the plan). A group of constants alone sends nothing: each is read from its own
 * text, as the runner hands a constant side's.
 */
public final class HostSides {

    private HostSides() {
    }

    /**
     * What the compiler may answer for a side without a statement (item 3's S7, the user's Q-D of 2026-11-21 and
     * Q-S7a/Q-S7b of 2026-11-22: Java never computes a value the program compares). {@link #NONE}: nothing, the side is
     * planned. {@link #TOKENS}: the program's constant tokens verbatim ({@code Literals.tokens}); a join of them is the
     * database's to compute. {@link #MESSAGE}: a caller's failure message, a final print, its literals joined
     * ({@code Literals.joined}, a ruled carve-out). (EDGE_TEXT, the compatibility edge's SQL-text and plan-text verdicts'
     * texts, their literals joined -- the TEMPORARY carve-out Q-S7a: deleted with the old arm, the one-seam program's
     * build 1, 2026-12-04; the door's node carries no text of ours.)
     */
    public enum Fold {
        NONE, TOKENS, MESSAGE;

        /** Whether a constant is answered at all. */
        public boolean any() {
            return this != NONE;
        }

        /** Whether the answer may be the compiler's join of the program's literals. */
        public boolean joins() {
            return this == MESSAGE;
        }
    }

    /** One side an arm asks for: the argument and the flags {@link JudgePlans#evalSide} took for it; {@code lets}, lets
     *  of its own it is planned after, after the step's; {@code planned}, the side as the arm already planned it from
     *  these same inputs, or none (an edge-judged assert's carried side, planned once where the arm read whether its
     *  planning failed: the one-seam program's build 1 and its audit, 2026-12-04). */
    public record Ask(TypedSpec arg, boolean identity, Fold fold,
            AssertVerdicts.@com.legend.base.Nullable SpliceHook hook, BodyDriver.@com.legend.base.Nullable ExecEnv at,
            List<TypedSpec> lets, JudgePlans.@com.legend.base.Nullable PlannedSide planned) {
        public Ask {
            lets = List.copyOf(lets);
        }

        /** An ask planned under {@code at}, after the step's lets alone. */
        Ask(TypedSpec arg, boolean identity, Fold fold, AssertVerdicts.@com.legend.base.Nullable SpliceHook hook,
                BodyDriver.@com.legend.base.Nullable ExecEnv at) {
            this(arg, identity, fold, hook, at, List.of(), null);
        }

        /** An ask planned under the step's environment. */
        Ask(TypedSpec arg, boolean identity, Fold fold, AssertVerdicts.@com.legend.base.Nullable SpliceHook hook) {
            this(arg, identity, fold, hook, null);
        }

        /** A side the canon fetch reads: never folded, on the identity lane; a Variant its author cast to
         *  {@code Any} read as the Variant it is, each value its JSON text ({@code VariantEquality.asItsVariant}:
         *  read as Any it arrived decoded, and the record wrote {@code "abc"} as abc where the database judge wrote
         *  the JSON -- the two judges' records differed, 2026-11-27). */
        static Ask canon(TypedSpec arg, AssertVerdicts.@com.legend.base.Nullable SpliceHook hook) {
            return new Ask(com.legend.compiler.spec.typed.VariantEquality.asItsVariant(arg), true, Fold.NONE, hook);
        }
    }

    /**
     * An arm PLANNED (the test-is-the-product plan's M6, brief B3): the sides it asks for, in its order, and its
     * judgment over them once they ran -- the two halves of a host arm, so a side is never planned at judging time.
     * The walk runs them back to back ({@link #run}); the test door's program places the asks as a verdict step's base
     * ({@link #plan}) and the body router judges at that step. The judgment is DATA (the plan's M8a, 2026-11-01): one
     * {@link HostJudgment} record naming the comparison, with the few facts the comparison needs beyond the rows -- a
     * side's static type, its order view, a class's key tree, the subtype relation -- every one read from the typed
     * tree and the model when the arm is PLANNED, never at judging time; {@link HostJudge#judge} runs the one function
     * the record names over the rows. The answer is null where the arm declines the sides it read (the walk's generic
     * path continues; the program road refuses it by name, a shape {@code AssertVerdicts.planHost} leaves on the walk).
     */
    public record Check(List<Ask> asks, HostJudgment judgment) {
        public Check {
            asks = List.copyOf(asks);
        }
    }


    /** {@code check}'s sides planned as one verdict's base, with the check they plan: a caller's message whose
     *  planning raised is no side, its failure the judgment's raise where the assert fails ({@link #withoutTheMessage}). */
    record PlannedCheck(Check check, Planned planned) {
    }

    static PlannedCheck planChecked(String name, Check check, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env) {
        return planChecked(name, check, letPrefix, specs, env, false);
    }

    /** {@link #planChecked}; {@code written}: each side the arm did not plan already is WRITTEN into the body's program
     *  (piece 2's spike), planned there by the product planner, nothing planned here. */
    static PlannedCheck planChecked(String name, Check check, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env, boolean written) {
        try {
            return new PlannedCheck(check, plan(name, check.asks(), letPrefix, specs, env, written));
        } catch (RuntimeException e) {
            // an error upstream would not raise where the message runs -- a refusal, a compile error, a defect --
            // refuses the body at planning, as itself (the BE audit's finding 4, 2026-11-21: it became the assert's
            // failure text, both judges and every class alike)
            Check c = com.legend.testexecutionplan.Failures.atItsTurn(e) ? withoutTheMessage(check, e) : null;
            if (c == null) {
                throw e;
            }
            return new PlannedCheck(c, plan(name, c.asks(), letPrefix, specs, env, written));
        }
    }

    /** {@code check} with its caller's message taken off its sides, {@code failure} (the message's planning raised it,
     *  or the sides' did -- planning the check's own sides again raises theirs) raised where the assert fails: upstream
     *  evaluates the message only there (2026-11-04, the assert bar); null where {@code check} carries no message
     *  side. */
    private static @com.legend.base.Nullable Check withoutTheMessage(Check check, RuntimeException failure) {
        if (!(check.judgment() instanceof HostJudgment.Messaged m) || m.unplanned() != null
                || m.innerSides() != check.asks().size() - 1) {
            return null;
        }
        // the message's error, planned as data and raised in place of the assert's failure where the assert fails, and
        // only there (item 3, 2026-11-21, the user's ruling: the message lazy, its error the outcome; until then lite's
        // sentence around the error's text, AssertMessages.unevaluated). An error upstream raises at run alone: any
        // other refuses the body (D, Failures.planned)
        return new Check(check.asks().subList(0, m.innerSides()), new HostJudgment.Messaged(m.inner(), m.innerSides(),
                com.legend.testexecutionplan.Failures.planned(failure, "an assert's message")));
    }

    /** An arm's sides PLANNED, in its order: one verdict's base and what shaping each needs once it ran; {@code on}
     *  the session the group runs on, null where every side is a constant (nothing sent: each is read from its own
     *  text, and no side is a to-one reader's). */
    record Planned(List<JudgePlans.PlannedSide> sides, List<TestPlan.Side> base,
            ExecutionPlan.@com.legend.base.Nullable Target on) {
        Planned {
            sides = List.copyOf(sides);
            base = List.copyOf(base);
        }

        /** No side: an assert planned as a raise at its turn asks for none. */
        static final Planned NONE = new Planned(List.of(), List.of(), null);
    }

    /**
     * Whether {@code a} may be WRITTEN as a statement of the body's program (piece 2A's spike, P1 item 3): each of the
     * ask's planning inputs is given its product meaning or keeps the side on the judge's own road, named, never
     * dropped in silence (invariant 4).
     * <ul>
     *   <li>{@code hook}, the judges' frame splice ({@code BodyDriver.spliceHook}): the product's own -- a written
     *       statement is spliced by the program's frames ({@code ProgramFrames}, {@code ResultEnvelopeSplice}), the
     *       same rule (AssertVerdicts.SpliceHook's javadoc: "identical to the ordinary-statement path"). Written.</li>
     *   <li>{@code fold} {@link Fold#TOKENS}: the product's constant rule (a String or Boolean literal answered with
     *       nothing sent, {@code ProductStatements.constant}; any other value computed by the database). The value is
     *       the same; only who computes it differs. Written.</li>
     *   <li>{@code fold} {@link Fold#MESSAGE}: the compiler's join of a message's literals ({@code Literals.joined}, a
     *       ruled carve-out) has no product counterpart (a product statement computes {@code 'a' + 'b'} in SQL).
     *       Not written.</li>
     *   <li>{@code identity}: the lowering's identity lane carries an instance's identity; the product's lane carries it
     *       too, {@code __id} beside {@code __type} on every object ({@code ClassLayouts.objectLayoutOf}). Written.</li>
     *   <li>(not an input) a side holding an effect -- the test-data generator's texts -- which the product answers no
     *       value for (its query door refuses one; the judge's road answers it). Not written.</li>
     *   <li>(not an input, the side's TYPE) a model class's instances: the product answers each with its class and its
     *       identity, and the host judge compares a keyed class's by their class and keys, a keyless one's by its
     *       identity (the equality rule's "Classes"; goal 1's spike, 2026-12-07). Written. A type whose values the row
     *       does not type -- {@code Any}, a type variable --, a carrier's ({@code List}, {@code Pair}, {@code Map}: its
     *       order, a keyed object in a map's value, e4d20fde's bug), any other parameterised type but a relation's (a plan's
     *       {@code Result}, a parameterised class), a Variant, a function or a schema: not written, named
     *       ({@link #valueKind}).</li>
     *   <li>{@code at} (a side's own environment) and {@code lets} (lets of its own): a written statement has the
     *       program's environment and lets alone. Not written.</li>
     *   <li>(not an input) a side that runs an {@code execute(...)} where it stands: the product refuses one there
     *       (M9, cause B); the judge's road runs it. Not written.</li>
     *   <li>(not an input) a door's print ({@code TypedPrinted}) and a side of a graph's objects (a graph fetch or a
     *       serialize, in the side, in a let it reads, or in a frame the judges' splice reads): the judge's road reads them as one text, the print rule's
     *       printers and the graph's array; the product answers a graph one object a row (cause G, which this piece
     *       does not grow). Not written.</li>
     * </ul>
     */
    static boolean writable(String name, Ask a, SpecCompiler specs, List<TypedSpec> lets) {
        return keptBecause(a, specs, lets) == null;
    }

    /** Why {@code a} stays on the judge's road ({@link #writable}), named, or null where it is written. */
    static @com.legend.base.Nullable String keptBecause(Ask a, SpecCompiler specs, List<TypedSpec> lets) {
        // WRITTEN FOR A TYPE WHOSE VALUES ARE ROWS' CELLS OR A MODEL CLASS'S INSTANCES (the second audit's fix 2,
        // 2026-12-06, an allowlist; goal 1's spike, 2026-12-07, adds a model class's instances: the product answers each
        // instance with its class and its identity, __type and __id, on every lane (ClassLayouts.objectLayoutOf), and the
        // host judge compares a keyed class's instances by their class and keys, a keyless one's by its identity -- the
        // equality rule's "Classes"). Any other type stays on the judge's road, named: Any and a type variable (a value
        // of any type, an instance or a primitive, whose type the row carries only on the judge's lane), a carrier's
        // (List, Pair, Map: its order and its instances' keys, e4d20fde's bug, a keyed object in a map's value compared
        // by every field), a plan's Result
        String why = valueKind(a.arg().info().type());
        why = why != null ? why
                // an effect the product answers no value for (the test-data generator's texts, which the judge's road
                // answers: the design's "what the product does not have" stays the test plan's)
                : readsAnEffect(a.arg(), lets, specs) ? "effect"
                // an execute(...) run where the side stands: the product refuses it there (M9), the judge's road runs
                // it (cause B, until it is built)
                : runsAFrame(a.arg()) ? "a frame run"
                : a.fold().joins() ? "a message's literals joined"
                // a door's print, and a graph's objects: the judge's road reads them as their one text (the print rule's
                // printers; the graph's array), the product answers a graph one object a row (cause G, not grown)
                : a.arg() instanceof com.legend.compiler.spec.typed.TypedPrinted || readsAGraph(a.arg(), lets, a.hook()) ? "a print or a graph"
                : a.at() != null ? "at" : !a.lets().isEmpty() ? "lets" : null;
        return why;
    }

    /** Why a side of {@code type} stays on the judge's road whatever else it holds, or null: a primitive, a Decimal of
     *  a precision, an enumeration's value, a relation (a {@code Relation<...>} or {@code TDS<...>} written as a
     *  parameterised type), a model class's instance, or {@code Nil} (the empty list's type: no value at all). */
    static @com.legend.base.Nullable String valueKind(com.legend.compiler.element.type.Type type) {
        return switch (type) {
            case com.legend.compiler.element.type.Type.Primitive p -> null;
            case com.legend.compiler.element.type.Type.PrecisionDecimal d -> null;
            case com.legend.compiler.element.type.Type.EnumType e -> null;
            case com.legend.compiler.element.type.Type.RelationType r -> null;
            case com.legend.compiler.element.type.Type.ClassType c ->
                    com.legend.compiler.element.type.PlatformTypes.isAny(c) ? "Any"
                    : com.legend.compiler.element.type.PlatformTypes.isVariant(c) ? "a Variant"
                    : null;
            // a parameterised type: a relation's (Relation<...>, TDS<...>) is rows; a carrier's and any other's -- a
            // plan's Result, a Variant's, a function's, a column specification, a parameterised class -- stays
            case com.legend.compiler.element.type.Type.GenericType g ->
                    com.legend.compiler.element.type.Type.schemaView(g) != null ? null
                    : com.legend.compiler.element.type.PlatformTypes.isListCarrier(g)
                            || com.legend.compiler.element.type.PlatformTypes.isPairCarrier(g)
                            || com.legend.compiler.element.type.PlatformTypes.isMapCarrier(g) ? "a carrier"
                    : "a parameterised type";
            case com.legend.compiler.element.type.Type.TypeVar v -> "a type variable";
            case com.legend.compiler.element.type.Type.FunctionType f -> "a function";
            case com.legend.compiler.element.type.Type.SchemaAlgebra s -> "a schema";
        };
    }

    /** Whether {@code arg} holds a graph fetch or a serialize, or reads a let of {@code lets} whose value holds one
     *  (an execution's frame of a graph query among them: its query's lambda is walked). */
    private static boolean readsAGraph(TypedSpec arg, List<TypedSpec> lets,
            java.util.function.@com.legend.base.Nullable BiFunction<TypedSpec, java.util.Set<String>, TypedSpec> hook) {
        if (holdsAGraph(arg) || hook != null && splicesAGraph(arg, hook)) {
            return true;
        }
        java.util.Set<String> reads = new java.util.HashSet<>(com.legend.compiler.spec.typed.FreeVars.of(arg));
        for (int i = lets.size() - 1; i >= 0; i--) {
            if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet let && reads.contains(let.name())) {
                if (holdsAGraph(let.value())) {
                    return true;
                }
                reads.addAll(com.legend.compiler.spec.typed.FreeVars.of(let.value()));
            }
        }
        return false;
    }

    /** Whether the judges' frame splice ({@code hook}) puts a graph's chain in the place of a node of {@code n} (an
     *  execution's frame, {@code $result.values}, read through its splice). */
    private static boolean splicesAGraph(TypedSpec n,
            java.util.function.BiFunction<TypedSpec, java.util.Set<String>, TypedSpec> hook) {
        TypedSpec spliced = hook.apply(n, java.util.Set.of());
        if (spliced != n && holdsAGraph(spliced)) {
            return true;
        }
        for (TypedSpec k : n.children()) {
            if (splicesAGraph(k, hook)) {
                return true;
            }
        }
        return false;
    }

    private static boolean holdsAGraph(TypedSpec n) {
        if (n instanceof com.legend.compiler.spec.typed.TypedGraphFetch
                || n instanceof com.legend.compiler.spec.typed.TypedSerializeGraph
                || n instanceof com.legend.compiler.spec.typed.TypedSerialize) {
            return true;
        }
        for (TypedSpec k : n.children()) {
            if (holdsAGraph(k)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code n} holds an {@code execute(...)} call. */
    private static boolean runsAFrame(TypedSpec n) {
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall call
                && com.legend.builtin.NativeFn.Handle.isExecute(call.callee().id())) {
            return true;
        }
        for (TypedSpec k : n.children()) {
            if (runsAFrame(k)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code arg} holds an effect, or reads a let of {@code lets} whose value holds one (the product reads a
     *  let by splicing its value where it is read). */
    private static boolean readsAnEffect(TypedSpec arg, List<TypedSpec> lets, SpecCompiler specs) {
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        java.util.Map<com.legend.model.FunctionId, Boolean> effects = new java.util.HashMap<>();
        // an effect the database runs (executeInDb), or any effectful native the product prepares as an effect
        // (BodyPlanner.prepare's catalog dispatch: the test-data generator's setUpDataSQLs among them)
        java.util.function.Predicate<TypedSpec> effect = n -> n instanceof com.legend.compiler.spec.typed.TypedNativeCall nc
                && com.legend.builtin.NativeFn.Effect.of(nc.callee().id()).isPresent();
        if (com.legend.compiler.spec.StatementEffects.containsEffect(arg, specs, memo)
                || com.legend.compiler.spec.StatementEffects.reaches(arg, effect, specs, effects)) {
            return true;
        }
        java.util.Set<String> reads = new java.util.HashSet<>(com.legend.compiler.spec.typed.FreeVars.of(arg));
        for (int i = lets.size() - 1; i >= 0; i--) {
            if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet let && reads.contains(let.name())) {
                if (com.legend.compiler.spec.StatementEffects.containsEffect(let.value(), specs, memo)
                        || com.legend.compiler.spec.StatementEffects.reaches(let.value(), effect, specs, effects)) {
                    return true;
                }
                reads.addAll(com.legend.compiler.spec.typed.FreeVars.of(let.value()));
            }
        }
        return false;
    }

    /** The arm's sides planned as one verdict's base, run nowhere yet. */
    static Planned plan(String name, List<Ask> asks, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env) {
        return plan(name, asks, letPrefix, specs, env, false);
    }

    static Planned plan(String name, List<Ask> asks, List<TypedSpec> letPrefix, SpecCompiler specs,
            BodyDriver.ExecEnv env, boolean written) {
        List<JudgePlans.PlannedSide> planned = new ArrayList<>(asks.size());
        List<TestPlan.Side> base = new ArrayList<>(asks.size());
        // the group's one target: where a side reading a store was routed (two such sides on two targets are refused
        // by name: the one-target rule, the plan's §3.2); a side reading no store runs on ANY target
        // (BodyDriver.WrappedSide), so it joins the store-reading side's -- the metamodel bodies pair a side on the
        // system database with a literal side, 33 of them on the DuckDB host pass
        ExecutionPlan.Target on = null;
        ExecutionPlan.Target any = null;
        for (Ask a : asks) {
            // an ask the arm read under an environment of its own (`at`: a text side of a runtime-dialect form, its
            // frame and table replaces rebound; 2026-11-06) is planned there, as the arm read it
            // an ask with lets of its own (an edge-judged assert's carried side) is planned after the step's and its
            // own; one the arm already planned from these inputs is not planned again
            List<TypedSpec> lets = letPrefix;
            if (!a.lets().isEmpty()) {
                lets = new ArrayList<>(letPrefix);
                lets.addAll(a.lets());
            }
            JudgePlans.PlannedSide p = a.planned() != null ? a.planned()
                    : written && writable(name, a, specs, lets) ? JudgePlans.written(a.arg())
                    : JudgePlans.plannedSide(a.arg(), lets, specs, a.at() != null ? a.at() : env, a.identity(),
                            a.fold(), a.hook());
            planned.add(p);
            if (p.kind() != JudgePlans.Kind.WRITTEN) {
                base.add(p.side());
            }
            if (p.wrapped() != null) {
                ExecutionPlan.Target s = p.wrapped().target();
                if (p.wrapped().storeFree()) {
                    any = any == null ? s : any;
                } else if (on == null) {
                    on = s;
                } else if (!on.equals(s)) {
                    throw new com.legend.error.NotImplementedException("the sides of " + name
                            + " read stores on two databases: a verdict step's sides run on one");
                }
            }
        }
        return new Planned(planned, base, on != null ? on : any);
    }

}
