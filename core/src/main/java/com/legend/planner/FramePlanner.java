// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.ExecuteChainAssembly;
import com.legend.compiler.spec.ResultEnvelopeSplice;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedGetAll;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.lowering.SqlPostProcessors;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * A FRAME's chain, planned (the planner-driver seam program's S2g, 2026-10-31; the body driver's {@code buildFrame}
 * until then): an {@code execute(f, mapping, runtime, ext)} call, or {@code executeLegendQuery}, or a plan-execute
 * peeled to its {@code executionPlan(...)} build, to the chain its readers splice and the statement that runs it --
 * the query lambda's lets folded, the EXPLICIT mapping argument attached as the chain's execution context, the
 * runtime's table renames on the planning half, the string entry's envelope and its activity's engine-style SQL.
 * Planning, no session: whether the frame RUNS at its let (the host judge's order, the engine's), its activity rows'
 * trace comment, and the planned CTE a database judge's readers reference stay the driver's -- the last because it
 * is planned through the shared preparation whose system-database route and answered arms are the driver's until S2h
 * and S2d.
 */
public final class FramePlanner {

    private FramePlanner() {
    }

    /** A frame's chain: {@code source} the execute call it was planned from (a plan-execute's build), {@code chain}
     *  what its readers splice (the string entry's envelope; the chain itself otherwise), {@code runChain} the
     *  statement that runs it (the string entry's raw chain), {@code relationRooted} whether its value is a relation
     *  (false for the string entry: one string), {@code env} the planning half with the runtime's renames. */
    public record FrameChain(TypedNativeCall source, TypedSpec chain,
            TypedSpec runChain, boolean relationRooted, boolean legendQuery, PlanEnv env) {
    }

    /** A frame's chain planned bare, as a side reads it, with no session ({@link BodyPlanner#bare} over the frame's own
     *  planning half): the lowering a frame's planned CTE takes on the walk's identity lane. The CTE is the test
     *  planner's to make (testplan/FrameCtePlanner since step 9's S9, 2026-11-30); the lowering stays the planner's, and
     *  this is its one entry, so {@code BodyPlanner.bare} stays the planner's own. */
    public static Function<TypedSpec, BodyPlanner.@Nullable Bare> bareLowering(FrameChain fc, List<TypedSpec> letPrefix,
            SpecCompiler specs) {
        return chain -> BodyPlanner.bare(chain, letPrefix, specs, fc.env());
    }

    /** THE PLAN AN EXECUTE RUNS: the {@code executionPlan(...)} build {@code execute} executes, where the planner's
     *  plan-execute normalization plans it as its query ({@link #chain}), else null. The one predicate for it: {@link
     *  #chain} plans the build it names and refuses the rest, {@link #relationRooted} reads its query, and the refusal
     *  after inlining ({@link StepAfterInlining#checked}) leaves exactly it unrefused. The plan argument is the build,
     *  written in place or bound by one of {@code letPrefix}'s lets; the values are none, written or bound by a let (a
     *  helper's parametersValues parameter bound to [] at the call): binding values is not planned. {@code execute} is
     *  a call of {@code meta::pure::executionPlan::execute}. (Until the audit of build 3 of the one-edition program, its
     *  fix F3, 2026-12-04, the normalization and the refusal each decided it: the refusal skipped a build written in
     *  place whatever its values, and the normalization walled the rest with messages of its own.) Its first half is
     *  {@link #executedBuild}: a build executed WITH values is refused by a sentence of its own, lite's gap and no ruled
     *  refusal ({@link StepAfterInlining#planValuesNotBound}; the second audit of build 3's fixes, its item 2,
     *  2026-12-04). */
    static @Nullable TypedNativeCall executedPlan(TypedNativeCall execute, List<TypedSpec> letPrefix) {
        TypedNativeCall build = executedBuild(execute, letPrefix);
        // and its values none, written or bound by a let
        boolean noValues = execute.args().size() < 2 || Lets.bound(execute.args().get(1), letPrefix)
                instanceof TypedCollection values && values.elements().isEmpty();
        return build != null && noValues ? build : null;
    }

    /** The {@code executionPlan(...)} build {@code execute} executes, written in place or bound by one of
     *  {@code letPrefix}'s lets, whatever its values; else null. */
    static @Nullable TypedNativeCall executedBuild(TypedNativeCall execute, List<TypedSpec> letPrefix) {
        return !execute.args().isEmpty() && Lets.bound(execute.args().get(0), letPrefix) instanceof TypedNativeCall build
                && PlatformTypes.EXECUTION_PLAN.equals(build.callee().qualifiedName()) ? build : null;
    }

    /** Whether the frame {@code ec} binds is RELATION-rooted (its value a relation or a TDS: one TDS in its values
     *  envelope, the fact {@link FrameChain#relationRooted} carries), decided from the query lambda's typed root
     *  without building the chain (the test-is-the-product plan's M9b audit, F5: the body-class rule asks it of every
     *  frame before any plan); null where the shape is not one {@link #chain} builds (no zero-argument lambda at the
     *  query position, a plan-execute whose build {@link #executedBuild} does not name), which a rule leaves to the run's
     *  own refusal at the let's turn; a build executed with values is read as one is without (its refusal, by a sentence of
     *  its own, is the planner's: {@link #chain}). The string entry is never relation-rooted (its value one string). */
    public static @Nullable Boolean relationRooted(TypedNativeCall ec, List<TypedSpec> letPrefix,
            SpecCompiler specs) {
        if (PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ec.callee().qualifiedName())) {
            TypedNativeCall pb = executedBuild(ec, letPrefix);
            if (pb == null) {
                return null;
            }
            ec = pb;
        }
        if (NativeFn.Handle.of(ec.callee().id()).orElse(null) == NativeFn.Handle.EXECUTE_LEGEND_QUERY) {
            return false;
        }
        com.legend.compiler.spec.typed.TypedLambda lam = ExecuteChainAssembly.queryLambda(ec, letPrefix, specs);
        if (lam == null || lam.body().isEmpty()) {
            return null;
        }
        Type root = lam.body().get(lam.body().size() - 1).info().type();
        return Type.isRelation(root) || PlatformTypes.isTdsType(root);
    }

    /** {@code ec}'s chain over {@code env}, the statement's preceding lets {@code letPrefix}, a test body's (the test
     *  runner's frames: its lets are the test's own code, placed outside any store query where the door places any). */
    public static FrameChain chain(TypedNativeCall ec,
            List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env) {
        return chain(ec, letPrefix, specs, env, true);
    }

    /** {@link #chain(TypedNativeCall, List, SpecCompiler, PlanEnv)}; {@code testBody}: the lets are a test body's own
     *  code (above), or, false, a product query's or program's, the query's own statements placed by the query rule
     *  ({@code UserCallInliner.inlineFrameQuery}; the L3 audit's SF1, 2026-12-03). */
    static FrameChain chain(TypedNativeCall ec,
            List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env, boolean testBody) {
        // PLAN-EXECUTE normalization: executionPlan::execute(plan, values, ext) is its plan's BUILD executed, the same
        // positional shape (query, mapping, runtime, extensions), so the ordinary frame machinery serves it whole. The
        // plan an execute runs is decided by one predicate (executedPlan), which the refusal after inlining reads too; a
        // build executed with parameter values is refused by a sentence of its own (lite binds none yet), any other plan
        // it does not consume by the plan's sentence (NativeFn.PLAN_NOT_A_VALUE; register S427's until the audit of
        // build 3's follow-ups, F-3)
        if (PlatformTypes.EXECUTION_PLAN_EXECUTE.equals(ec.callee().qualifiedName())) {
            TypedNativeCall pb = executedPlan(ec, letPrefix);
            if (pb == null) {
                throw executedBuild(ec, letPrefix) != null ? StepAfterInlining.planValuesNotBound()
                        : StepAfterInlining.refusalOf(ec);
            }
            ec = pb;
        }
        // the STRING ENTRY (meta::legend::executeLegendQuery): the query
        // lambda's parameters bind from the vars pairs, the chain rides
        // the same frame, the READ is the engine's result JSON string
        // (envelope emitted over the chain — relationRooted is false:
        // the frame's value is one string). The eager run executes the
        // RAW chain (pipeline validation at the let, engine parity).
        if ((NativeFn.Handle.of(ec.callee().id()).orElse(null) == NativeFn.Handle.EXECUTE_LEGEND_QUERY)) {
            var lq = ExecuteChainAssembly
                    .prepareLegendQuery(ec, letPrefix, specs);
            // legend-engine's result JSON of a relation, of a serialized root and of a class root's objects is its
            // server's text, which a compatibility door prints at the edge where a test reads it (edge.UpstreamPrints,
            // edge.JsonWalk; part B's B8a and B8b, 2026-11-30: until then the plan style's envelope in SQL, the planner's
            // two-form ExecutedValues kind); read any other way it is refused here by name, on every door -- as written before
            // any chain is assembled, and as the chain resolves it. Any other root is the compiler's
            List<TypedSpec> query = lq.lam().body();
            TypedSpec written = Lets.bare(query.get(query.size() - 1));
            if (Type.isRelation(written.info().type()) || ExecuteChainAssembly.serializedRoot(written)) {
                throw envelopeRefused();
            }
            var lqChain = ExecuteChainAssembly
                    .chain(lq, ec, letPrefix, specs, env.runtimeFqn(),
                            env.queryLets(), testBody);
            TypedSpec c = lqChain.chain();
            if (ExecuteChainAssembly.serializedRoot(c) || Type.isRelation(c.info().type())
                    || ExecuteChainAssembly.classesRoot(c)) {
                throw envelopeRefused();
            }
            TypedSpec envelope = ExecuteChainAssembly.legendQueryEnvelope(c, env.ctx());
            return new FrameChain(ec, envelope, lqChain.chain(), false, true, env);
        }
        var prepared = ExecuteChainAssembly
                .prepare(ec, letPrefix, specs);
        // connection POST-PROCESSOR hooks ride the runtime argument
        // (sqlQueryPostProcessorsConnectionAware): inline the runtime
        // helper, recognize the replaceTables shape, thread the rename
        // map to the lowering seam (applied over OUR SQL IR)
        if (ec.args().size() >= 3) {
            TypedSpec rtArg = Lets.bound(
                            ec.args().get(2), letPrefix);
            if (rtArg instanceof TypedUserCall) {
                rtArg = new UserCallInliner(specs)
                        .inlineBody(List.of(rtArg)).get(0);
            }
            // the frame's table renames ride the statement's union channel
            // (the chain's planning half, which the driver's frame carries); every other frame fact — CTE
            // extraction, the nonExecutable pass, the connection's time zone
            // (batch 86) — is read off the executed chain's own from
            // (executeTyped): the from is the one carrier, no static slot
            Map<String, String> tr = ExecutionContext
                    .reader()
                    .bind(v -> Lets.bound(v, letPrefix))
                    .read(Optional.empty(), rtArg).postProcessors().tableReplace();
            if (!tr.isEmpty()) {
                env = env.withTableReplace(tr);
            }
        }
        var assembled = ExecuteChainAssembly
                .chain(prepared, ec, letPrefix, specs, env.runtimeFqn(),
                        env.queryLets(), testBody);
        return new FrameChain(ec, assembled.chain(), assembled.chain(), assembled.relationRooted(), false, env);
    }


    /** A frame's planned CTE under the database judge (leg 3.4 step 2, rung 12): the plan its readers reference instead
     *  of pasting the chain, the type a reader sees it at, and, for a plain class frame, its extent rows. NONE: pasted. */
    public record Cte(com.legend.sql.@Nullable SqlQuery plan,
            com.legend.compiler.element.type.@Nullable ExprType plannedInfo,
            com.legend.sql.@Nullable SqlSelect extentRows) {
        public static final Cte NONE = new Cte(null, null, null);
    }


    /**
     * The renames a statement runs under: {@code base}, widened with the table renames of every {@code execute(...)}
     * the statement REACHES inline or through ordinary lets ({@code let result = execute(...).values} is no frame,
     * batch 80) and of every frame it READS by name ({@code frames}: a frame's name to its renames); null where it
     * reads none. Conflicting renames are refused, never a silent pick (ledger cluster 59). Moved from the body
     * driver's {@code frameReplaceEnv} (the test-is-the-product plan's M3f, B12 item 8): the product's program road
     * widens a statement's environment by it too.
     */
    public static java.util.@Nullable Map<String, String> renames(TypedSpec stmt,
            Map<String, Map<String, String>> frames, Map<String, String> base,
            List<TypedSpec> letPrefix, SpecCompiler specs) {
        Map<String, String> union = null;
        Map<String, String> reached = SqlPostProcessors
                .reachableRenames(stmt, v -> Lets.bound(v, letPrefix), v -> v instanceof
                        TypedUserCall
                        ? new UserCallInliner(specs)
                                .inlineBody(List.of(v)).get(0) : v);
        if (!reached.isEmpty()) {
            union = new LinkedHashMap<>(base);
            union.putAll(reached);
        }
        for (var e : frames.entrySet()) {
            if (e.getValue().isEmpty()
                    || !UserCallInliner.referencesVar(stmt, e.getKey())) {
                continue;
            }
            if (union == null) {
                union = new LinkedHashMap<>(base);
            }
            for (var r : e.getValue().entrySet()) {
                String prev = union.putIfAbsent(r.getKey(), r.getValue());
                if (prev != null && !prev.equals(r.getValue())) {
                    throw new IllegalStateException("conflicting table"
                            + " renames for '" + r.getKey() + "': '" + prev
                            + "' vs '" + r.getValue() + "'");
                }
            }
        }
        return union;
    }


    /** THE REFUSAL of legend-engine's result envelope (Phase 6's B5, 2026-11-17, the orchestrator's ruling): by name,
     *  pointing to the product's result writers -- at planning, on every door, for a relation's, a serialized root's
     *  and a class root's envelope that no door printed at the edge (part B's B8a and B8b, 2026-11-30: until then the
     *  product's form of the planner's ExecutedValues kind and the product's facet at lowering). The product's lowering
     *  form's until 2026-12-03 ({@code lowering.ProductLoweringForms}, deleted with its kind, census C12d). */
    static com.legend.error.ModelException envelopeRefused() {
        return new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.LOWER,
                "executeLegendQuery's result is legend-engine's JSON: a compatibility door prints it at the edge where"
                        + " a test reads it by a walk of legend-pure's JSON functions; the product writes a query's rows"
                        + " by its result writers (JSON, CSV, Arrow)");
    }
}

