// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.builtin.Pure;
import com.legend.compiler.element.ClassLayouts;
import com.legend.compiler.element.EqualityKeys;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.ResultEnvelopeSplice;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.StatementEffects;
import com.legend.compiler.spec.UserCallInliner;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedNewInstance;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedTableReference;
import com.legend.error.NotImplementedException;
import com.legend.lowering.Lowerer;
import com.legend.lowering.SqlPostProcessors;
import com.legend.plan.PlanRows;
import com.legend.platform.Feature;
import com.legend.resolver.DriverPkAppend;
import com.legend.resolver.ImportDataFlowAppend;
import com.legend.resolver.StoreResolver;
import com.legend.sql.SqlQuery;
import com.legend.sql.dialect.SqlDialect;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * THE BODY PLANNER (the planner-driver seam program's S2, docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md §3.3), grown
 * kind by kind as a strangler: what the body driver asks to have a statement planned, over the body's planning half
 * ({@link PlanEnv}) and never a session. S2g's first move (2026-10-31): the statement resolver every site constructs
 * ({@link #resolver}: the query's lets and the handles' rows ride every resolution), the Lowerer a statement lowers
 * with and the plan-preparation ladder ({@link #lowererFor}, {@link #lowerAndPrepare}), the run's feature flags, an
 * execute call's bound context, and a value's road to its executable body (the lets spliced, the user calls inlined,
 * the natives staged, the stores resolved and checked: {@link #sideBody}). The driver keeps what runs.
 */
public final class BodyPlanner {

    private BodyPlanner() {
    }

    /** THE statement resolver: the query lets and the registered handle
     * rows ride every resolution (one construction, every site).
     * {@code outside}: the model's and the mappings' code the resolver
     * stamps as outside any store query (the edition program's step 2: the
     * door's edition decides it per statement; a road that plans for no
     * door's edition passes {@code StampedCode.NONE}). */
    public static StoreResolver resolver(
            SpecCompiler specs, PlanEnv env, com.legend.resolver.StampedCode outside) {
        return new StoreResolver(env.ctx(), specs, outside)
                // P2 (2026-12-02): which database, settled for the statement's (OfTheDatabase); and the flags its
                // execution runs under, settled into the functions they make of its calls (L4, 2026-12-03: the flags
                // written in the statements are the environment's by here, ProductStatements and EnginePlans)
                .withDatabaseSettled(n -> com.legend.compiler.spec.edition.OfTheDatabase.settle(n, env::database,
                        featuresOf(env, List.of()), env.ctx()))
                // (a graph fetch's key arguments in the plan's style, D1.2: gone 2026-12-03, census C06 -- a key is the
                // call as Pure writes it on every door, legend-engine's door re-spells it)
                .withLetBindings(env.queryLets()).withPlanRows(env.planRows())
                .withHandleRegistrar(pn -> {
                    // an INLINE handle met by the resolver: build its rows
                    // now (the let-time path for let-bound handles)
                    PlanAllocations.registerHandleRows("", pn, List.of(), specs, env);
                    return env.planRows().get(PlanRows.scopeId(pn));
                });
    }

    /** The feature flags an execution runs under: the executing frame's own
     *  (its execute call's context argument), the runner's defaults
     *  (ExecuteOptions.features) and the query's own {@code withFeatureFlags} --
     *  the sources, merged ONCE here, and a flag nothing consumes refused by name
     *  here ({@link Feature#answered}; L4 of the one-edition program, 2026-12-03:
     *  the one place the flags are read). */
    public static Set<Feature> featuresOf(PlanEnv env,
            List<TypedSpec> body) {
        Set<Feature> all =
                EnumSet.noneOf(Feature.class);
        if (env.frame() != null) {
            all.addAll(env.frame().features());
        }
        all.addAll(env.features());
        all.addAll(ExecutionContext.treeFeatures(body));
        return Feature.answered(all.isEmpty() ? Set.of() : Collections.unmodifiableSet(new LinkedHashSet<>(all)));
    }

    /** {@code env} with the feature flags {@code statements} run under settled before they are prepared
     *  ({@link #featuresOf}: a flag nothing consumes refused by name here) -- a product statement's, an assert side's
     *  and a query's outside any program alike (2A of the one-seam program's build 2, 2026-12-04). */
    static PlanEnv settled(PlanEnv env, List<TypedSpec> statements) {
        return env.withFeatures(featuresOf(env, statements));
    }

    public static void collectStores(TypedSpec n, Set<String> out) {
        if (n instanceof TypedTableReference tr) {
            out.add(tr.store());
        }
        for (TypedSpec c : n.children()) {
            collectStores(c, out);
        }
    }

    /** ONE VALUE expression through the ordinary back half (G½ inline →
     * H resolve → lower/execute) — the assert-verdict arm's side
     * evaluator. The same sequence as the generic statement tail. */
    /** LOWER → post-process → two-phase dynamic pivot → deferred
     * relation-toString resolution: the whole plan-preparation ladder
     * (split from executeTyped at the 250-line shape guard). */
    static SqlQuery lowerAndPrepare(
            List<TypedSpec> body, PlanEnv env, ModelContext ctx,
            SqlDialect dialect, boolean identity) {
        return lowerAndPrepare(body, env, ctx, dialect, identity, false);
    }

    /** {@link #lowerAndPrepare(java.util.List, PlanEnv, ModelContext, com.legend.sql.dialect.SqlDialect,
     *  boolean)}; {@code named}: the query's columns named in its select, in its relation's
     *  order (Lowerer.namedColumns: a staged table takes them by position). The two schema reads here (a static
     *  pivot's keys, a deferred relation's columns) go through the session seam (track B's B1a, 2026-10-29). */
    static SqlQuery lowerAndPrepare(
            List<TypedSpec> body, PlanEnv env, ModelContext ctx,
            SqlDialect dialect, boolean identity, boolean named) {
        Lowerer lowerer = lowererFor(body, env, ctx, identity);
        // the lets the body still READS, the statements' own rule (ProductStatements.seeded): until 2026-11-29 an
        // assert's side was handed every let of the test's body, read or not, and each was lowered whole on trial
        // (SeedableLets) for every side -- 3.5 s of a relational corpus run, most of it walking a Database's or a
        // Schema's layouts to learn the class has no SQL type (docs/records/corpus-speed-2026-11-29.md)
        SqlQuery plan = lowerer.lower(ProductStatements.seeded(body, env, ctx));
        // post-process; a dynamic pivot stays dynamic: its plan is keyed where it is planned (JudgePlans, PlanMaker.keyed:
        // its keys read when the plan runs), never staticized by a read at planning (the seam program's S3a, 2026-10-31)
        plan = SqlPostProcessors.applyRecorded(plan,
                env.tableReplace(),
                env.postProcessors().extractCtes(),
                env.postProcessors().nonExecutable());
        // (a dynamic pivot's text over columns nothing names: refused AT LOWERING since 2026-11-18, J40's
        // DeferredTdsString deletion -- lite's own text's refusal since B2b S5a and S5b, ProductRelationText)
        return named ? lowerer.namedColumns(plan) : plan;
    }

    /** The Lowerer a statement's body lowers with (lowerAndPrepare's and the store write's): the model's layouts,
     *  keys, time zone and the body's features. */
    static Lowerer lowererFor(List<TypedSpec> body, PlanEnv env,
            ModelContext ctx, boolean identity) {
        // F13: the verdict-side lane's layouts carry the canon rider too;
        // the value lane's are the object layout (docs/OBJECT_IDENTITY_2026_10_20.md
        // §3.1): every object its __id and __type, so equal() compares a
        // keyless class's objects by identity, never as structs.
        // the environment's time zone and relation-text facet (PlanEnv.configure, B17 2026-11-17)
        Lowerer lowerer = env.configure(new Lowerer(
                t -> identity ? ClassLayouts.layoutOf(ctx, t, true)
                        : ClassLayouts.objectLayoutOf(ctx, t),
                f -> ctx.findClass(f).isPresent(), ctx.implementations())
                .sharingRelations(!env.postProcessors().extractCtes()))
                .withFloatLiteralKind(env::floatLiteralKind);
        // D91: the <<equality.Key>> resolver rides EVERY lane — equal()
        // over keyed instances is the key relation on the execute path
        // too (the structural fallback erased class identity and read
        // non-key fields). Identity minting stays verdict-lane-only.
        lowerer = lowerer.withInstanceKeys(t2 -> EqualityKeys.resolve(ctx, t2));
        lowerer = identity ? lowerer.withInstanceIds(env.instanceIds()::idOf)
                : lowerer.withObjectIdentity(env.instanceIds()::idOf).withDeclaredEgress();
        // the query's feature flags: settled by the resolver into the functions they make (OfTheDatabase); none
        // reaches the lowering, and a flag with no consumer is refused by name where they are read (L4, 2026-12-03)
        featuresOf(env, body);
        lowerer = lowerer.withOptions(env.options());
        // the trace stamps the environment's frames carry as activity cells (M9c): each a String plan parameter the
        // statement binds, as the program road binds every stamp it minted (PlanMaker.withStamps)
        for (String stamp : env.stamps()) {
            // a String[1], typed as a declared parameter is (the comment column's type: ProgramFrames.stampSlots)
            lowerer = lowerer.bindPlanParam(new QueryParameters.Declared(stamp,
                    com.legend.compiler.element.type.Type.Primitive.STRING,
                    com.legend.compiler.element.type.Multiplicity.Bounded.ONE).slot());
        }
        return RootComparison.asking(lowerer, body, env, ctx, identity);
    }

    /** A VALUE as the executor's body: the let prefix spliced, user calls inlined (with the caller's frames), checked,
     *  stores resolved -- the ONE road both the driver's evalValue and planValue take (leg 3.1b: the audit's one real
     *  duplication), through the planner's one preparation ({@link #side}). */
    static List<TypedSpec> sideBody(TypedSpec value, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env,
            ResultEnvelopeSplice.@Nullable Frames frames) {
        return resolvedSide(side(value, letPrefix, specs, env, frames), specs);
    }

    /** A body prepared to the planner's point after inlining ({@link #inlined}): {@code body}, as the inliner left it
     *  (its lets dissolved into their readers), checked -- the form a literal-only side is FOLDED from, and the form
     *  the resolver plans; and {@code env}, the environment it was prepared in. */
    public record Inlined(List<TypedSpec> body, PlanEnv env) {
        public Inlined {
            body = List.copyOf(body);
        }
    }

    /**
     * THE PLANNER'S ONE PREPARATION TO ITS POINT AFTER INLINING (the one-seam program's build 2, 2026-12-04; spike F:
     * until then two inliner set-ups, a statement's, {@code ProductStatements.inline}, and a side's, {@code
     * inlinedSide}, three ways into the point). {@code statements} (the lets before a value, then the value) in
     * {@code env} (its feature flags settled by its caller before it is prepared, a side's as a statement's), inlined
     * by ONE inliner set-up --
     * a test body's code stamped around its frames where {@code testBody}, its objects' sites under the statement's
     * {@code mark} (null: none), its frames read through {@code frames} (null: none in scope) and inlined once more,
     * once at most, where it pasted a frame more than once that they can read by reference ({@link Pasted#again}), its last
     * {@code execute(...)} read as its frame's rows where {@code frameAnswered} -- then the lets it still READS put in
     * the environment (a let dissolved everywhere is neither bound in the resolver, where it would rename a lambda
     * parameter of its name, nor seeded), with those of {@code framesLets} it reads, and each statement checked
     * ({@link StepAfterInlining#checked}: a call of a function whose value the core does not compute refused by name,
     * register S427). Every statement, assert side and helper root the planner prepares comes through here. (Until
     * build 3 of the one-edition program's commit Z, 2026-12-04, each statement was handed here to the step after
     * inlining a program installed, which could answer a call in place; the step is deleted, and with it the second
     * form this record kept for the host judge's fold, the statement as the inliner left it beside the step's.)
     */
    static Inlined inlined(List<TypedSpec> statements, @Nullable Integer mark, boolean testBody,
            boolean frameAnswered, ResultEnvelopeSplice.@Nullable Frames frames,
            Map<String, TypedSpec> framesLets, SpecCompiler specs, PlanEnv env) {
        Pasted first = frames == null ? null : new Pasted(frames);
        UserCallInliner inliner = UserCallInliner.ofTestBody(specs,
                first == null ? null : ResultEnvelopeSplice.hook(first), testBody);
        List<TypedSpec> body = frameAnswered(inliner.inlineBody(new ArrayList<>(statements), mark, true), first,
                frameAnswered);
        // inlined once more, once at most, where the first inlining pasted a frame more than once that its frames can
        // read by reference (M3g, B10's rule: one code, the same on every road)
        ResultEnvelopeSplice.@Nullable Frames again = first == null ? null : first.again(body);
        if (again != null) {
            inliner = UserCallInliner.ofTestBody(specs, ResultEnvelopeSplice.hook(again), testBody);
            body = frameAnswered(inliner.inlineBody(new ArrayList<>(statements), mark, true), again, frameAnswered);
        }
        Map<String, TypedSpec> lets = inliner.queryLets();
        // the consumed lets the body still READS free: the resolver's bindings and the lowering's seeds (a graph-tree
        // qualifier's argument keeps its source spelling and reads its let: the corpus's `customer($processingDate,
        // $businessDate)` over an executeLegendQuery lambda's parameters, M10c item 12); and the lets the frames'
        // chains consumed, read free here -- on every road, a side's too
        Set<String> read = com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(body);
        lets.forEach((name, value) -> {
            if (read.contains(name)) {
                env.queryLets().put(name, value);
            }
        });
        framesLets.forEach((name, value) -> {
            if (read.contains(name)) {
                env.queryLets().putIfAbsent(name, value);
            }
        });
        return new Inlined(StepAfterInlining.checked(body), env);
    }

    /** {@code body} with its last statement, an {@code execute(...)} of a relation-rooted query at its root, read as
     *  its frame's chain where {@code frameAnswered} (a test program's answer: {@code ProductStatements.prepare}); as
     *  it is otherwise. */
    private static List<TypedSpec> frameAnswered(List<TypedSpec> body,
            ResultEnvelopeSplice.@Nullable Frames frames, boolean frameAnswered) {
        if (!frameAnswered || body.isEmpty()
                || !(body.get(body.size() - 1) instanceof TypedNativeCall ec)
                || NativeFn.Handle.of(ec.callee().id()).orElse(null) != NativeFn.Handle.EXECUTE) {
            return body;
        }
        ResultEnvelopeSplice.View view = java.util.Objects.requireNonNull(frames,
                "a frame's rows answered with no frames").inlineExecute(ec, false);
        if (!view.relationRooted()) {
            return body;
        }
        List<TypedSpec> out = new ArrayList<>(body);
        out.set(out.size() - 1, view.chain());
        return out;
    }

    /** The frames ONE inlining reads ({@link #inlined}), each frame it asks for kept with the chain a paste of it
     *  places, to count once the inlining ends (B10's rule, per statement: a frame read once is pasted where it is
     *  read; one pasted more than once is read by reference by a second inlining, where its frames can read it so). */
    private static final class Pasted implements ResultEnvelopeSplice.Frames {
        private final ResultEnvelopeSplice.Frames frames;
        private final Map<String, TypedSpec> chains = new LinkedHashMap<>();

        Pasted(ResultEnvelopeSplice.Frames frames) {
            this.frames = frames;
        }

        /** The frames of a second inlining, those this inlining's {@code body} pastes more than once read by
         *  reference where they can be ({@link #readingAsCte}); null when it pastes none more than once, or none can
         *  be. A paste is the frame's chain itself, by identity: the hook is asked for a frame by its other readers too
         *  (its activities, its SQL text, its size), which paste nothing (the M3 audit's B4). */
        ResultEnvelopeSplice.@Nullable Frames again(List<TypedSpec> body) {
            Set<String> twice = new LinkedHashSet<>();
            chains.forEach((name, chain) -> {
                if (pastes(body, chain) > 1) {
                    twice.add(name);
                }
            });
            return twice.isEmpty() ? null : readingAsCte(twice);
        }

        @Override
        public ResultEnvelopeSplice.@Nullable View frame(String name) {
            ResultEnvelopeSplice.View v = frames.frame(name);
            if (v != null) {
                chains.putIfAbsent(name, v.chain());
            }
            return v;
        }

        @Override
        public ResultEnvelopeSplice.View inlineExecute(TypedNativeCall ec, boolean eager) {
            return frames.inlineExecute(ec, eager);
        }

        @Override
        public @Nullable String relationalActivitySql(String frameName, long activityNumber) {
            return frames.relationalActivitySql(frameName, activityNumber);
        }

        @Override
        public @Nullable String relationalActivitySql(TypedNativeCall ec) {
            return frames.relationalActivitySql(ec);
        }

        @Override
        public ResultEnvelopeSplice.@Nullable Frames readingAsCte(Set<String> pastedTwice) {
            return frames.readingAsCte(pastedTwice);
        }
    }

    /** How many times {@code chain} (by identity: a pasted read places the frame's chain itself) stands in
     *  {@code body}. */
    private static int pastes(List<TypedSpec> body, TypedSpec chain) {
        int n = 0;
        java.util.ArrayDeque<TypedSpec> todo = new java.util.ArrayDeque<>(body);
        while (!todo.isEmpty()) {
            TypedSpec t = todo.pop();
            if (t == chain) {
                n++;
                continue;
            }
            todo.addAll(t.children());
        }
        return n;
    }

    /** A query's own code outside any program, resolved ({@link #resolvedQuery}): what the resolver made of it, and
     *  the sets it routed to ({@code StoreResolver#routedSets}). */
    record Resolved(List<TypedSpec> body, List<String> routedSets) {
        Resolved {
            body = List.copyOf(body);
            routedSets = List.copyOf(routedSets);
        }
    }

    /** A QUERY'S OWN CODE OUTSIDE ANY PROGRAM -- an execute's chain, for its activity's SQL ({@code PlanAllocations}),
     *  and a resolved query, for its lineage ({@code Compiler.lowerResolved}) -- prepared and resolved as the product's
     *  statement road prepares and resolves a statement ({@code ProductStatements}): its feature flags settled
     *  ({@link #settled}); prepared by the one preparation ({@link #inlined}: no frames, no mark, no test body's code;
     *  its lets kept where read, each statement checked); resolved under those flags and the stamp its shape gives its
     *  mapping code ({@code ProductStatements.stampOf}), for {@code mappingFqn} (null: the runtime's). (2A of the
     *  one-seam program's build 2 and its third audit's M2, 2026-12-04: until then each its own inliner, with no
     *  refusal after inlining, under no stamp, the activity under its environment's flags alone, the lineage under
     *  none.) */
    static Resolved resolvedQuery(List<TypedSpec> statements, @Nullable String mappingFqn, SpecCompiler specs,
            PlanEnv env) {
        PlanEnv settled = settled(env, statements);
        List<TypedSpec> body = inlined(statements, null, false, false, null, Map.of(), specs, settled).body();
        StoreResolver resolver = resolver(specs, settled, ProductStatements.stampOf(body));
        return new Resolved(resolver.resolve(body, settled.runtimeFqn(), mappingFqn, List.of()), resolver.routedSets());
    }

    /** {@link #resolvedQuery} on a statement road's environment for {@code runtimeFqn} in {@code style} (the product's,
     *  from the root {@code Compiler}'s {@code lowerResolved}: an already resolved query's statements typed on their
     *  own, a nested query's SQL read for its lineage). */
    public static List<TypedSpec> resolvedQuery(List<TypedSpec> statements, SpecCompiler specs, ModelContext ctx,
            @Nullable String runtimeFqn, @Nullable String mappingFqn, com.legend.database.PlanStyle style) {
        return resolvedQuery(statements, mappingFqn, specs, ProductStatements.env(ctx, runtimeFqn, Set.of(),
                new LinkedHashMap<>(), style)).body();
    }

    /** {@code value}, an assert's side or the statement a helper's assert reduces to, after {@code letPrefix},
     *  prepared by the planner's one preparation ({@link #inlined}) as a test body's own code: no statement mark, its
     *  frames the judges' ({@code frames}), never a frame's rows. Its feature flags are settled as a statement's are,
     *  before it is prepared: its own {@code withFeatureFlags}, its lets', the environment's and its frame's, a flag
     *  nothing consumes refused there by name ({@link #settled}); and its lets kept as a statement's are, those it
     *  still reads. (2A of the one-seam program's build 2, 2026-12-04: until then a side was resolved under its
     *  environment's flags alone, its own refused by the lowering where nothing consumed them and unread where
     *  something did, and it kept every let its inliner consumed.) */
    public static Inlined side(TypedSpec value, List<TypedSpec> letPrefix, SpecCompiler specs, PlanEnv env,
            ResultEnvelopeSplice.@Nullable Frames frames) {
        List<TypedSpec> single = new ArrayList<>(letPrefix);
        single.add(value);
        return inlined(single, null, true, false, frames, Map.of(), specs, settled(env, single));
    }

    /** {@code side}'s body, prepared and checked, resolved for execution in the environment it was prepared in (the
     *  stamp a statement's mapping code takes: {@code ProductStatements.stampOf}). */
    public static List<TypedSpec> resolvedSide(Inlined side, SpecCompiler specs) {
        List<TypedSpec> body = new ArrayList<>(side.body());
        return resolvedToExecute(resolver(specs, side.env(), ProductStatements.stampOf(body)), body, side.env());
    }

    /** Phase H for a body that EXECUTES on the env's session: resolved, then every store it touches checked
     *  against the runtime's connections (CrossStoreGuard — one session per query; a store the runtime does
     *  not bind refused). Every execution path resolves through here (C3b: four of the five ran unchecked). */
    public static List<TypedSpec> resolvedToExecute(StoreResolver resolver,
            List<TypedSpec> body, PlanEnv env) {
        List<TypedSpec> resolved = resolver.resolve(body, env.runtimeFqn());
        // C2.2: stores bound to DIFFERENT connections cannot share
        // the one session connection — wall, never wrong-database rows
        CrossStoreGuard.check(resolved, env.ctx(), env.runtimeFqn());
        return resolved;
    }

    /** A statement's body PREPARED over {@code env} (already routed: {@link SystemRoutes}): framed by the execute call
     *  it runs under and ready to plan, or the kind of answer it is given with no plan ({@link Prepared}; the shared
     *  preparation, 2026-10-31: the body driver's prelude decided both while it ran the answers). */
    static Prepared prepare(List<TypedSpec> body, PlanEnv env) {
        ModelContext ctx = env.ctx();
        // a late-bound grid is never pinned here: its columns are the ones its result reports, read when the plan
        // runs (the seam program's S3c, 2026-10-30; until then RawGridSchema.stamp took GridProbe's LIMIT-0 roster)
        // the from being executed IS the frame: its bound context carries the
        // post-processors, the connection's time zone and the options this
        // execution runs under (batch 120 — no static slot). The OUTERMOST
        // from in tree order (an assert side re-plans a spliced chain under a
        // property access; nested froms are the resolver's own wrappers).
        List<TypedFrom> froms =
                ExecutionContext.froms(
                        body.get(body.size() - 1));
        if (!froms.isEmpty()) {
            env = env.withFrame(froms.get(0).context());
            // the frame's own TABLE RENAMES (its runtime's post-processors, R17 C9; the test-is-the-product plan's M3h:
            // a connection's post-processors apply to any query on it, upstream's postprocessor.pure:66-80), merged
            // with the renames the environment holds (an execute frame's), a conflict refused by name
            Map<String, String> own = froms.get(0).context().postProcessors().tableReplace();
            if (!own.isEmpty()) {
                Map<String, String> merged = new LinkedHashMap<>(env.tableReplace());
                for (Map.Entry<String, String> r : own.entrySet()) {
                    String prev = merged.putIfAbsent(r.getKey(), r.getValue());
                    if (prev != null && !prev.equals(r.getValue())) {
                        throw new IllegalStateException("conflicting table renames for '" + r.getKey() + "': '" + prev
                                + "' (the execution's) vs '" + r.getValue() + "' (the from()'s runtime's)");
                    }
                }
                env = env.withTableReplace(merged);
            }
            // the engine's addDriverTablePkForProject option (#45) is PER
            // EXECUTE CALL — the from's own bound option (batch 121):
            // projections gain the driver table's PK columns
            if (froms.get(0).context().driverTablePk()) {
                body = DriverPkAppend.apply(body, ctx);
            }
            // the engine's importDataFlow option (batch 146): the union-row
            // projection gains the union's key threads, derived at chain
            // assembly and carried by the frame's bound context
            if (!froms.get(0).context().importDataFlowColumns().isEmpty()) {
                body = ImportDataFlowAppend.apply(body,
                        froms.get(0).context().importDataFlowColumns(), ctx);
            }
        }
        TypedSpec root = body.get(body.size() - 1);
        // from() is context-only, but its info is the PRE-RESOLUTION
        // declared type — kept: a primitive-many declared root whose
        // resolved source became relation-shaped (scalar ->map lowers to
        // a one-column project) still executes as a VALUE COLLECTION, so
        // the Executor's null-drop applies (pure collections hold no
        // empties — the no-match parent contributes nothing, task #78).
        ExprType declaredInfo = null;
        while (root instanceof TypedFrom fr) {
            if (declaredInfo == null) {
                declaredInfo = fr.info();
            }
            root = fr.source();
        }
        // CATALOG DISPATCH (EFFECT rows, ladder census §10m): the
        // effectful K-natives run their registered arm when evaluation
        // reaches the call — one lookup, no name literals.
        if (root instanceof TypedNativeCall nc
                && NativeFn.Effect.of(nc.callee().id()).isPresent()) {
            return new Prepared.Effect(body, nc, env);
        }
        // A WRITE INTO A STORE TABLE (docs/WRITES_DESIGN_2026_10_18.md §4, L1: write, delete, update, merge): the
        // database runs the statement, and its update count is the write's value. It runs in the query's transaction
        // (BodyDriver.execute: Executor.inTransaction), never through the effect arms (an effect reseeds).
        if (StatementEffects.isStoreWrite(root)) {
            return new Prepared.StoreWrite(body, root, env);
        }
        if (root instanceof TypedNativeCall st
                && Pure.Lite.STAGE.equals(st.callee().qualifiedName())) {
            throw new NotImplementedException("stage(rows) holds rows for the statements after it:"
                    + " it is a let's value (let s = rows->stage()), not a statement's");
        }
        // (a toDDL string generator's text, evaluated here from the plan style's facet, Prepared.DdlText: gone
        // 2026-12-03, census C07b -- a DDL text is a function whose value the core does not compute, written at a
        // compatibility door's input since build 3 of the one-edition program's commit Z, 2026-12-04, compat.UpstreamDdlTexts; one left is
        // refused here by name)
        if (root instanceof TypedNativeCall ds && StepAfterInlining.noValueOfTheCores(ds)) {
            throw StepAfterInlining.refusalOf(ds);
        }
        com.legend.compiler.element.type.@Nullable Type handle = handleType(root, env.ctx());
        if (handle != null) {
            return new Prepared.Handle(handle);
        }
        // (a COLLECTION whose elements include DDL string generators, Prepared.DdlTexts: gone 2026-12-03, census C07b --
        // a compatibility door writes each element's text at its input since build 3 of the one-edition program's commit Z, 2026-12-04)
        // map over an EFFECTFUL lambda ($sqls->map(sql|executeInDb(...))):
        // the source collection evaluates through the pipeline; each
        // element executes the lambda body with the parameter bound (the
        // one statement-orchestration shape the corpus's setup bodies use).
        if (root instanceof TypedMap tm
                && containsEffectfulNode(List.of(tm.mapper()))) {
            return new Prepared.EffectfulMap(body, tm, env);
        }
        return new Prepared.Planned(body, root, declaredInfo, env);
    }

    /** The type of an ORCHESTRATION HANDLE (a connection, a runtime, a connection store): a value the program
     *  passes around and never lowers; null when {@code root} is not one. One rule for the planner and the test
     *  door's body classes ({@code testplan/BodyClass}). */
    public static com.legend.compiler.element.type.@Nullable Type handleType(
            TypedSpec root, ModelContext ctx) {
        if (root instanceof TypedCast castC
                && castC.source()
                        instanceof TypedNativeCall cbe2
                && NativeFn.Effect.CONNECTION_BY_ELEMENT.fqn()
                        .equals(cbe2.callee().qualifiedName())) {
            return castC.info().type();
        }
        if (root instanceof TypedNewInstance rni
                && ("meta::core::runtime::Runtime".equals(rni.classFqn())
                        || "meta::core::runtime::ConnectionStore"
                                .equals(rni.classFqn()))) {
            if (containsEffectfulNode(new ArrayList<>(
                    rni.properties().values()))) {
                throw new IllegalStateException("^" + rni.classFqn()
                        + "(...) constructor argument carries an"
                        + " executeInDb-family effect; the orchestration-"
                        + "handle arm never evaluates arguments");
            }
            return rni.info().type();
        }
        // TYPE-driven handle rule (XStore slice 2b): a CONNECTION/RUNTIME-
        // typed VALUE is an orchestration handle regardless of expression
        // shape — the corpus's connection-picking idiom
        // (testRuntime().connectionStores->filter(c|...)->toOne()) must
        // never lower to SQL (it list_filter'd a struct literal). Same
        // effect guard as the ctor arm: nested effects never drop silently.
        if (root.info().type()
                instanceof Type.ClassType hct
                // Nil (the []-born BOTTOM type) subtypes EVERYTHING —
                // including Connection — but a Nil-typed root is an empty
                // VALUE ([]->tail() is an empty collection), never an
                // orchestration handle: the handle arm returned Scalar(null)
                // where the caller expects an empty Collection
                && !PlatformTypes.isNil(hct)
                && ("meta::core::runtime::Runtime".equals(hct.fqn())
                        || "meta::core::runtime::ConnectionStore".equals(hct.fqn())
                        || ctx.isSubtype(hct.fqn(),
                                "meta::core::runtime::Connection"))) {
            if (containsEffectfulNode(List.of(root))) {
                throw new IllegalStateException("a connection-typed value"
                        + " expression carries an executeInDb-family effect;"
                        + " the orchestration-handle arm never evaluates it");
            }
            return root.info().type();
        }
        return null;
    }

    /** Does any node in these (post-inline) trees carry a REAL K effect?
     * An executeInDb whose SQL is a literal SELECT is provably read-only
     * (the corpus prints such probes) and does not count. */
    public static boolean containsEffectfulNode(List<TypedSpec> nodes) {
        for (TypedSpec n : nodes) {
            if (n instanceof TypedNativeCall nc
                    && NativeFn.Effect.isDbEffect(nc.callee().id())
                    && !isLiteralSelect(nc)) {
                return true;
            }
            if (containsEffectfulNode(n.children())) {
                return true;
            }
        }
        return false;
    }

    public static boolean isLiteralSelect(
            TypedNativeCall nc) {
        String fqn = nc.callee().qualifiedName();
        boolean sqlCarrier = NativeFn.Effect.EXECUTE_IN_DB.fqn().equals(fqn);
        return sqlCarrier && !nc.args().isEmpty()
                && nc.args().get(0)
                        instanceof TypedCString cs
                && cs.value().strip().toLowerCase(Locale.ROOT)
                        .startsWith("select");
    }

    /** A value's plan with no canon wrap, planned with no session: the plan and its root. */
    public record Bare(SqlQuery plan, TypedSpec root) {
    }

    /** {@code value}'s plan as a side reads it (the lets spliced, the user calls inlined, the natives staged, the stores
     *  resolved, the system route's catalog's dialect taken, the body prepared and lowered on the identity lane), or null when
     *  the value is answered with no plan ({@link Prepared}). The driver's {@code planBare} with no rider, no splice
     *  hook and no session: nothing opened, nothing run (the frame's planned CTE reads it, through its one entry,
     *  {@code FramePlanner.bareLowering}: the CTE the test planner's since step 9's S9, 2026-11-30). */
    static @Nullable Bare bare(TypedSpec value, List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env) {
        List<TypedSpec> body = sideBody(value, letPrefix, specs, env, null);
        SystemRoutes.Route route = SystemRoutes.of(body, env);
        PlanEnv routed = route == null ? env : SystemRoutes.onCatalog(env, route);
        if (!(prepare(body, routed) instanceof Prepared.Planned p)) {
            return null;
        }
        return new Bare(lowerAndPrepare(p.body(), p.env(), p.env().ctx(), p.env().writtenIn(), true), p.root());
    }

    /** The test-data generator's VIEW fetch (B2d.3 of the total-wall program, 2026-11-11; the design's §2.3): the view's
     *  lifted function (E.5, reached through the include closure like a table) as the compiler's relation -- the same
     *  node a user's read of the view inlines to -- each table it reads, by physical name, read from {@code tables}
     *  (the generator's clause that fetched it) for each identity of {@code reads}: the reload's swap
     *  ({@link com.legend.compiler.spec.typed.TypedTableSwap}, upstream's {@code fixTables} over its temporary tables),
     *  planned like any query with no session. Planning only: the statement is the generator's to send. */
    public static SqlQuery viewFetch(String db, String view, java.util.Set<String> reads, Map<String, SqlQuery> tables,
            SpecCompiler specs, PlanEnv env) {
        TypedFunction fn = env.ctx().findViewFunction(db, view)
                .orElseThrow(() -> new NotImplementedException(
                        "testDataGen: view '" + view + "' is not a view of '" + db + "'"));
        TypedSpec relation = specs.viewRelation(fn);
        Bare b = bare(com.legend.compiler.spec.GeneratorSplice.overSlice(relation, reads, tables), List.of(), specs,
                env);
        if (b == null) {
            throw new NotImplementedException(
                    "testDataGen: view '" + view + "' planned to a host answer, not a query");
        }
        return b.plan();
    }
}
