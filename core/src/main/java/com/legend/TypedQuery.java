// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.planner.CrossStoreGuard;
import com.legend.planner.PlanMaker;
import com.legend.planner.QueryParameters;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * A query typed ONCE against a compiled model ({@link Compiler#query}; C2b,
 * docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md): its result type, the target it names, its typed
 * expression and its plan all come off this one object. Each replaces a {@code Compiler} static that took the model as
 * TEXT and compiled it again per question. Its lowering does not: that is the planner's own step, reached from outside
 * the planners by a listed entry alone ({@code ArchitectureTest.PLANNER_ENTRIES_ONLY}; the final audit of 9af16fbe58,
 * 2026-11-14).
 */
public final class TypedQuery {

    private final ModelContext ctx;
    private final com.legend.protocol.spec.ValueSpecification resolved;
    private final SpecCompiler specs;
    private @com.legend.base.Nullable List<TypedSpec> body;
    /** Lite's own planning options this query is planned under (none unless asked for: {@link #withOptions}). */
    private final java.util.Set<com.legend.platform.PlanOption> options;
    /** The plan-text natives' answers this query is planned with: none ({@code NoPlanTexts.NONE}, every query door's)
     *  unless a test planner installed the tests' harness's ({@link #withPlanTexts}; C07b, L7, 2026-12-03). */
    private final com.legend.planner.PlanTexts planTexts;

    /** Whether the body is a rewrite's ({@link #withBody}), not the typing of {@code resolved}. */
    private final boolean bodyRewritten;

    TypedQuery(ModelContext ctx, com.legend.protocol.spec.ValueSpecification resolved) {
        this.ctx = ctx;
        this.resolved = resolved;
        this.specs = new SpecCompiler(ctx);
        this.options = java.util.Set.of();
        this.planTexts = com.legend.planner.NoPlanTexts.NONE;
        this.bodyRewritten = false;
    }

    /** This query with {@code body} as its typed statements (a body the test door rewrote statement for statement, the
     *  places kept: {@code LetPlanner.unreadAsStatements}); the model, the resolved query and the spec compiler shared.
     *  An internal of the execution door's, public for the driver's tests as {@link #specs} is. */
    public TypedQuery withBody(List<TypedSpec> body) {
        TypedQuery q = new TypedQuery(ctx, resolved, specs, options, planTexts, true);
        q.body = List.copyOf(body);
        return q;
    }

    /** This query typed in {@code edition}: the one value a door hands the core for meaning (the one-edition
     *  program's E-2, 2026-12-01; until then a comparison setting, {@code comparing(CrossTypeRule)}): what each
     *  edition-dependent construct means, in the query and in every body it reaches
     *  ({@code compiler.spec.edition.EditionRules}). A new query with its own spec compiler -- typed bodies are
     *  remembered per query, so a model held for two audiences never hands one the other's typing -- and nothing typed
     *  yet; a door asks for it where it types the query, before anything reads the body. Refused for a query whose body
     *  was rewritten ({@link #withBody}): the rewrite would be lost. */
    public TypedQuery inEdition(com.legend.compiler.spec.edition.Edition edition) {
        return retyped(() -> new SpecCompiler(ctx, edition));
    }

    /** This query typed in the admitted edition, each function's body it reaches in its own package's (P4, the
     *  one-edition program's proof, 2026-12-02: mixed editions). */
    public TypedQuery inEditions(com.legend.compiler.spec.edition.Editions editions) {
        return retyped(() -> new SpecCompiler(ctx, editions));
    }

    /** This query typed for a reading that is no compile check ({@code SpecCompiler.unchecked}): lite's comparison
     *  functions, and no comparison across types checked -- for a measurement that plans a compatibility door's code in
     *  the product's style. */
    public TypedQuery unchecked() {
        return retyped(() -> SpecCompiler.unchecked(ctx));
    }

    private TypedQuery retyped(java.util.function.Supplier<SpecCompiler> with) {
        if (bodyRewritten) {
            throw new IllegalStateException("a query whose body was rewritten is not typed again in another edition:"
                    + " the door sets it where it types the query");
        }
        return new TypedQuery(ctx, resolved, with.get(), options, planTexts, false);
    }

    /** This query planned under lite's own planning options ({@link com.legend.platform.PlanOption}: each off unless
     *  asked for -- the tests ask for {@code DETERMINISTIC_AS_OF}). */
    public TypedQuery withOptions(java.util.Set<com.legend.platform.PlanOption> o) {
        TypedQuery q = new TypedQuery(ctx, resolved, specs,
                o.isEmpty() ? java.util.Set.of() : java.util.Collections.unmodifiableSet(java.util.EnumSet.copyOf(o)),
                planTexts, bodyRewritten);
        q.body = body;
        return q;
    }

    /** The planning options this query is planned under. */
    public java.util.Set<com.legend.platform.PlanOption> options() {
        return options;
    }

    /** This query planned with {@code texts} answering legend-engine's plan-text natives (C07b of the one-edition
     *  census, L7, 2026-12-03; the user: "3/ okay", a hook of the tests' harness): set by the test planner alone, from the
     *  options the harness's door definition made, so the body's own statements are planned with them as its asserts
     *  are ({@code testplan.PlanningOptions#upstreamPlans}). Every query door plans with none: each call is refused by
     *  name ({@code NoPlanTexts.NONE}). */
    public TypedQuery withPlanTexts(com.legend.planner.PlanTexts texts) {
        TypedQuery q = new TypedQuery(ctx, resolved, specs, options,
                java.util.Objects.requireNonNull(texts, "the plan-text natives' answers"), bodyRewritten);
        q.body = body;
        return q;
    }

    /** The plan-text natives' answers this query is planned with ({@link #withPlanTexts}). */
    public com.legend.planner.PlanTexts planTexts() {
        return planTexts;
    }

    private TypedQuery(ModelContext ctx, com.legend.protocol.spec.ValueSpecification resolved, SpecCompiler specs,
            java.util.Set<com.legend.platform.PlanOption> options, com.legend.planner.PlanTexts planTexts,
            boolean bodyRewritten) {
        this.ctx = ctx;
        this.resolved = resolved;
        this.specs = specs;
        this.options = options;
        this.planTexts = planTexts;
        this.bodyRewritten = bodyRewritten;
    }

    /** The compiled model this query is typed against. */
    public ModelContext context() {
        return ctx;
    }

    /** The spec compiler the query's statements are typed by (a user function's body is compiled through it). This
     *  and the members below (resolved, body, writes) are the planner's and the test planner's internals, public since
     *  step C (D73, 2026-10-30) because the machinery left this package; the product API of a typed query is plan,
     *  executionPlan, projectPlan, resultType, expression, target and parameters (lower and lowerer went with the user's
     *  ruling of 2026-11-13, option (b): the lowering is the planner's own). */
    public SpecCompiler specs() {
        return specs;
    }

    /** The name-resolved query the body is typed from (the body driver reads a parameterless lambda's protocol
     *  statements off it: the source-shaped lets a handle's rows are built from; track B's B2, 2026-10-29). */
    public com.legend.protocol.spec.ValueSpecification resolved() {
        return resolved;
    }

    /** The query's statements typed as a query body (Phase G), once. */
    public List<TypedSpec> body() {
        List<TypedSpec> b = body;
        if (b == null) {
            b = List.copyOf(specs.typeQueryBodyMarked(resolved));
            body = b;
        }
        return b;
    }

    /**
     * The TYPE of the query's result, compile-only — upstream {@code pure/v1/compilation/lambdaRelationType}'s fact
     * (U2): the last statement's type. No runtime, no store resolution, no lowering.
     */
    public com.legend.compiler.element.type.ExprType resultType() {
        List<TypedSpec> b = body();
        return b.get(b.size() - 1).info();
    }

    /** The query's declared parameters ({@code {minQty: Integer[1]|...}}), in order, at the types its body is typed
     *  with; none for a query that declares none. A parameter must declare its type: a query lambda with an untyped
     *  parameter is typed as a lambda VALUE ({@link SpecCompiler#typeQueryBody}), not as a query over parameters, and is
     *  refused here by name. */
    public List<QueryParameters.Declared> parameters() {
        if (!(resolved instanceof com.legend.protocol.spec.LambdaFunction lf)) {
            return List.of();
        }
        List<QueryParameters.Declared> out = new java.util.ArrayList<>(lf.parameters().size());
        for (com.legend.protocol.spec.Variable p : lf.parameters()) {
            if (p.type() == null) {
                throw new IllegalArgumentException("query parameter '" + p.name()
                        + "' declares no type: a query's parameters are typed ({" + p.name() + ": String[1]|...})");
            }
            com.legend.compiler.element.type.ExprType t = specs.declaredParameterType(p);
            out.add(new QueryParameters.Declared(p.name(), t.type(), t.multiplicity()));
        }
        return List.copyOf(out);
    }

    /** The query typed as ONE expression (Phase G): its typed HIR, the front half only. */
    public TypedSpec expression() {
        return specs.typeExpression(resolved);
    }

    /** The {@link Compiler.Target} the query names: the database its {@code #>{db...}#} accessor reads, off the typed
     *  tree by node type. Its runtime is {@link #runtime}'s, one rule for every door. */
    public Compiler.Target target() {
        String store = null;
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>(body());
        while (!work.isEmpty()) {
            TypedSpec n = work.poll();
            if (store == null
                    && n instanceof com.legend.compiler.spec.typed.TypedTableReference r) {
                store = r.store();
            }
            work.addAll(n.children());
        }
        return new Compiler.Target(store);
    }

    /** The runtime the query runs on: {@code given}, else the one its {@code ->from}s name, a from() inside a function
     *  it calls included (read after G½); a query naming several and given none is refused by name; null where it
     *  names none. Every door's one rule ({@code PlanMaker.runtimeOf}; the checkpoint tenets audit's 1, 2026-11-10). */
    public @com.legend.base.Nullable String runtime(@com.legend.base.Nullable String given) {
        return com.legend.planner.PlanMaker.runtimeOf(this, given);
    }

    /** Whether the query is a program that changes a store (docs/WRITES_DESIGN_2026_10_18.md §8, leg 7): a statement
     *  writes a store table ({@code StatementEffects.writesStore}), or a let stages rows for the writes after it. */
    public boolean writes() {
        java.util.Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        for (TypedSpec s : body()) {
            if (com.legend.compiler.spec.StatementEffects.writesStore(s, specs, memo)
                    || com.legend.resolver.StagedRows.rowsOf(s) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * The query planned for {@code runtime} as a TEXT plan: its execution plan's one answering statement -- its text,
     * the root's type and its result shape -- with the statement's target (its session statements and the LOADS that
     * establish it: test data, a project's Data, a {@code data:} source's session table) and its slots (a {@code file:}
     * source's path the run binds) carried beside it (B3, docs/TOTAL_WALL_START_HERE_2026_11_11.md §5.2: "the text plan
     * renders from the execution plan"; until then it lowered the query again and refused a live source by name). A
     * query whose plan answers through no one statement (a program that writes, a pivot whose columns the data names, a
     * value the program wrote) is refused by name: its text would not be what runs.
     */
    public com.legend.plan.QueryPlan plan(@com.legend.base.Nullable String runtime) {
        return plan(runtime, com.legend.database.PlanStyle.PRODUCT);
    }

    /** {@link #plan(String)} with its statement written in {@code dialects}' dialects (the spelling hook, D1.0:
     *  pure/v1's generatePlan, at the edge). */
    public com.legend.plan.QueryPlan plan(@com.legend.base.Nullable String runtime,
            com.legend.database.PlanStyle style) {
        com.legend.executionplan.ExecutionPlan plan = executionPlan(runtime, java.util.Set.of(), style);
        if (!plan.answers() || !plan.sendsTheAnswer() || plan.root() instanceof com.legend.executionplan.ExecutionPlan.Sequence) {
            throw new com.legend.error.NotImplementedException("a text plan is the statement that answers, and this"
                    + " query's execution plan " + (!plan.answers() ? "answers nothing"
                    : !plan.sendsTheAnswer() ? "answers a value the program wrote, sending no statement"
                    // (a reading plan is steps too where its statement's shared relations are made as tables first:
                    // ClickHouse's, PR #81's staging -- main's #95 merged in, 2026-11-13)
                    : "is a program of steps (a write, or a statement's shared relations made as tables ahead of"
                    + " it)") + ": run the execution plan");
        }
        com.legend.compiler.element.type.ExprType root = resultType();
        com.legend.plan.ResultShape shape = switch (plan.answerShape()) {
            case OBJECTS -> com.legend.plan.ResultShape.GRAPH;
            case RELATION -> com.legend.plan.ResultShape.TABULAR;
            // a value's elements: one or many by the root's multiplicity
            case VALUE -> root.multiplicity().requireBounded("a text plan").isMany()
                    ? com.legend.plan.ResultShape.COLLECTION : com.legend.plan.ResultShape.SCALAR;
        };
        return new com.legend.plan.QueryPlan(plan, root, shape);
    }

    /** The query's TYPED execution plan for {@code runtime} (docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md §5, step 1):
     *  every statement final for its target, its answer typed rows read by the plan's column facts (a relation's rows,
     *  a value's elements, a graph fetch's objects), no output format in it -- a writer at the edge spells them. */
    public com.legend.executionplan.ExecutionPlan executionPlan(@com.legend.base.Nullable String runtime) {
        return executionPlan(runtime, java.util.Set.of());
    }

    /** {@link #executionPlan(String)} under the engine's execution feature flags ({@code features}: facts of the
     *  program the planner settles into the functions they make of legend-engine's calls, OfTheDatabase; a flag nothing
     *  consumes is refused by name, Feature.answered). The one planning entry of a
     *  product query (slice 5, 2026-11-09: the door's and pure/v1's own copies of these lines are gone): planned under
     *  the wall's planning scope (THE WALL's rule 2: no session opens and no run starts while it is planned), and, where
     *  the test lanes ask ({@code -Dlegend.plan.roundtrip=true}, every junit lane: tools/junit/defs.bzl), refused if
     *  it does not survive its JSON (G11) -- a product query pays nothing for the check. */
    public com.legend.executionplan.ExecutionPlan executionPlan(@com.legend.base.Nullable String runtime,
            java.util.Set<com.legend.platform.Feature> features) {
        return planned(runtime, features, false, com.legend.database.PlanStyle.PRODUCT);
    }

    /** {@link #executionPlan(String, Set)} with its statements written in {@code dialects}' dialects: THE SPELLING
     *  HOOK (phase D's D1.0) -- the compatibility edge's ({@code com.legend.edge.PureText}), for the harnesses and
     *  routes that answer upstream's texts. The product's own doors plan with the product's dialects, above. */
    public com.legend.executionplan.ExecutionPlan executionPlan(@com.legend.base.Nullable String runtime,
            java.util.Set<com.legend.platform.Feature> features, com.legend.database.PlanStyle style) {
        return planned(runtime, features, false, style);
    }

    /** The query planned as the server runs it (legend-engine's {@code pure/v1/execution/execute}): its target names
     *  the project's own database, made from the model's stores and filled with its Data rows where it is made
     *  ({@code ExecutionPlan.Project}). Every other road plans {@link #executionPlan}: the database itself (the full
     *  audit, 2026-11-09). */
    public com.legend.executionplan.ExecutionPlan projectPlan(@com.legend.base.Nullable String runtime) {
        return planned(runtime, java.util.Set.of(), true, com.legend.database.PlanStyle.PRODUCT);
    }

    /** {@link #projectPlan(String)} with its statements written in {@code dialects}' dialects (the spelling hook,
     *  D1.0: pure/v1's upstream routes, the edge's). */
    public com.legend.executionplan.ExecutionPlan projectPlan(@com.legend.base.Nullable String runtime,
            com.legend.database.PlanStyle style) {
        return planned(runtime, java.util.Set.of(), true, style);
    }

    private com.legend.executionplan.ExecutionPlan planned(@com.legend.base.Nullable String runtime,
            java.util.Set<com.legend.platform.Feature> features, boolean projectDatabase,
            com.legend.database.PlanStyle style) {
        try (var planning = com.legend.base.RunScope.plans("a query")) {
            com.legend.executionplan.ExecutionPlan plan = PlanMaker.plan(this, runtime, features, projectDatabase,
                    style);
            com.legend.planner.PlanningObserver seen = com.legend.planner.PlanningObserver.installed();
            if (seen != null) {
                seen.planned(this, runtime);   // the planner's observer (E-1): the server's query log, when named
            }
            if (Boolean.getBoolean("legend.plan.roundtrip")) {
                com.legend.executionplan.PlanJson.requireRoundTrip(plan);
            }
            return plan;
        }
    }

}
