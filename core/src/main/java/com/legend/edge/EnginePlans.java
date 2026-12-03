// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.planner.*;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * legend-engine's PLAN TEXT, written at planning (the planner-driver seam program's S2g, 2026-10-31; the body driver's
 * until then): a query's SQL, lite's own since A2 of the compatibility program (2026-11-19) ({@link #engineSql}: lowered
 * in the plan environment's style and rendered by the edge's dialect of the database, {@link PureText#dialect}), the plan a {@code planToString} or
 * {@code toSQLString} call prints (D30: plan-time values, the routines {@link #nativeRoutines} hands the native
 * stager), and a plan's node model for the {@code $plan} handle's rows ({@link #planModel}). Every one is a function
 * of the model and the query over a {@link PlanEnv}: no session, nothing run.
 */
public final class EnginePlans {

    /** legend-engine's deprecated toDDL string generators (toDDL.pure's 1-/3-arg forms; testDDL.pure:42-45), read from
     *  the NativeFn catalog -- moved from the product's PlatformTypes, 2026-11-18, the edge audit's J40. */
    private static final String DROP_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_SCHEMA_STATEMENT.fqn(), CREATE_SCHEMA_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.CREATE_SCHEMA_STATEMENT.fqn(), DROP_TABLE_STATEMENT = com.legend.builtin.NativeFn.DdlStatement.DROP_TABLE_STATEMENT.fqn();


    private EnginePlans() {
    }

    /**
     * The engine's SQL-text surface: lower the query lambda through the
     * platform's own G½->H->I against the MAPPING ARGUMENT and render with
     * the engine-style dialect. H2 only — other DatabaseTypes throw until
     * their renderers exist. Never lowers, never touches the connection.
     */
    private static @com.legend.base.Nullable String toSqlString(
            com.legend.compiler.spec.NativeDispatch.RoutineCall call,
            java.util.List<TypedSpec> letPrefix,
            com.legend.compiler.spec.SpecCompiler specs, PlanEnv env) {
        // the inputs across the overloads (SqlTextInputs): the receiver
        // form toSQL(...).toSQLString(dbType, …) reads its lambda and
        // mapping off the toSQL handle (batch 75)
        SqlTextInputs in = SqlTextInputs.of(call, letPrefix);
        if (in == null) {
            throw new com.legend.error.NotImplementedException(
                    "toSQLString over an SQLResult that is not a toSQL(...) handle");
        }
        // the dialect: an enum literal names it; toSQLStringPretty's
        // RUNTIME overload carries the connection in arg 2 — resolve its
        // DatabaseType structurally; the receiver form reads the
        // connection the engine reads ($connection.type off the handle's
        // runtime), through the lets and the inlined user calls
        TypedSpec dbArg = in.dialect();
        String db;
        // the call's own runtime's table renames (its connection's post-processors): the engine's toSQLString plans
        // against that runtime, so its text names the replaced tables wherever the call is planned (the
        // test-is-the-product plan's M2: the product stages it with no frame of its own; the assertSameSQL arm, which
        // put the same renames in the environment first, reads the same text)
        java.util.Map<String, String> callRenames = java.util.Map.of();
        if (dbArg instanceof com.legend.compiler.spec.typed.TypedEnumValue) {
            db = typedEnumTail(dbArg);
        } else if (in.receiverForm()) {
            TypedSpec rt = new com.legend.compiler.spec.UserCallInliner(specs)
                    .inlineBody(java.util.List.of(
                            com.legend.compiler.spec.typed.Lets.bound(in.runtime(), letPrefix)))
                    .get(0);
            com.legend.compiler.spec.typed.ExecutionContext rtCtx = com.legend.compiler.spec.typed.ExecutionContext
                    .reader().bind(v -> com.legend.compiler.spec.typed.Lets.bound(v, letPrefix))
                    .read(java.util.Optional.empty(), rt);
            String boundDb = rtCtx.databaseType();
            callRenames = rtCtx.postProcessors().tableReplace();
            if (boundDb == null) {
                throw new com.legend.error.NotImplementedException(
                        "toSQLString over a toSQL handle whose runtime carries"
                                + " no statically readable connection");
            }
            db = boundDb;
        } else {
            com.legend.compiler.spec.typed.ExecutionContext dbCtx = com.legend.compiler.spec.typed.ExecutionContext
                    .reader().bind(v -> com.legend.compiler.spec.typed.Lets.bound(v, letPrefix))
                    .read(java.util.Optional.empty(), dbArg);
            String dbBound = dbCtx.databaseType();
            callRenames = dbCtx.postProcessors().tableReplace();
            // a type the reader cannot read is refused by name (census C07b, 2026-12-03, plan of record item 35: until
            // then read as the engine test connection's database, H2, the C4 gap handed off in
            // docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md)
            if (dbBound == null) {
                throw new com.legend.error.NotImplementedException("toSQLString over a database argument whose type"
                        + " is not statically readable (an enumeration's value, or a connection that names its type)");
            }
            db = dbBound;
        }
        com.legend.sql.dialect.SqlDialect renderer = PureText.dialect(com.legend.database.Databases.named(db));
        if (!(in.query()
                instanceof com.legend.compiler.spec.typed.TypedLambda lam)) {
            throw new com.legend.error.NotImplementedException(
                    "toSQLString whose query argument is not a lambda literal");
        }
        if (!(in.mapping()
                instanceof com.legend.compiler.spec.typed.TypedPackageableRef pr)) {
            throw new com.legend.error.NotImplementedException(
                    "toSQLString mapping argument must be a mapping reference");
        }
        EngineSql es = engineSql(lam, pr.fullPath(), specs, env, renderer);
        java.util.Map<String, String> renames = env.tableReplace();
        if (!callRenames.isEmpty()) {
            renames = new java.util.LinkedHashMap<>(env.tableReplace());
            renames.putAll(callRenames);
        }
        com.legend.sql.SqlQuery post = com.legend.lowering.SqlPostProcessors
                .apply(es.plan(), renames);
        // toNonExecutableSQLString: the engine's nonExecutable post-processor
        // (every SELECT takes `and 1 = 2`) — the IR pass, then the render
        if (com.legend.builtin.NativeFn.JavaRoutine.TO_NON_EXECUTABLE_SQL_STRING.fqn().equals(call.fqn())) {
            post = com.legend.lowering.SqlPostProcessors.nonExecutable(post);
        }
        return post == es.plan() ? es.sql()
                        : renderer.render(post);
    }

    /** {@code params}: the template parameters its plan reads, the edge's table (the audit's J31). */
    public record EngineSql(com.legend.sql.SqlQuery plan, String sql,
            java.util.List<TypedSpec> body, EngineParams params) {
    }

    static EngineSql engineSql(
            com.legend.compiler.spec.typed.TypedLambda lam,
            @com.legend.base.Nullable String mappingFqn, com.legend.compiler.spec.SpecCompiler specs,
            PlanEnv env,
            com.legend.sql.dialect.SqlDialect renderer) {
        return engineSql(lam.body(), mappingFqn, specs, env, renderer,
                EngineParams.none(),
                java.util.function.UnaryOperator.identity());
    }

    /** The body form, with plan-TEMPLATE parameters: each named free
     * variable lowers to the engine's {@code ${name}} placeholder
     * (value = string-typed, driving the freemarker quote template). */
    static EngineSql engineSql(java.util.List<TypedSpec> raw,
            @com.legend.base.Nullable String mappingFqn, com.legend.compiler.spec.SpecCompiler specs,
            PlanEnv env,
            com.legend.sql.dialect.SqlDialect renderer,
            EngineParams planParams,
            java.util.function.UnaryOperator<String> tableRenames) {
        return engineSql(raw, mappingFqn, specs, env, renderer, planParams,
                tableRenames, java.util.List.of());
    }

    /** {@code chainMappings}: ModelChainConnection mappings from the plan
     * surface's runtime argument (M2M2R — ~src classes resolve through
     * them). */
    static EngineSql engineSql(java.util.List<TypedSpec> raw,
            @com.legend.base.Nullable String mappingFqn, com.legend.compiler.spec.SpecCompiler specs,
            PlanEnv env,
            com.legend.sql.dialect.SqlDialect renderer,
            EngineParams planParams,
            java.util.function.UnaryOperator<String> tableRenames,
            java.util.List<String> chainMappings) {
        java.util.List<TypedSpec> body =
                new com.legend.compiler.spec.UserCallInliner(specs)
                        .inlineBody(raw);
        // the same resolver the frame runs with: the caller's lets (a
        // let-bound milestoning date) and the registered rows ride the
        // render too
        body = BodyPlanner.resolver(specs, env, com.legend.resolver.StampedCode.NONE)
                .resolve(body, env.runtimeFqn(), mappingFqn, chainMappings);
        // the query's feature flags: settled by the resolver into the functions they make (OfTheDatabase; L4 of the
        // one-edition program, 2026-12-03), a flag with no consumer refused by name where they are read (featuresOf,
        // below); the statement lite's own, in the plan environment's style (A2 of the compatibility program,
        // 2026-11-19: legend-engine's statement shape and its relational root form went with its SQL text, CP-4)
        com.legend.lowering.Lowerer lw = new com.legend.lowering.Lowerer(
                t -> com.legend.compiler.element.ClassLayouts.layoutOf(env.ctx(), t),
                f -> env.ctx().findClass(f).isPresent(), env.ctx().implementations())
                .withOptions(env.options())
                .withFloatLiteralKind(env::floatLiteralKind)
                .withObjectReferenceConnection(env.objectReferenceConnection());
        // a field read through a parameter is legend-engine's dotted placeholder, resolved here (the audit's J31)
        EngineParams.Resolved dotted = planParams.resolveDotted(body);
        EngineParams params = dotted.params();
        params.slots().forEach(lw::bindPlanParam);
        // ENGINE-TEXT lowering: wire coercions read bare (a Lowerer option
        // since batch 136; a thread-local scope before)
        com.legend.sql.SqlQuery plan = lw.lower(dotted.body());
        // engine plans keep enum columns RAW (host-side decode) — the
        // plan-text form of enum-mapped columns/parameters — UNLESS the
        // context carries PUSH_DOWN_ENUM_TRANSFORM (pureToSQLQuery
        // pushDownEnumTransformations): then the decode stays in the SQL
        if (!BodyPlanner.featuresOf(env, body).contains(
                        com.legend.platform.Feature.PUSH_DOWN_ENUM_TRANSFORM)
                && plan instanceof com.legend.sql.SqlSelect sel
                && com.legend.compiler.element.type.Type.relationSchema(
                        body.get(body.size() - 1).info().type())
                        instanceof com.legend.compiler.element.type.Type
                                .RelationType rt) {
            plan = PlanEnumForm.apply(sel, rt, params);
        }
        // the runtime's relationalMapperPostProcessor renames (extracted
        // structurally from the plan call's runtime argument)
        if (plan instanceof com.legend.sql.SqlQuery p2) {
            plan = com.legend.lowering.SqlPostProcessors.apply(p2,
                    tableRenames);
        }
        // TEXT-channel rendering (synthetic scalar-map aliases drop — the
        // engine-style renderer IS the text channel)
        String text = renderer.render(plan);
        return new EngineSql(plan, text, body, params);
    }

    /** The engine's default post-processor stamps EVERY SelectSQLQuery with this comment and generateSQLExecutionNode
     *  copies it (defaultPostProcessor.pure:71) -- a constant, never gated (Phase 6's B5, 2026-11-17: moved from
     *  plan.PlanNode, the plan's record; the comment is legend-engine's content, not the plan's schema). */
    static final String EXEC_TRACE_COMMENT = "-- \"executionTraceID\" : \"${execID}\"";

    // (SECONDS and testDataTimestampText, legend-engine's test-data timestamp text: moved to the core 2026-12-03, C13
    // of the one-edition program -- LitePrinting.TO_THE_SECOND, the meaning of a generator in legend-engine's edition)

    /**
     * LEGEND-ENGINE'S ANSWERS AFTER INLINING (census C07a and C07b of the one-edition program; the user's ruling of
     * 2026-12-03, plan of record item 35, "Yes to the first two"): the step the planner hands each statement of a body
     * to, inlined and unrolled ({@code planner.AfterInlining}), for the functions whose value the core does not compute --
     * a {@code planToString} or {@code toSQLString} call's text (each a String literal in the call's place), a deprecated
     * {@code toDDL} generator's text (likewise), and a plan handle's rows, registered under its scope where the planner
     * hands the handle's call alone ({@code PlanAllocations.registerPlanRows}). Installed only by the doors that run
     * legend-engine's and legend-pure's own tests ({@code compat.HarnessDoor} and {@code compat.EngineProjectAudience}),
     * through the test runner's options ({@code compat.EnginePlanTexts}): those tests call them, and every query door refuses them (register S427). Until 2026-12-03 a facet of the edge's plan styles,
     * {@code planner.UpstreamPlans}, asked inside the planner.
     */
    public static final AfterInlining AFTER_INLINING = EnginePlans::answered;

    private static TypedSpec answered(TypedSpec statement, java.util.List<TypedSpec> letPrefix, SpecCompiler specs,
            PlanEnv env) {
        // one walk per kind, in the order the planner staged them before (spike B of the one-seam program, 2026-12-03):
        // a plan text and a DDL text (each a String literal in the call's place), a seed's setup SQL in legend-engine's
        // text (a String collection), and last a plan handle left standing (its rows returned as data,
        // TypedPlanHandleRows, which the planner registers) -- a handle a plan text reads is the text's own argument
        TypedSpec texts = ddlAnswered(routinesAnswered(statement, letPrefix, specs, env), env);
        return handlesAnswered(seedSqlAnswered(texts, env), letPrefix, specs, env);
    }

    /** {@code n} with each plan-text call in it (bottom-up) replaced by its text: the staging rule the planner kept for
     *  the platform's routines ({@code NativeDispatch.stage}), the edge's own walk now -- a call that owns its arguments'
     *  evaluation context (assertError's catch) is left whole. */
    private static TypedSpec routinesAnswered(TypedSpec n, java.util.List<TypedSpec> letPrefix, SpecCompiler specs,
            PlanEnv env) {
        if (ownsItsArguments(n)) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> routinesAnswered(c, letPrefix, specs, env));
        java.util.Optional<com.legend.builtin.NativeFn.JavaRoutine> member =
                com.legend.compiler.spec.NativeDispatch.RoutineCall.routineOf(mapped);
        if (member.isEmpty()) {
            return mapped;
        }
        com.legend.compiler.spec.NativeDispatch.RoutineCall call = com.legend.compiler.spec.NativeDispatch.RoutineCall
                .of((com.legend.compiler.spec.typed.TypedNativeCall) mapped);
        return new com.legend.compiler.spec.typed.TypedCString(routineText(member.get(), call, letPrefix, specs, env),
                mapped.info());
    }

    private static boolean ownsItsArguments(TypedSpec n) {
        return n instanceof com.legend.compiler.spec.typed.TypedNativeCall co
                && com.legend.builtin.NativeFn.ContextOwner.of(co.callee().id()).isPresent();
    }

    /** {@code n} with each seed's setup SQL call ({@code setUpDataSQLs}, {@code setUpDataSQLsV2}) whose data folds and
     *  whose store resolves replaced by legend-engine's text for it, a String collection of the call's type (spike B,
     *  2026-12-03: until then the test runner's seed arm asked the run's {@code UpstreamPlans}). A call this cannot
     *  answer is left, for the test runner's arm to refuse by name as before. */
    private static TypedSpec seedSqlAnswered(TypedSpec n, PlanEnv env) {
        if (ownsItsArguments(n)) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> seedSqlAnswered(c, env));
        if (!(mapped instanceof com.legend.compiler.spec.typed.TypedNativeCall gen)
                || !com.legend.builtin.NativeFn.Effect.isSeedSqlForm(gen.callee().id()) || gen.args().size() < 2) {
            return mapped;
        }
        String dbFqn = gen.args().get(1) instanceof com.legend.compiler.spec.typed.TypedPackageableRef pr
                ? pr.fullPath() : null;
        com.legend.model.DatabaseDefinition db = dbFqn == null ? null : env.ctx().findDatabase(dbFqn).orElse(null);
        if (db == null) {
            return mapped;
        }
        java.util.List<java.util.List<String>> records = recordsArg(gen.args().get(0));
        java.util.List<String> texts;
        if (records != null) {
            texts = engineSeedSqlFromRecords(records, db, f -> env.ctx().findDatabase(f));
        } else if (com.legend.compiler.spec.typed.Literals.joined(gen.args().get(0), java.util.List.of())
                instanceof String csv) {
            texts = engineSeedSql(csv, db, f -> env.ctx().findDatabase(f));
        } else {
            return mapped;
        }
        com.legend.compiler.element.type.ExprType one = com.legend.compiler.element.type.ExprType.one(
                com.legend.compiler.element.type.Type.Primitive.STRING);
        java.util.List<TypedSpec> elements = new java.util.ArrayList<>(texts.size());
        for (String t : texts) {
            elements.add(new com.legend.compiler.spec.typed.TypedCString(t, one));
        }
        return new com.legend.compiler.spec.typed.TypedCollection(elements, gen.info());
    }

    /** The literal records shape -- a collection of {@code list([...])} calls over string literals; null for anything
     *  else (the CSV form takes over). Moved from the test runner's seed arm ({@code testplan.SeedSqlForms}). */
    private static java.util.@com.legend.base.Nullable List<java.util.List<String>> recordsArg(TypedSpec arg) {
        java.util.List<TypedSpec> els = arg instanceof com.legend.compiler.spec.typed.TypedCollection tc
                ? tc.elements() : java.util.List.of(arg);
        java.util.List<java.util.List<String>> out = new java.util.ArrayList<>();
        for (TypedSpec el : els) {
            if (!(el instanceof com.legend.compiler.spec.typed.TypedNativeCall lc)
                    || !"meta::pure::functions::collection::list".equals(lc.callee().qualifiedName())
                    || lc.args().size() != 1) {
                return null;
            }
            TypedSpec v = lc.args().get(0);
            java.util.List<TypedSpec> cells = v instanceof com.legend.compiler.spec.typed.TypedCollection vc
                    ? vc.elements() : java.util.List.of(v);
            java.util.List<String> row = new java.util.ArrayList<>();
            for (TypedSpec c : cells) {
                if (!(c instanceof com.legend.compiler.spec.typed.TypedCString cs)) {
                    return null;
                }
                row.add(cs.value());
            }
            out.add(row);
        }
        return out;
    }

    /** {@code n} with each plan handle standing in it answered: its plan's nodes as rows, RETURNED as data in the call's
     *  place ({@link com.legend.compiler.spec.typed.TypedPlanHandleRows}), which the planner registers under the handle's
     *  scope (spike B, 2026-12-03: until then written into the planner's environment, where the planner handed the
     *  handle's call alone). A plan the model cannot build answers nothing, and the handle stays symbolic. */
    private static TypedSpec handlesAnswered(TypedSpec n, java.util.List<TypedSpec> letPrefix, SpecCompiler specs,
            PlanEnv env) {
        if (ownsItsArguments(n)) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> handlesAnswered(c, letPrefix, specs, env));
        if (!(mapped instanceof com.legend.compiler.spec.typed.TypedNativeCall ep)
                || !com.legend.compiler.element.type.PlatformTypes.EXECUTION_PLAN.equals(ep.callee().qualifiedName())) {
            return mapped;
        }
        // J4 of the edge audit, 2026-11-17: legend-engine's node model and template functions are the edge's
        TypedSpec answered = mapped;
        try {
            answered = new com.legend.compiler.spec.typed.TypedPlanHandleRows(ep, EnginePlanRows.rows(
                    com.legend.plan.PlanRows.scopeId(ep), planModel(ep, specs, env),
                    EnginePlanRows.templateFunctions(planTimeZone(ep, letPrefix), planMapping(ep),
                            planEnumParameters(ep), env.ctx())));
        } catch (com.legend.error.NotImplementedException | com.legend.sql.DialectCapability
                | com.legend.lowering.Lowerer.IsolationWall e) {
            // the plan model's NAMED refusals alone (C5-J item 4, 2026-11-15, G7): a shape the plan walk does not
            // build yet, a reduction the dialect cannot encode, a reference the lowering cannot resolve even after
            // isolation -- no rows, the symbolic handle's walls stand; anything else, and the raw-SQL refusal, fails
            // the body by name
            if (e instanceof com.legend.error.RawSqlRefusal) {
                throw e;
            }
        }
        return answered;
    }

    /** A plan-text native's text: the dispatch and the unformatted form's strip (moved here from the planner
     *  2026-11-17: compatibility logic, the edge's). */
    private static String routineText(com.legend.builtin.NativeFn.JavaRoutine routine,
            com.legend.compiler.spec.NativeDispatch.RoutineCall call, java.util.List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env) {
        return switch (routine) {
            case PLAN_TO_STRING -> java.util.Objects.requireNonNull(
                    EnginePlans.planToString(call, letPrefix, specs, env), "plan text");
            case PLAN_TO_STRING_WITHOUT_FORMATTING -> java.util.Objects.requireNonNull(
                    EnginePlans.planToString(call, letPrefix, specs, env), "plan text")
                    .replace("\n", "").replace(" ", "");
            case TO_SQL_STRING, TO_SQL_STRING_PRETTY, TO_NON_EXECUTABLE_SQL_STRING -> java.util.Objects.requireNonNull(
                    EnginePlans.toSqlString(call, letPrefix, specs, env), "sql text");
        };
    }

    /** {@code n} with each deprecated {@code toDDL} generator's call in it replaced by its text, a String literal of the
     *  call's type; a call that owns its arguments' evaluation context (assertError's catch) is left whole, as the
     *  routines' staging leaves it. */
    private static TypedSpec ddlAnswered(TypedSpec n, PlanEnv env) {
        if (n instanceof com.legend.compiler.spec.typed.TypedNativeCall co
                && com.legend.builtin.NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> ddlAnswered(c, env));
        if (mapped instanceof com.legend.compiler.spec.typed.TypedNativeCall ds
                && com.legend.builtin.NativeFn.DdlStatement.of(ds.callee().id()).isPresent()) {
            return new com.legend.compiler.spec.typed.TypedCString(ddlText(ds, env), ds.info());
        }
        return mapped;
    }

    /** The execution context's time zone of an {@code executionPlan} call (its third argument), or null: a fact the
     *  plan's rows are built from (legend-engine's support functions; the planner's until 2026-12-03, census C07b). */
    private static @com.legend.base.Nullable String planTimeZone(com.legend.compiler.spec.typed.TypedNativeCall pep,
            java.util.List<TypedSpec> letPrefix) {
        return pep.args().size() > 2
                ? com.legend.compiler.spec.typed.ExecutionContext.reader()
                        .bind(v -> com.legend.compiler.spec.typed.Lets.bound(v, letPrefix))
                        .read(java.util.Optional.empty(), pep.args().get(2)).timeZone()
                : null;
    }

    /** The query's mapping of an {@code executionPlan} call (its second argument, a bare reference), or null. */
    private static @com.legend.base.Nullable String planMapping(com.legend.compiler.spec.typed.TypedNativeCall pep) {
        return pep.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda && pep.args().size() > 1
                && pep.args().get(1) instanceof com.legend.compiler.spec.typed.TypedPackageableRef pmr
                ? pmr.fullPath() : null;
    }

    /** The enumerations of the query's enum-typed parameters, in declaration order (none without a mapping). */
    private static java.util.List<String> planEnumParameters(com.legend.compiler.spec.typed.TypedNativeCall pep) {
        java.util.List<String> out = new java.util.ArrayList<>();
        if (planMapping(pep) != null && pep.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda plam) {
            for (QueryParameters.Declared prm : QueryParameters.of(plam)) {
                if (prm.type() instanceof com.legend.compiler.element.type.Type.EnumType et) {
                    out.add(et.fqn());
                }
            }
        }
        return out;
    }

    /** legend-engine's setup SQL for a seed's CSV on its test database ({@code setUpDataSqls}): the DDL and the inserts
     *  as its text prints them (Phase 6's A, 2026-11-17). For the tests' harness ({@code compat.EnginePlanTexts}). */
    public static java.util.List<String> engineSeedSql(String csv, com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return EngineSeedText.setUpDataSqlsText(csv, db, lookup, PureText.dialect(EngineText.ENGINE_TEST_DATABASE));
    }

    /** {@link #engineSeedSql} for a seed written as records. */
    public static java.util.List<String> engineSeedSqlFromRecords(java.util.List<java.util.List<String>> records,
            com.legend.model.DatabaseDefinition db,
            java.util.function.Function<String, java.util.Optional<com.legend.model.DatabaseDefinition>> lookup) {
        return EngineSeedText.setUpDataSqlsTextFromRecords(records, db, lookup,
                PureText.dialect(EngineText.ENGINE_TEST_DATABASE));
    }

    // (activitySql, an execute's activity SQL in legend-engine's text: deleted 2026-12-03, C14 of the one-edition
    // program -- every door's activity reports lite's own SQL, PlanAllocations.activityLiteSql)

    private static @com.legend.base.Nullable String planToString(
            com.legend.compiler.spec.NativeDispatch.RoutineCall call,
            java.util.List<TypedSpec> letPrefix,
            com.legend.compiler.spec.SpecCompiler specs, PlanEnv env) {
        // the plan value chases through the LET PREFIX (getAll-76 lane:
        // `let plan = executionPlan(...)` then `$plan->planToString(...)`
        // inside an assert — the handle is a symbolic binding)
        TypedSpec a0 = com.legend.compiler.spec.typed.Lets.bound(call.args().get(0), letPrefix);
        if (a0 instanceof com.legend.compiler.spec.typed.TypedTestDataGen tg) {
            // the generator's plan names the engine's test connection, as every engine test of it does (its
            // runtime argument is not read)
            return TestDataPlanText.planTextResult(tg, env.ctx(), PureText.dialect(EngineText.ENGINE_TEST_DATABASE),
                    "TestDatabaseConnection(type = \"" + EngineText.ENGINE_TEST_DATABASE.name() + "\")");
        }
        if (!(a0
                instanceof com.legend.compiler.spec.typed.TypedNativeCall ep)
                || !com.legend.compiler.element.type.PlatformTypes
                        .EXECUTION_PLAN.equals(ep.callee().qualifiedName())) {
            throw new com.legend.error.NotImplementedException(
                    "planToString over a non-executionPlan value");
        }
        // preval(lambda, ext) pre-folds constants at plan time — the
        // wrapped lambda IS the query (our lowering folds literals
        // anyway, so the unwrap is semantically inert here)
        com.legend.compiler.spec.typed.TypedSpec q = ep.args().get(0);
        if (q instanceof com.legend.compiler.spec.typed.TypedNativeCall pv
                && com.legend.compiler.element.type.PlatformTypes.PREVAL
                        .equals(pv.callee().qualifiedName())) {
            q = pv.args().get(0);
        }
        if (!(q instanceof com.legend.compiler.spec.typed.TypedLambda lam)) {
            throw new com.legend.error.NotImplementedException(
                    "executionPlan whose query argument is not a lambda");
        }
        // the 2-arg overload executionPlan(func, extensions) carries its
        // context IN the query — ->from(mapping, runtime) on the terminal
        String mappingFqn;
        boolean hasRuntimeArg;
        java.util.List<String> queryChain = java.util.List.of();
        if (ep.args().get(1) instanceof
                com.legend.compiler.spec.typed.TypedPackageableRef pr) {
            mappingFqn = pr.fullPath();
            hasRuntimeArg = ep.args().size() > 2;
        } else {
            // a DUMMY ^Mapping(name='') argument (or the 2-arg overload)
            // defers to the query's own ->from calls — cross-mapping
            // queries carry one per branch; the FIRST one names the plan
            mappingFqn = firstFromMapping(
                    lam.body().get(lam.body().size() - 1));
            hasRuntimeArg = false;
            if (mappingFqn == null) {
                // QUERY-SIDE CHAIN dispatch (withChainedMappings->from(rt)
                // — a runtime-only from carrying chainMappings): the chain
                // mapping that BINDS the root class names the plan
                java.util.List<String> qChain = firstFromChainMappings(
                        lam.body().get(lam.body().size() - 1));
                String rc0 = PlanText.rootGetAllClass(lam.body());
                if (!qChain.isEmpty() && rc0 != null) {
                    var srcs = new com.legend.resolver.ClassSources(
                            env.ctx(), specs, com.legend.resolver.StampedCode.NONE);
                    java.util.List<String> binders = qChain.stream()
                            .distinct()
                            .filter(m2 -> srcs.binds(m2, rc0)).toList();
                    if (binders.size() == 1) {
                        mappingFqn = binders.get(0);
                        queryChain = qChain;
                    }
                }
            }
            if (mappingFqn == null) {
                throw new com.legend.error.NotImplementedException(
                        "executionPlan mapping argument must be a reference"
                        + " (or the query must carry ->from), got "
                        + ep.args().get(1).getClass().getSimpleName());
            }
        }
        // connection FLAGS ride instance properties; a testRuntime(true)
        // HELPER call carries them inside its body — inline once so the
        // property walkers see the constructed connection (the
        // quoteIdentifiers-flag goldens' testRuntime(quote) idiom)
        com.legend.compiler.spec.typed.ExecutionContext pc = hasRuntimeArg
                ? RuntimeContexts.boundContext(ep.args().get(2), specs) : null;
        // the query's feature flags: the exeCtx overload's context argument
        // (an ExecutionOptionContext) and withFeatureFlags calls in the query
        // itself — read into the frame's options, the ONE ambient channel the
        // lowering entries consult
        java.util.Set<com.legend.platform.Feature> flags =
                java.util.EnumSet.noneOf(com.legend.platform.Feature.class);
        flags.addAll(com.legend.compiler.spec.typed.ExecutionContext.treeFeatures(lam.body()));
        // the MAPPING-LESS plan form (the query carries ->from): the engine's
        // executionPlan(f, context, extensions) adds PUSH_DOWN_ENUM_TRANSFORM
        // before routing (executionPlan_generation.pure contextWithEnumPushDown)
        // — enum decodes stay in the SQL, the TDS tuple carries no mapping id
        if (!(ep.args().get(1) instanceof com.legend.compiler.spec.typed.TypedPackageableRef)) {
            flags.add(com.legend.platform.Feature.PUSH_DOWN_ENUM_TRANSFORM);
        }
        if (com.legend.model.FunctionId.of(com.legend.builtin.Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY).equals(ep.callee().id()) && ep.args().size() == 5) {
            flags.addAll((pc == null ? com.legend.compiler.spec.typed.ExecutionContext.NONE : pc)
                    .withOptions(ep.args().get(3), v -> com.legend.compiler.spec.typed.Lets.bound(v, letPrefix))
                    .features());
        }
        if (!flags.isEmpty()) {
            flags.addAll(env.features());
            env = env.withFeatures(java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(flags)));
        }
        boolean quote = pc != null && pc.quoteIdentifiers();
        String tz = pc != null ? pc.timeZone() : null;
        com.legend.compiler.spec.typed.ExecutionContext.PlanConnection fromConn = pc == null
                ? firstFromConnectionName(
                        lam.body().get(lam.body().size() - 1))
                : null;
        var conn = pc != null && pc.connectionName() != null ? pc.connectionName() : fromConn;
        String connName = conn != null ? planText(conn)
                // no connection instance read at all: the engine's test runtime's (the reader gap W2.1)
                : "TestDatabaseConnection(type = \"" + EngineText.ENGINE_TEST_DATABASE.name() + "\")";
        com.legend.model.ConnectionDefinition.DatabaseType dbType = planDatabase(pc);
        if (!lam.parameters().isEmpty() || lam.body().size() > 1
                // a lone LET is a sequence too (E2E §4.4 cluster 1):
                // the engine prints Allocation, never bare Relational
                || (lam.body().size() == 1 && lam.body().get(0)
                        instanceof com.legend.compiler.spec.typed.TypedLet)) {
            return sequencePlan(lam, mappingFqn, specs, env, quote, tz,
                    connName, dbType);
        }
        String rootClass = PlanText.rootGetAllClass(lam.body());
        if (rootClass == null) {
            // a RELATION root (table accessor / tableToTDS): one node whose
            // TDS tuples resolve through the root table's database
            var tr = PlanText.rootTableReference(lam.body());
            if (tr == null) {
                throw new com.legend.error.NotImplementedException("planToString: no getAll or table root (multi-node plans pending)");
            }
            EngineSql tes = engineSql(lam.body(), mappingFqn, specs, env, PureText.dialect(dbType),
                    EngineParams.none(), java.util.function.UnaryOperator.identity(), java.util.List.of());
            return PlanText.singleRelationRoot(env.ctx(), tr.store(),
                    tr.accessor(), tes.plan(), tes.sql(), lam.body(), connName);
        }
        java.util.List<String> chainMaps = new java.util.ArrayList<>(
                pc != null ? pc.chainMappings() : java.util.List.of());
        queryChain.stream().filter(m2 -> !chainMaps.contains(m2))
                .forEach(chainMaps::add);
        String crossDb = crossDbTdsPlan(lam, mappingFqn, specs,
                env, quote, tz, connName, dbType, rootClass, chainMaps);
        if (crossDb != null) {
            return crossDb;
        }
        EngineSql es = engineSql(lam.body(), mappingFqn, specs, env,
                PureText.dialect(dbType), EngineParams.none(),
                java.util.function.UnaryOperator.identity(), chainMaps);
        return PlanText.single(env.ctx(), rootClass,
                        mappingFqn, es.plan(), es.sql(),
                        // PRE-resolution body: the TDS-vs-Class shape and
                        // the documentation channel live in the G output
                        // (post-H everything is a relation)
                        lam.body(), connName, chainMaps, es.plan(), pushDownEnums(env, lam.body()));
    }

    /** The engine's CROSS-STORE plan split (executionPlan tdsJoinTwoDB*
     * goldens): a TDS join whose sides live in DIFFERENT databases
     * becomes Sequence(Allocation(name=tdsVar, value=(Relational(left))),
     * Relational(join sql with the left side spliced as
     * {@code (${tdsVar})} — the engine VarSetPlaceHolder)). Null when the
     * terminal has no cross-store TDS join (the single-node path
     * continues). Type and resultColumns for the terminal resolve over
     * the ORIGINAL (pre-splice) plan — physical typing needs the real
     * from tree; only the SQL TEXT renders the placeholder form. */
    private static @com.legend.base.Nullable String crossDbTdsPlan(
            com.legend.compiler.spec.typed.TypedLambda lam,
            String mappingFqn, com.legend.compiler.spec.SpecCompiler specs,
            PlanEnv env, boolean quote, @com.legend.base.Nullable String tz,
            @com.legend.base.Nullable String connName,
            com.legend.model.ConnectionDefinition.DatabaseType dbType, String rootClass,
            java.util.List<String> chainMaps) {
        TypedSpec term = lam.body().get(lam.body().size() - 1);
        com.legend.compiler.spec.typed.TypedJoin xj = null;
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
        work.add(term);
        while (!work.isEmpty()) {
            TypedSpec t = work.poll();
            if (t instanceof com.legend.compiler.spec.typed.TypedJoin j
                    && j.prefix().isEmpty()) {
                String a = streamStoreOf(j.left(), env.ctx(), mappingFqn);
                String b = streamStoreOf(j.right(), env.ctx(), mappingFqn);
                if (!a.isEmpty() && !b.isEmpty() && !a.equals(b)) {
                    xj = j;
                    break;
                }
            }
            work.addAll(t.children());
        }
        if (xj == null || !com.legend.compiler.element.type.Type
                .isRelation(xj.left().info().type())) {
            return null;
        }
        // the LEFT SPINE of nested cross-store joins, outermost first:
        // each spine join's LEFT becomes one Allocation (tdsVar,
        // tdsVar_0, ...) whose SQL splices the PREVIOUS var; the
        // outermost join is the terminal (tdsTwoJoinThreeDB: two flat
        // Allocations, never nested Sequences)
        java.util.List<com.legend.compiler.spec.typed.TypedJoin> spine =
                new java.util.ArrayList<>();
        com.legend.compiler.spec.typed.TypedJoin cur = xj;
        while (true) {
            spine.add(cur);
            com.legend.compiler.spec.typed.TypedJoin inner = null;
            java.util.ArrayDeque<TypedSpec> lw = new java.util.ArrayDeque<>();
            lw.add(cur.left());
            while (!lw.isEmpty()) {
                TypedSpec t = lw.poll();
                if (t instanceof com.legend.compiler.spec.typed.TypedJoin j2
                        && j2.prefix().isEmpty()) {
                    String a = streamStoreOf(j2.left(), env.ctx(), mappingFqn);
                    String b = streamStoreOf(j2.right(), env.ctx(), mappingFqn);
                    if (!a.isEmpty() && !b.isEmpty() && !a.equals(b)) {
                        inner = j2;
                        break;
                    }
                }
                lw.addAll(t.children());
            }
            if (inner == null) {
                break;
            }
            cur = inner;
        }
        java.util.List<String> allocs = new java.util.ArrayList<>();
        String prevVar = null;
        var planText = PureText.dialect(dbType);
        for (int k = spine.size() - 1; k >= 0; k--) {
            TypedSpec at = k == spine.size() - 1
                    ? spine.get(k).left() : spine.get(k + 1);
            // engine naming: the OUTERMOST spine allocation is tdsVar, the
            // inner ones tdsVar_0, tdsVar_1 … innermost-first in the
            // Sequence (tdsTwoJoinThreeDB: tdsVar_0 = person, tdsVar = the
            // person⋈firm join splicing ${tdsVar_0}; batch 112)
            String var = k == 0 ? "tdsVar" : "tdsVar_" + (k - 1);
            String aRoot = PlanText.rootGetAllClass(java.util.List.of(at));
            if (aRoot == null) {
                return null;
            }
            EngineSql aEs = engineSql(java.util.List.of(at), mappingFqn,
                    specs, env, planText,
                    EngineParams.none(),
                    java.util.function.UnaryOperator.identity(), chainMaps);
            String aSql = prevVar == null ? aEs.sql()
                    : PlanText.spliceLeftVar(aEs.plan(), prevVar, planText::render);
            if (aSql == null) { return null; }
            String[] aImpl = SetImplementations.rootImpl(
                    env.ctx(), mappingFqn, aRoot, chainMaps);
            allocs.add(PlanText.allocation(var,
                    PlanText.typeBlock(env.ctx(), aRoot,
                            aImpl, aEs.plan(), java.util.List.of(at),
                            mappingFqn, pushDownEnums(env, java.util.List.of(at))),
                    PlanText.single(env.ctx(), aRoot,
                            mappingFqn, aEs.plan(), aSql,
                            java.util.List.of(at), connName, chainMaps,
                            // a SPLICED allocation's resultColumns type
                            // through the placeholder (every var-sourced
                            // column INT), like the terminal's
                            prevVar == null ? aEs.plan()
                                    : PlanText.colsPlanFor(
                                            aEs.plan(), prevVar),
                            pushDownEnums(env, java.util.List.of(at)))));
            prevVar = var;
        }
        EngineSql fullEs = engineSql(lam.body(), mappingFqn, specs, env,
                planText, EngineParams.none(),
                java.util.function.UnaryOperator.identity(), chainMaps);
        String splicedSql = PlanText.spliceLeftVar(
                fullEs.plan(), java.util.Objects.requireNonNull(prevVar), planText::render);
        if (splicedSql == null) { return null; }
        String terminal = PlanText.single(env.ctx(),
                rootClass, mappingFqn, fullEs.plan(), splicedSql,
                lam.body(), connName, chainMaps,
                PlanText.colsPlanFor(
                        fullEs.plan(), prevVar), pushDownEnums(env, lam.body()));
        String[] impl = SetImplementations.rootImpl(
                env.ctx(), mappingFqn, rootClass, chainMaps);
        java.util.List<String> children = new java.util.ArrayList<>(allocs);
        children.add(terminal);
        return PlanText.sequence(
                        PlanText.typeBlock(env.ctx(),
                                rootClass, impl, fullEs.plan(),
                                lam.body(), mappingFqn, pushDownEnums(env, lam.body())),
                        children);
    }

    /** Pre-order search for the first {@code TypedFrom} carrying a
     * connection-name hint (instance-runtime from()). */
    /** legend-engine's plan text line for a connection instance ({@code DatabaseConnection(type = "DB2")}): the
     *  instance's own type, never an assumed one; one its body computes is refused (moved from the product's
     *  ExecutionContext.PlanConnection, 2026-11-18, the edge audit's J40: the fact the product's, its engine spelling
     *  the edge's printer's). */
    private static String planText(com.legend.compiler.spec.typed.ExecutionContext.PlanConnection c) { if (c.type() == null) { throw new com.legend.error.NotImplementedException("the plan's " + c.className() + " takes a database type its body computes: the plan text reads only a literal one"); } return c.className() + "(type = \"" + c.type() + "\")"; }

    private static com.legend.compiler.spec.typed.ExecutionContext.@com.legend.base.Nullable PlanConnection firstFromConnectionName(
            com.legend.compiler.spec.typed.TypedSpec t) {
        return com.legend.compiler.spec.typed.ExecutionContext.froms(t).stream()
                .map(com.legend.compiler.spec.typed.TypedFrom::connectionName)
                .filter(java.util.Objects::nonNull).findFirst().orElse(null);
    }

    /** Pre-order search for the first {@code TypedFrom} carrying
     * chainMappings (the query-side withChainedMappings channel). */
    private static java.util.List<String> firstFromChainMappings(
            com.legend.compiler.spec.typed.TypedSpec t) {
        return com.legend.compiler.spec.typed.ExecutionContext.froms(t).stream()
                .map(com.legend.compiler.spec.typed.TypedFrom::chainMappings)
                .filter(c -> !c.isEmpty()).findFirst().orElse(java.util.List.of());
    }

    /** Pre-order search for the first {@code ->from(mapping, …)} in the
     * query tree — the branch-level context of cross-mapping queries. */
    private static @com.legend.base.Nullable String firstFromMapping(
            com.legend.compiler.spec.typed.TypedSpec t) {
        if (t instanceof com.legend.compiler.spec.typed.TypedFrom fr
                && fr.mapping().isPresent()) {
            return fr.mapping().get().fullPath();
        }
        for (com.legend.compiler.spec.typed.TypedSpec c : t.children()) {
            String m = firstFromMapping(c);
            if (m != null) {
                return m;
            }
        }
        return null;
    }

    /** The SEQUENCE envelope: parameterized lambdas open with a
     * FunctionParametersValidationNode, each let becomes an Allocation
     * (literal values = Constant nodes), and the terminal Relational
     * lowers with every open variable as a {@code ${name}} plan-template
     * parameter. */
    private static @com.legend.base.Nullable String sequencePlan(
            com.legend.compiler.spec.typed.TypedLambda lam,
            String mappingFqn, com.legend.compiler.spec.SpecCompiler specs,
            PlanEnv env, boolean quote, @com.legend.base.Nullable String timeZone,
            @com.legend.base.Nullable String connName, com.legend.model.ConnectionDefinition.DatabaseType dbType) {
        EngineParams params = EngineParams.none();
        java.util.LinkedHashMap<String, String> paramSpells =
                new java.util.LinkedHashMap<>();
        java.util.List<String> children = new java.util.ArrayList<>();
        java.util.List<QueryParameters.Declared> declared = QueryParameters.of(lam);
        if (!declared.isEmpty()) {
            java.util.List<String> ps = new java.util.ArrayList<>(declared.size());
            for (QueryParameters.Declared p : declared) {
                String signature = EngineParams.signature(p.type(), p.multiplicity());
                ps.add(p.name() + ":" + signature);
                paramSpells.put(p.name(), signature);
                String emFn = p.type() instanceof com.legend.compiler
                        .element.type.Type.EnumType et
                        ? PlanText.enumMapFnOf(env.ctx(),
                                mappingFqn, et.fqn())
                        : null;
                params.declare(p.name(), p.type(), p.optional(), emFn);
            }
            children.add(PlanText
                    .functionParametersNode(String.join(", ", ps)));
        }
        for (int i = 0; i < lam.body().size() - 1; i++) {
            if (!(lam.body().get(i)
                    instanceof com.legend.compiler.spec.typed.TypedLet let)) {
                throw new com.legend.error.NotImplementedException(
                        "plan: non-let intermediate statement");
            }
            children.add(EngineAllocations.node(let, mappingFqn, specs, env,
                    params, paramSpells, quote, timeZone, dbType, connName));
            params.let(let.name(), let.info().type());
        }
        TypedSpec term = lam.body().get(lam.body().size() - 1);
        if (term instanceof com.legend.compiler.spec.typed.TypedLet tlet) {
            // TRAILING let = Allocation node (ledger cluster 36; engine
            // processes a let cluster into AllocationExecutionNode and
            // emits Sequence only when clusters != 1) — a lone let IS
            // the plan, no Sequence envelope.
            children.add(java.util.Objects.requireNonNull(EngineAllocations
                    .node(tlet, mappingFqn, specs, env, params, paramSpells,
                            quote, timeZone, dbType, connName)));
            if (children.size() != 1) {
                throw new com.legend.error.NotImplementedException(
                        "plan: trailing let in a multi-node sequence"
                        + " (envelope type block from the let pending)");
            }
            return children.get(0);
        }
        String rootClass = PlanText.rootGetAllClass(java.util.List.of(term));
        if (rootClass == null) {
            throw new com.legend.error.NotImplementedException(
                    "plan: sequence terminal without a getAll root");
        }
        EngineSql es = engineSql(java.util.List.of(term), mappingFqn, specs,
                env, PureText.dialect(dbType), params,
                java.util.function.UnaryOperator.identity());
        String[] impl = SetImplementations.rootImpl(
                env.ctx(), mappingFqn, rootClass);
        // temp-table IN protocol + envelope assembly (extracted at the
        // file guardrail — PlanEnvelope owns the block-vs-sequence rule)
        return PlanEnvelope.emit(es, children, env, rootClass, impl,
                mappingFqn, term, connName, dbType,
                PureText.dialect(dbType),
                !lam.parameters().isEmpty());
    }

    /** The plan connection handle (cluster 60): the engine's generated
     * plan carries the runtime connection on SQLExecutionNode, with
     * processRuntimeTestConnections' DDL expansion on testDataSetupSqls
     * — a TestDatabaseConnection with a PRESENT csv ('' is a present
     * [0..1] value in pure) and no declared sqls gets setUpDataSQLs
     * text; a LocalH2DatasourceSpecification concatenates the expansion
     * onto its declared sqls. */
    private static @com.legend.base.Nullable PlanConn planConnOf(
            com.legend.compiler.spec.typed.@com.legend.base.Nullable ExecutionContext pc, PlanEnv env) {
        if (pc == null) {
            return new PlanConn(
                    // C4 (handed off): no readable connection — the engine test connection's database
                    "TestDatabaseConnection", EngineText.ENGINE_TEST_DATABASE.name(), null,
                    java.util.List.of(), null);
        }
        var ni = pc.connectionInstance();
        String storeFqn = pc.storeFqn();
        com.legend.model.DatabaseDefinition db = storeFqn == null ? null
                : env.ctx().findDatabase(storeFqn).orElse(null);
        java.util.function.Function<String, java.util.Optional<
                com.legend.model.DatabaseDefinition>> lookup =
                f -> env.ctx().findDatabase(f);
        if (ni == null) {
            return new PlanConn(
                    // C4 (handed off): no readable connection — the engine test connection's database
                    "TestDatabaseConnection", EngineText.ENGINE_TEST_DATABASE.name(), null,
                    java.util.List.of(), null);
        }
        String kind = com.legend.compiler.element.type.PlatformTypes
                .relationalConnectionSimpleName(ni.classFqn());
        if (kind == null) {
            throw new IllegalStateException(
                    "plan connection: unmatched connection class " + ni.classFqn());
        }
        // the database the context read declares (a literal, a let-bound or function-answered one); C4 (handed off,
        // as planDatabase): one it cannot read is planned for the engine test connection's
        String type = pc.databaseType() != null ? pc.databaseType() : EngineText.ENGINE_TEST_DATABASE.name();
        String csv = ni.properties().get("testDataSetupCsv")
                instanceof com.legend.compiler.spec.typed.TypedCString c
                ? c.value() : null;
        java.util.List<String> sqls = java.util.List.of();
        if (csv != null && db != null) {
            sqls = EngineSeedText.setUpDataSqlsText(csv, db, lookup, PureText.dialect(EngineText.ENGINE_TEST_DATABASE));
        }
        PlanConn.DsSpec spec = null;
        if (ni.properties().get("datasourceSpecification")
                instanceof com.legend.compiler.spec.typed
                        .TypedNewInstance ds
                && com.legend.model.ConnectionSpecification.TEST_DATA_SPECIFICATION_CLASS.equals(ds.classFqn())) {
            String specCsv = ds.properties().get("testDataSetupCsv")
                    instanceof com.legend.compiler.spec.typed
                            .TypedCString sc2
                    ? sc2.value() : null;
            java.util.List<String> specSqls = specCsv != null && db != null
                    ? EngineSeedText.setUpDataSqlsText(specCsv, db,
                            lookup, PureText.dialect(EngineText.ENGINE_TEST_DATABASE))
                    : java.util.List.of();
            spec = new PlanConn.DsSpec(
                    "LocalH2DatasourceSpecification", specCsv, specSqls);
        }
        return new PlanConn(kind, type, csv, sqls, spec);
    }

    /** The database a plan's connection declares. C4 (handed off,
     * docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md): a plan whose connection the reader cannot
     * read is the reader's gap, planned for the engine test connection's database until the rebuild reads it. */
    private static com.legend.model.ConnectionDefinition.DatabaseType planDatabase(
            com.legend.compiler.spec.typed.@com.legend.base.Nullable ExecutionContext pc) {
        String declared = pc == null ? null : pc.databaseType();
        return declared != null ? com.legend.database.Databases.named(declared) : EngineText.ENGINE_TEST_DATABASE;
    }

    /** The PLAN NODE MODEL for an executionPlan call — same shapes the
     * text printer spells (Sequence / FunctionParametersValidation /
     * RelationalInstantiation / SQLExecution). */
    static PlanNode planModel(
            com.legend.compiler.spec.typed.TypedNativeCall ep,
            com.legend.compiler.spec.SpecCompiler specs, PlanEnv env) {
        if (!(ep.args().get(0)
                instanceof com.legend.compiler.spec.typed.TypedLambda lam)) {
            throw new com.legend.error.NotImplementedException(
                    "plan walk: executionPlan argument shapes pending");
        }
        // mapping arg: the generalized reader (a bare ref, a dummy
        // ^Mapping, or the 2-arg overload with in-query from) — the
        // SAME rules the text printer already applies at planText
        // (E2E §4.4 cluster 8: this path demanded a bare ref only)
        String pmFqn = ep.args().size() > 1 && ep.args().get(1)
                instanceof com.legend.compiler.spec.typed.TypedPackageableRef pr
                ? pr.fullPath()
                : firstFromMapping(lam.body().get(lam.body().size() - 1));
        if (pmFqn == null) {
            throw new com.legend.error.NotImplementedException(
                    "plan walk: no mapping (arg or in-query from) named");
        }
        // same helper-call inlining as planToString: testRuntime(true)
        // carries the connection flags inside its body
        com.legend.compiler.spec.typed.ExecutionContext pc2 = ep.args().size() > 2
                ? RuntimeContexts.boundContext(ep.args().get(2), specs) : null;
        boolean quote = pc2 != null && pc2.quoteIdentifiers();
        String tz = pc2 != null ? pc2.timeZone() : null;
        EngineParams params = EngineParams.none();
        java.util.List<PlanNode.Param> fps =
                new java.util.ArrayList<>();
        for (QueryParameters.Declared p : QueryParameters.of(lam)) {
            params.declare(p.name(), p.type(), p.optional(), null);
            // supportsStream (engine storeContract:221 + executionPlan_
            // generation findParamsSupportedForStreamInput): the param
            // streams iff it is read under an in(...) call at least once
            // and NEVER in any other call position
            fps.add(new PlanNode.Param(
                    p.name(),
                    supportsStream(lam, p.name(),
                            src -> streamStoreOf(src, env.ctx(), pmFqn))));
        }
        TypedSpec term = lam.body().get(lam.body().size() - 1);
        // the runtime argument may carry relationalMapperPostProcessor
        // renames — extracted structurally, applied over the lowered IR
        java.util.function.UnaryOperator<String> mapperRenames =
                ep.args().size() > 2
                ? RelationalMapperRenames.extract(
                        ep.args().get(2), specs, env.queryLets(), env.ctx())
                : java.util.function.UnaryOperator.identity();
        // the runtime's ModelChainConnection mappings (and an in-query
        // from's chain) dispatch the M2M source layers — the same
        // context planToString resolves under (testModelConnection*)
        java.util.List<String> chainMaps = new java.util.ArrayList<>(
                pc2 != null ? pc2.chainMappings() : java.util.List.of());
        firstFromChainMappings(term).stream()
                .filter(m2 -> !chainMaps.contains(m2)).forEach(chainMaps::add);
        EngineSql es = engineSql(java.util.List.of(term), pmFqn,
                specs, env, PureText.dialect(planDatabase(pc2)),
                params, mapperRenames, chainMaps);
        PlanNode sqlNode = new PlanNode(
                "SQLExecutionNode", java.util.List.of(), es.sql(),
                java.util.List.of(),
                EXEC_TRACE_COMMENT,
                planConnOf(pc2, env));
        PlanNode rel = new PlanNode(
                "RelationalInstantiationExecutionNode",
                java.util.List.of(sqlNode), null, java.util.List.of());
        if (lam.parameters().isEmpty() && lam.body().size() == 1) {
            return rel;
        }
        PlanNode fpvn = new PlanNode(
                "FunctionParametersValidationNode", java.util.List.of(),
                null, fps);
        return new PlanNode("SequenceExecutionNode",
                java.util.List.of(fpvn, rel), null, java.util.List.of());
    }

    /** The member name of a typed enum-shaped read (DatabaseType.H2). */
    /** Engine stream-input rule (storeContract.pure:221 supportsStream +
     * executionPlan_generation.pure findParamsSupportedForStreamInput): a
     * parameter SUPPORTS STREAM iff at least one read sits under an
     * {@code in(...)} call (directly or through a collection literal) and
     * NO read sits anywhere else. The supported flag re-evaluates at
     * every call boundary (a read under {@code isEmpty}/{@code map}/...
     * is an unsupported occurrence, even inside an in's argument tree). */
    private static boolean supportsStream(
            com.legend.compiler.spec.typed.TypedLambda lam, String param,
            java.util.function.Function<TypedSpec, String> storeOf) {
        boolean[] flags = new boolean[2];   // {under-in, elsewhere}
        java.util.Set<String> inStores = new java.util.LinkedHashSet<>();
        for (TypedSpec b : lam.body()) {
            streamScan(b, param, false, "", flags, inStores, storeOf);
        }
        // engine findParamsSupportedForStreamInput: supported usages
        // spanning MORE THAN ONE STORE also disqualify (the TwoDB pin)
        return flags[0] && !flags[1] && inStores.size() <= 1;
    }

    private static void streamScan(TypedSpec n, String param,
            boolean underIn, String store, boolean[] flags,
            java.util.Set<String> inStores,
            java.util.function.Function<TypedSpec, String> storeOf) {
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable v
                && v.name().equals(param)) {
            if (underIn) {
                flags[0] = true;
                inStores.add(store);
            } else {
                flags[1] = true;
            }
            return;
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedLambda il
                && il.parameters().contains(param)) {
            return;   // shadowed
        }
        // a FILTER's predicate reads belong to ITS chain's store
        // (engine elementPathForCluster — each cluster carries its store)
        if (n instanceof com.legend.compiler.spec.typed.TypedFilter tf) {
            streamScan(tf.source(), param, false, store, flags, inStores,
                    storeOf);
            streamScan(tf.predicate(), param, false,
                    storeOf.apply(tf.source()), flags, inStores, storeOf);
            return;
        }
        boolean isIn = n instanceof
                com.legend.compiler.spec.typed.TypedNativeCall nc
                && "meta::pure::functions::collection::in"
                        .equals(com.legend.builtin.Comparisons.name(nc.callee().qualifiedName()));
        boolean carry = n instanceof
                com.legend.compiler.spec.typed.TypedCollection && underIn;
        for (TypedSpec c : n.children()) {
            streamScan(c, param, isIn || carry, store, flags, inStores,
                    storeOf);
        }
    }

    /** The DATABASE behind a chain's first class extent — the stream
     * scan's store key (falls back to the class FQN when unmapped). */
    private static String streamStoreOf(TypedSpec source,
            com.legend.compiler.element.ModelContext ctx, String mappingFqn) {
        TypedSpec cur = source;
        java.util.ArrayDeque<TypedSpec> q = new java.util.ArrayDeque<>();
        q.add(cur);
        while (!q.isEmpty()) {
            TypedSpec x = q.poll();
            if (x instanceof com.legend.compiler.spec.typed.TypedGetAll ga) {
                try {
                    return SetImplementations.rootImpl(ctx,
                            mappingFqn, ga.classFqn())[2];
                } catch (com.legend.error.NotImplementedException e) {
                    return ga.classFqn();
                }
            }
            q.addAll(x.children());
        }
        return "";
    }

    private static String typedEnumTail(TypedSpec v) {
        if (v instanceof com.legend.compiler.spec.typed.TypedEnumValue ev) {
            return ev.value();
        }
        if (v instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa) {
            return pa.property();
        }
        return String.valueOf(v);
    }

    /** A DDL text generator's text ({@code toDDL}'s deprecated forms, D30: a plan-time value): the engine walks its
     *  Database metamodel, we render from the compiled store model in the engine's text (the shared preparation,
     *  2026-10-31: the body driver's prelude wrote it until then). */
    public static String ddlText(
            com.legend.compiler.spec.typed.TypedNativeCall ds, PlanEnv env) {
        String fqn = ds.callee().qualifiedName();
        if (DROP_SCHEMA_STATEMENT.equals(fqn)
                || CREATE_SCHEMA_STATEMENT.equals(fqn)) {
            if (!(ds.args().get(0)
                    instanceof com.legend.compiler.spec.typed.TypedCString sc)) {
                throw new IllegalStateException(fqn + ": only literal schema"
                        + " names are supported, got "
                        + ds.args().get(0).getClass().getSimpleName());
            }
            // the engine text renders the IR's schema DDL, as the table statements below
            // (the dialect program's Phase 3, 2026-10-16: until then the text was written here)
            return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(DROP_SCHEMA_STATEMENT.equals(fqn)
                    ? new com.legend.sql.SqlDdl.DropSchema(sc.value(), false)
                    : new com.legend.sql.SqlDdl.CreateSchema(sc.value(), false));
        }
        // 2-arg forms default the schema (toDDL.pure:34-42)
        boolean twoArg = ds.args().size() == 2;
        if (!(ds.args().get(0)
                instanceof com.legend.compiler.spec.typed.TypedPackageableRef db)
                || !(ds.args().get(twoArg ? 1 : 1)
                        instanceof com.legend.compiler.spec.typed.TypedCString a1)
                || (!twoArg && !(ds.args().get(2)
                        instanceof com.legend.compiler.spec.typed.TypedCString))) {
            throw new IllegalStateException(fqn + ": literal"
                    + " (database, ['schema',] 'table') arguments required");
        }
        String sch = twoArg ? "default" : a1.value();
        String tbl = twoArg ? a1.value()
                : ((com.legend.compiler.spec.typed.TypedCString)
                        ds.args().get(2)).value();
        String lookup = "default".equals(sch) ? tbl : sch + "." + tbl;
        var declared = env.ctx().findTableDefinition(db.fullPath(), lookup);
        if (DROP_TABLE_STATEMENT.equals(fqn)) {
            // the table named as its store declared it, as the create statement names it (A2, 2026-11-19: legend-engine's
            // printer spelled every name bare, so its two texts agreed; a table the store does not declare, bare)
            return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(declared.map(d -> com.legend.setup.Ddl
                    .dropDeclaredTable(d, sch)).orElseGet(() -> com.legend.setup.Ddl.dropTable(sch, tbl)));
        }
        com.legend.model.DatabaseDefinition.TableDefinition def = declared.orElseThrow(() -> new IllegalStateException(
                "createTableStatement: no table '" + lookup + "' in store " + db.fullPath()));
        // the ENGINE_TEXT flavor of the ONE generator (NOT NULL /
        // PRIMARY KEY constraints) — the EXECUTION flavors stay
        // constraint-free for DuckDB re-seeds
        return PureText.dialect(EngineText.ENGINE_TEST_DATABASE).render(com.legend.setup.Ddl.createTable(def, sch));
    }

    /** PUSH_DOWN_ENUM_TRANSFORM on this plan's context: legend-engine's plan printer's enum-tuple form follows it
     *  (moved from planner.BodyPlanner, J40, 2026-11-18: its callers were the edge's alone). */
    static boolean pushDownEnums(PlanEnv env, java.util.List<TypedSpec> body) {
        return BodyPlanner.featuresOf(env, body).contains(com.legend.platform.Feature.PUSH_DOWN_ENUM_TRANSFORM);
    }

}
