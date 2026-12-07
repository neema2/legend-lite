// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.ResolvedNames;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.SourceSubst;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.Lets;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCFloat;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedVariable;
import com.legend.error.NotImplementedException;
import com.legend.lineage.ColumnLineageRows;
import com.legend.lineage.LineageRows;
import com.legend.lineage.ScanColumns;
import com.legend.lineage.ScanRelations;
import com.legend.lowering.SqlPostProcessors;
import com.legend.model.ConnectionDefinition;
import com.legend.plan.LazyRows;
import com.legend.plan.PlanRows;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.protocol.spec.AppliedProperty;
import com.legend.protocol.spec.CString;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.protocol.spec.Variable;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSelect;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;

/** The Allocation plan-node factory for let bindings (extracted from
 * BodyDriver at the file guardrail; the planner's since the seam
 * program's S2g, 2026-10-31: the handles' and activities' rows are
 * planning facts, written with no session). */
public final class PlanAllocations {

    private PlanAllocations() {
    }

    // (registerPlanRows, a plan handle's nodes as rows under its scope, handed to the step after inlining that answered
    // them: deleted with legend-engine's plan text for tests, build 3 of the one-edition program, 2026-12-04, the user's
    // ruling "Okay we can delete the second PlanGen" -- no plan handle is answered; where to find it,
    // docs/records/engine-plan-generator-NOTE-2026-12-04.md)

    /** The SQL an execute() call's RelationalActivity records: lite's own
     * render of the frame's OWN assembled chain (the caller's lets already
     * folded, the mapping attached — the same chain the frame runs, the SQL
     * that runs: S310). Null only where the call names no mapping argument;
     * a chain its dialect cannot write is refused by name
     * ({@link #activityOrRefused}). */
    public static @Nullable String activitySql(
            TypedNativeCall ec,
            TypedSpec chain,
            List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env) {
        Activity activity = activity(ec, chain, letPrefix, specs, env);
        return activity == null ? null : activity.sql();
    }

    /** What an execute() call ran, as its activities record it: the SQL that runs, and the set an aggregation-aware
     *  mapping routed its query to, where one did (census C15 of the one-edition program, 2026-12-03; the user's
     *  ruling of that day, plan of record item 35: a product fact, its print legend-engine's door's) -- the first set
     *  the resolution of the chain routed to, its root's ({@code StoreResolver#routedSets}). */
    record Activity(String sql, @Nullable String routedTo) {
    }

    /** {@link #activitySql}'s activity, with the set its query was routed to; null, or refused, as
     *  {@link #activitySql} is. */
    static @Nullable Activity activity(TypedNativeCall ec, TypedSpec chain, List<TypedSpec> letPrefix,
            SpecCompiler specs, PlanEnv env) {
        if (ec.args().size() < 2) {
            return null;
        }
        TypedSpec m = Lets.bound(ec.args().get(1), letPrefix);
        // no mapping named (a placeholder ^Mapping() and none in the chain): the query is written all the same -- a
        // relation query needs none, as legend-engine's router runs a store cluster with no mapping under a dummy one
        // (router_execution.pure:78-82). A class fetch with no mapping resolves as the run resolves it, through the
        // mappings the from()'s runtime declares (ClassSources, the chain's own from() first), and is refused by name
        // only where none or several of them bind the class -- when the activity is read (the backfill audit of
        // 2026-12-07: no activity at all until then; this comment made precise by the build audit's NIT, the same day)
        String mappingFqn = m instanceof TypedPackageableRef pr
                ? pr.fullPath() : chainMapping(chain);
        // S310 (RULED by the user 2026-11-14, DE2 (a)): the activity reports the SQL that runs, at every door (C14 of the
        // one-edition program, 2026-12-03, the user: "yes the sql lite ran!"; until then legend-engine's doors reported
        // legend-engine's H2 text, the edge's form of a two-form hook); the one rule for an activity's SQL or none (C5-J
        // item 4 and the C5-J audit's nit, 2026-11-15; merged 2026-11-15, #106 into #104)
        return activityOrRefused(() -> activityLite(List.of(chain), mappingFqn, specs, env));
    }

    /**
     * An activity's SQL, or a refusal by name: the ONE rule for an {@code execute()}'s activity ({@link #activitySql}).
     * Lite's render reaching a reduction its dialect cannot encode is refused by name, in these words and the
     * dialect's own, still a {@link com.legend.sql.DialectCapability} (its readers key on the class) with the
     * dialect's as its cause (census F10b, 2026-12-07; AGENTS.md invariant 4): until then the activity recorded no SQL,
     * and a body that never read it passed. Measured before the change: it was reached zero times in both corpus
     * lanes, PCT on DuckDB and every suite of the core, the test runner and compatibility
     * ({@code docs/records/build-g1-fallbacks-2026-12-07}). Anything else fails the body by its own name, as before.
     */
    static <T> T activityOrRefused(java.util.function.Supplier<T> render) {
        try {
            return render.get();
        } catch (com.legend.sql.DialectCapability e) {
            com.legend.sql.DialectCapability refused = new com.legend.sql.DialectCapability(
                    REFUSED_ACTIVITY + e.getMessage());
            refused.initCause(e);
            throw refused;
        }
    }

    /** The words {@link #activityOrRefused} refuses an activity with, before the dialect's own. */
    static final String REFUSED_ACTIVITY = "an execute()'s activity SQL the dialect cannot write, refused by name: ";

    // (activitySql's two forms, the ActivityTexts hook and its product form LITE_ACTIVITY: deleted 2026-12-03, C14 of the
    // one-edition program -- every door's activity reports lite's own SQL, activityLiteSql)

    /** LITE'S OWN SQL for an execute's chain (S310, RULED by the user 2026-11-14, DE2 (a): the product's activity
     *  record reports what actually runs): the chain inlined, resolved and lowered as a product statement is
     *  ({@link BodyPlanner#lowerAndPrepare}), written in the dialect of the database the statement runs on -- the
     *  planning's own where it chose one, else the style's for the runtime's database. */
    static String activityLiteSql(List<TypedSpec> raw, @Nullable String mappingFqn, SpecCompiler specs,
            PlanEnv env) {
        return activityLite(raw, mappingFqn, specs, env).sql();
    }

    /** {@link #activityLiteSql}'s activity: the SQL, and the first set the resolution routed to
     *  ({@code StoreResolver#routedSets}, census C15). */
    private static Activity activityLite(List<TypedSpec> raw, @Nullable String mappingFqn, SpecCompiler specs,
            PlanEnv env) {
        com.legend.sql.dialect.SqlDialect dialect = env.dialect() != null ? env.dialect()
                : com.legend.database.Databases.dialect(com.legend.Compiler.executesOn(env.ctx(), env.runtimeFqn()));
        List<TypedSpec> body = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(raw);
        com.legend.resolver.StoreResolver resolver = BodyPlanner.resolver(specs, env,
                com.legend.resolver.StampedCode.NONE);
        body = resolver.resolve(body, env.runtimeFqn(), mappingFqn, List.of());
        List<String> routed = resolver.routedSets();
        return new Activity(sent(BodyPlanner.lowerAndPrepare(body, env, env.ctx(), dialect, false), dialect),
                routed.isEmpty() ? null : routed.get(0));
    }

    /** THE TEXT THE RUNNER SENDS for the query {@code q} (S461, the user, 2026-12-03, "yes the sql lite ran!"; the
     *  orchestrator's audit of piece 2(b), item 3): the steps every product statement takes after lowering -- its enum
     *  values' tables ({@code EnumValueTables}), its {@code data:} sources read as the database takes them
     *  ({@link DataSources#read}) -- and the statement's own render ({@code renderStatement}), a bound parameter as the
     *  {@code ?} the runner sends. Until then a second render ({@code render}) without those steps. Not applied: a shared
     *  relation staged into a temporary table first ({@code PlanMaker.stagedShared}, ClickHouse alone), whose table's
     *  name is the program's to number. A statement holding a per-key region (a dynamic pivot's columns) is refused by
     *  name: the runner writes the region once per key its probe reads, so no one text is what runs (the backfill
     *  audit of 2026-12-07; the old render's {@code SqlWriter.text} refused it so, and S486's {@code ?} covers a bound
     *  parameter alone). */
    static String sent(SqlQuery q, com.legend.sql.dialect.SqlDialect dialect) {
        com.legend.sql.dialect.RenderedStatement written =
                dialect.renderStatement(DataSources.read(com.legend.sql.EnumValueTables.apply(q), dialect));
        if (!written.regions().isEmpty()) {
            throw new NotImplementedException("an activity's SQL of a statement written once per key (a dynamic"
                    + " pivot's columns): the text that runs is the runner's, one copy of the region per key");
        }
        return written.sql();
    }

    /** The mapping the chain itself carries (an in-query {@code from(m, r)}
     * / {@code withMapping(m)} — the execute's own mapping argument being a
     * placeholder {@code ^Mapping()}), outermost first; null when none. */
    private static @Nullable String chainMapping(TypedSpec chain) {
        TypedSpec cur = chain;
        while (cur != null) {
            if (cur instanceof TypedFrom f
                    && f.mapping().isPresent()) {
                return f.mapping().get().fullPath();
            }
            var kids = cur.children();
            cur = kids.isEmpty() ? null : kids.get(0);
        }
        return null;
    }

    /** An execute() call's Result and activity rows under the call's
     * scope: ONE RelationalActivity carrying the SQL the platform ran
     * (its own render — the same pipeline as toSQLString) and the
     * execution-trace COMMENT the statement really carried (batch 83:
     * ExecutionTrace's stamp of the frame's own run; a frame that did not
     * run records none), and no rewritten query is printed from Java
     * (the routed query as rows is its own leg). */
    public static void registerActivityRows(TypedNativeCall ec,
            TypedSpec chain,
            List<TypedSpec> letPrefix,
            SpecCompiler specs,
            @Nullable String comment,
            PlanEnv env) {
        registerActivityRows(ec, chain, letPrefix, specs, comment, null, env);
    }

    /** {@link #registerActivityRows} where the activity's comment is {@code commentParameter}'s value, a plan
     *  parameter bound when the plan runs (the test-is-the-product plan's M3f, R17 C4: the trace stamp of the
     *  statement that runs the frame, minted per execution as upstream mints it), when it is given. */
    public static void registerActivityRows(TypedNativeCall ec,
            TypedSpec chain,
            List<TypedSpec> letPrefix,
            SpecCompiler specs,
            @Nullable String comment, @Nullable String commentParameter,
            PlanEnv env) {
        String scope = PlanRows.scopeId(ec);
        if (env.planRows().containsKey(scope)) {
            return;
        }
        // the SQL is a second render of the chain: computed only if a
        // program reads the result's activities (no SQL = no rows, as ever)
        env.planRows().put(scope, new LazyRows(
                () -> activityRows(scope, activity(ec, chain, letPrefix, specs, env), comment, commentParameter)));
    }

    // (NO_ROUTING_ACTIVITY, the product's form of the two-form RoutedQueries -- none -- and the hook itself, legend-engine's
    // AggregationAwareActivity text the edge's form (J5 of the edge audit, 2026-11-17): deleted 2026-12-03, census C15 of
    // the one-edition program, the user's ruling of that day -- the set a query was routed to is a product fact of every
    // door's activity, Activity#routedTo, and legend-engine's door prints its text where a test reads it)

    /** The activity row's comment column (results scope, activity id, scope, index, kind, sql, comment, rewritten). */
    private static final int COMMENT = 5;

    private static LazyRows.@Nullable Computed activityRows(String scope, @Nullable Activity activity,
            @Nullable String comment, @Nullable String commentParameter) {
        if (activity == null) {
            return null;
        }
        String sql = activity.sql();
        // the routing (census C15, 2026-12-03): an AggregationAwareActivity whose rewritten query is the set the query
        // was routed to, lite's fact -- no SQL, no comment; legend-engine's print of the routed query is its door's
        List<String> routing = activity.routedTo() == null ? null
                : List.of("AggregationAwareActivity", "", "", activity.routedTo());
        Map<String, List<List<String>>> rows =
                new LinkedHashMap<>();
        rows.put("results", List.of(List.of(scope)));
        List<List<String>> acts = new ArrayList<>();
        acts.add(List.of(scope + "/0", scope, "0",
                "RelationalActivity", sql, comment == null ? "" : comment, ""));
        if (routing != null) {
            // the routing activity after the statement's, as Pure's own store contract appends it
            // (core/store/aggregationAware/storeContract.pure:54-57, $result.activities->add(...))
            List<String> row = new ArrayList<>(List.of(scope + "/1", scope, "1"));
            row.addAll(routing);
            acts.add(List.copyOf(row));
        }
        rows.put("activities", acts);
        return new LazyRows.Computed(rows, commentParameter == null ? List.of()
                : List.of(new LazyRows.Parameter("activities", 0, COMMENT,
                        commentParameter)));
    }

    /** Every HANDLE native call inside a let's binding registers its rows
     * (the handle may sit under ->toOne(), ->removeDuplicates(), a cast —
     * the walk is shape-free). */
    public static void registerHandlesIn(String letName,
            TypedSpec rhs,
            List<TypedSpec> letPrefix,
            SpecCompiler specs,
            PlanEnv env) {
        if (rhs instanceof TypedNativeCall pn
                && PlatformTypes.handleRowClass(
                        pn.callee().id(), pn.callee().returnType()) != null) {
            registerHandleRows(letName, pn, letPrefix, specs, env);
        }
        for (TypedSpec c : rhs.children()) {
            registerHandlesIn(letName, c, letPrefix, specs, env);
        }
    }

    /** A HANDLE native bound by a let (scanRelations, scanColumns): its rows register under the handle's scope
     *  (LineageRows; a plan handle registers none since build 3 of the one-edition program, 2026-12-04). */
    public static void registerHandleRows(String letName,
            TypedNativeCall pn,
            List<TypedSpec> letPrefix,
            SpecCompiler specs,
            PlanEnv env) {
        String fqn = pn.callee().qualifiedName();
        if (PlatformTypes.SCAN_RELATIONS
                .equals(fqn)) {
            registerLineageRows(letName, pn, letPrefix, env);
        } else if (PlatformTypes.SCAN_COLUMNS
                .equals(fqn)) {
            registerColumnLineageRows(letName, pn, letPrefix, specs, env);
        }
    }

    /** Whether a lineage or plan scan's failure leaves the handle with no rows (its walls stand): every one the
     *  lowering raises but the raw-SQL refusal, which propagates by name (the final audit of 9af16fbe58's J7,
     *  2026-11-14: the catches swallowed Compiler.lowerResolved's refusal, answering "no rows"). */
    static boolean noLineageRows(RuntimeException e) {
        return !QueryDoor.isRawSqlRefusal(e);
    }

    /** The column-lineage chain's rows: the query lambda is chased from
     * the scanColumns let through {@code buildPropertyTree($p.result)},
     * {@code scanProperties(<lambda>.expressionSequence->at(0)->
     * evaluateAndDeactivate(), …)} in the protocol lets; the columns are
     * the ones the LOWERED plan reads (ScanColumns over
     * Compiler.lowerResolved — the real pipeline's output). */
    private static void registerColumnLineageRows(String letName,
            TypedNativeCall pn,
            List<TypedSpec> letPrefix,
            SpecCompiler specs,
            PlanEnv env) {
        String scope = PlanRows.scopeId(pn);
        if (env.planRows().containsKey(scope)) {
            return;
        }
        Map<String, ValueSpecification> lets =
                new LinkedHashMap<>();
        ValueSpecification scan = null;
        for (ValueSpecification st : env.protocolBody()) {
            CString ln =
                    SourceSubst.letName(st);
            if (ln == null) {
                continue;
            }
            ValueSpecification v =
                    ((AppliedFunction) st).parameters().get(1);
            if (ln.value().equals(letName)) {
                scan = v;
                break;
            }
            lets.put(ln.value(), v);
        }
        // scanColumns(tree, m) under removeDuplicates → tree → buildPropertyTree(
        // $p.result) → $p → scanProperties(vs, …) → vs → lambda
        ValueSpecification cur = scan;
        LambdaFunction ql = null;
        for (int guard = 0; guard < 16 && cur != null && ql == null; guard++) {
            switch (cur) {
                case LambdaFunction lf -> ql = lf;
                case Variable v ->
                        cur = lets.get(v.name());
                case AppliedProperty ap -> cur = ap.receiver();
                case AppliedFunction af ->
                        cur = af.parameters().isEmpty() ? null : af.parameters().get(0);
                default -> cur = null;
            }
        }
        TypedSpec m =
                Lets.bound(
                        pn.args().get(1), letPrefix);
        String runtimeFqn = env.runtimeFqn();
        if (ql == null || runtimeFqn == null
                || !(m instanceof TypedPackageableRef mr)) {
            return;
        }
        try {
            // the nested query is the enclosing query's code: typed by its spec compiler, in its edition (B1a)
            SqlQuery plan = Compiler.lowerResolved(ql, specs,
                    runtimeFqn, mr.fullPath());
            var rows = ColumnLineageRows.rows(scope, env.ctx(),
                    mr.fullPath(), ScanColumns.entries(plan));
            env.planRows().put(scope, rows);
        } catch (NotImplementedException e) {
            // the lowering's named refusal alone (C5-J item 4, 2026-11-15, G7: until then any IllegalStateException as
            // well): a query the column scan's lowering does not plan yet (a class-typed property used whole is graph
            // output). Anything else fails the body by name
            if (!noLineageRows(e)) {
                throw e;
            }
            // no rows: the symbolic handle's walls stand
        }
    }

    /** The lineage scan walks the RAW query lambda (the protocol AST the
     * source spelled — property paths, tds joins); it is found by the
     * let's name in the query's protocol body, its query argument chased
     * through the protocol lets. A tree the scanner cannot build registers
     * nothing (the handle stays symbolic; its reads keep their walls). */
    private static void registerLineageRows(String letName,
            TypedNativeCall pn,
            List<TypedSpec> letPrefix,
            PlanEnv env) {
        String scope = PlanRows.scopeId(pn);
        if (env.planRows().containsKey(scope)) {
            return;
        }
        Map<String, ValueSpecification> lets =
                new LinkedHashMap<>();
        AppliedFunction scan = null;
        for (ValueSpecification st : env.protocolBody()) {
            CString ln =
                    SourceSubst.letName(st);
            if (ln == null) {
                continue;
            }
            ValueSpecification v =
                    ((AppliedFunction) st).parameters().get(1);
            if (ln.value().equals(letName)
                    && v instanceof AppliedFunction af) {
                scan = af;
                break;
            }
            lets.put(ln.value(), v);
        }
        // a ->toOne() over the scan is the same scan
        while (scan != null && scan.parameters().size() == 1
                && ResolvedNames.referents(scan).stream().anyMatch(Pure::isToOneCall)
                && scan.parameters().get(0)
                        instanceof AppliedFunction inner) {
            scan = inner;
        }
        if (scan == null || scan.parameters().isEmpty()) {
            return;
        }
        ValueSpecification q = scan.parameters().get(0);
        while (q instanceof Variable qv
                && lets.containsKey(qv.name())) {
            q = lets.get(qv.name());
        }
        if (!(q instanceof LambdaFunction ql)) {
            return;
        }
        TypedSpec m =
                Lets.bound(
                        pn.args().get(1), letPrefix);
        if (!(m instanceof TypedPackageableRef mr)) {
            return;
        }
        // a scan that fails, fails the body by name (C5-J item 4, 2026-11-15, G7: until then a NotImplementedException
        // or an IllegalStateException registered nothing, and the handle's reads met its walls instead; the census of
        // core's suites, PCT's channels and both corpora found none)
        var lines = ScanRelations.lines(env.ctx(), ql,
                mr.fullPath(), pn.args().size() == 4);
        var rows = LineageRows.rows(scope, lines);
        env.planRows().put(scope, rows);
    }
}
