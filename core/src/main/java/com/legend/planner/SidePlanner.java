// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.sql.SqlQuery;

import java.util.List;
import java.util.Set;

/**
 * A SIDE's plan -- a value a statement or a comparison reads -- made with no session (the planner-driver seam
 * program's S4a, 2026-10-31; the body driver's prelude until then, which opened the system route's session while it
 * planned): the body prepared under the system route it reads ({@link SystemRoutes}), lowered and prepared, and a
 * condition over sides already bound ({@link #over}, {@link #overSides}) lowered as the product lowers it. The route is
 * a fact of the plan: the caller opens its session and runs what runs (a prepared kind with no plan). The product's
 * entry: an assert's sides and its condition are planned through it (AGENTS.md, "Asserts are a product feature, run by
 * the test runner"; step 9's S10, 2026-11-30: the canon wrap, the rider and the JSON key order went to the test
 * planner, and the judge's flag with them).
 */
public final class SidePlanner {

    private SidePlanner() {
    }

    /** A body prepared ({@link BodyPlanner#prepare}) under its system route: null where it reads no system store,
     *  so it runs on the body's own session. */
    public record Routed(Prepared prepared, SystemRoutes.@Nullable Route route) {
    }

    /** {@code body} prepared under the system route it reads, written in the route's catalog's dialect (B4). */
    static Routed prepare(List<TypedSpec> body, PlanEnv env) {
        SystemRoutes.Route route = SystemRoutes.of(body, env);
        PlanEnv routed = route == null ? env : SystemRoutes.onCatalog(env, route);
        return new Routed(BodyPlanner.prepare(body, routed), route);
    }

    /** A side planned before the canon wrap: a body the database queries ({@link Bare}), or a prepared kind given
     *  its answer with no plan ({@link Unplanned}: an effect, a store write, a DDL text, an effectful map), which the
     *  driver answers; a handle is refused by name ({@link ProductStatements#handleRefused}). */
    public sealed interface Staged {
        SystemRoutes.@Nullable Route route();
    }

    /** A prepared kind with no plan, under its route. */
    public record Unplanned(Prepared prepared, SystemRoutes.@Nullable Route route) implements Staged {
    }

    /** A side's plan, its planned root, the collection declaration (a primitive collection declared over a
     *  relation root), the planning half it was planned on, its route, and whether it reads no store. */
    public record Bare(SqlQuery plan, TypedSpec root,
            com.legend.compiler.element.type.@Nullable ExprType declaredInfo, PlanEnv env,
            SystemRoutes.@Nullable Route route, boolean storeFree) implements Staged {
    }

    /** {@code body} (a side already inlined, staged and resolved) planned, {@code identityLane} the lowering's identity
     *  lane ({@link BodyPlanner#lowerAndPrepare}'s flag: an instance's identity carried with it). (Its caller chose the
     *  flag from its judge until step 9's S10, 2026-11-30, through a second flag; the planner names no judge.) */
    public static Staged staged(List<TypedSpec> body, PlanEnv env, boolean identityLane) {
        Set<String> stores = new java.util.TreeSet<>();
        for (TypedSpec n : body) {
            BodyPlanner.collectStores(n, stores);
        }
        Routed r = prepare(body, env);
        if (r.prepared() instanceof Prepared.Handle h) {
            // a handle whose answer is read: refused by name here, the product's one wording (the user's decision 4,
            // 2026-12-06; the test runner refused it with the planner's wording until the backfill audit of 2026-12-07)
            throw ProductStatements.handleRefused(h.type().typeName());
        }
        if (!(r.prepared() instanceof Prepared.Planned p)) {
            return new Unplanned(r.prepared(), r.route());
        }
        PlanEnv penv = p.env();
        SqlQuery plan = BodyPlanner.lowerAndPrepare(p.body(), penv, penv.ctx(), penv.writtenIn(), identityLane);
        // (the canon's JSON key order, a verdict's: the test planner's since step 9's S10, 2026-11-30, applied to the
        // side's plan where its rider asks -- testplan/JsonKeyOrder)
        return new Bare(plan, p.root(), collectionDeclared(p.declaredInfo(), p.root()) ? p.declaredInfo() : null,
                penv, r.route(), stores.isEmpty());
    }

    /** {@code condition} over its sides' bound values ({@link com.legend.lowering.Lowerer#over}: an assert as the
     *  Pure condition it means, each side's name the column that holds its value), lowered with the lowerer a side's
     *  body is lowered with ({@link BodyPlanner#lowererFor}: the model's layouts and keys, the environment's time
     *  zone, features and options), so the condition is the product's own SQL and no judge's (the equality program's
     *  first slice, 2026-11-26). A comparison across types in it is refused by name, as in any body lite plans. */
    public static com.legend.sql.SqlExpr over(TypedSpec condition,
            java.util.Map<String, com.legend.sql.SqlExpr> bound, PlanEnv env) {
        com.legend.compiler.spec.CrossTypeComparisons.refuse(List.of(condition));
        return BodyPlanner.lowererFor(List.of(condition), env, env.ctx(), true).over(condition, bound);
    }

    /** {@code comparison} over its two sides BOUND ONCE ({@link com.legend.lowering.Lowerer#overSides}: each side's
     *  typed node standing for the value and the rows the caller's statement already holds), lowered with the lowerer
     *  a side's body is lowered with -- an assert of two values as the product's own {@code ==} of them (step 6B,
     *  slice 6). A comparison across types in it is refused by name, as in any body lite plans. */
    public static com.legend.sql.SqlExpr overSides(TypedSpec comparison,
            java.util.IdentityHashMap<TypedSpec, com.legend.sql.SqlExpr> values,
            java.util.IdentityHashMap<TypedSpec, SqlQuery> rows, PlanEnv env) {
        com.legend.compiler.spec.CrossTypeComparisons.refuse(List.of(comparison));
        return BodyPlanner.lowererFor(List.of(comparison), env, env.ctx(), true).overSides(comparison, values, rows);
    }

    /** Whether {@code declaredInfo} declares a primitive collection over a relation-rooted {@code root}: the side is
     *  then that collection, not the relation. */
    public static boolean collectionDeclared(
            com.legend.compiler.element.type.@Nullable ExprType declaredInfo, TypedSpec root) {
        return declaredInfo != null
                && declaredInfo.type() instanceof Type.Primitive
                && declaredInfo.multiplicity().requireBounded("result shape").isMany()
                && Type.isRelation(root.info().type());
    }

    // (SidePlan and wrap, a side's plan wrapped with the canon columns a verdict statement composes: the test planner's
    // since step 9's S10, 2026-11-30 -- testplan/SideWrap)
}
