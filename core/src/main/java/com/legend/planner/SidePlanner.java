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
 * A statement's or a verdict SIDE's plan, made with no session (the planner-driver seam program's S4a, 2026-10-31;
 * the body driver's prelude, {@code planStaged} and {@code wrapSide} until then, which opened the system route's
 * session while they planned): the body prepared under the system route it reads ({@link SystemRoutes}), lowered and
 * prepared as the judge that reads it asks, and wrapped as a side -- its shape, its shape's type and, where a canon
 * rider asks (the database judge's verdict planning), the canon columns the verdict statement composes. The route is
 * a fact of the plan: the driver opens its session and runs what runs (a prepared kind with no plan).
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
     *  its answer with no plan ({@link Unplanned}: an effect, a store write, a DDL text, a handle, an effectful map),
     *  which the driver answers. */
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

    /** {@code body} (a side already inlined, staged and resolved) planned: {@code identityLane} the identity lane
     *  without a rider (a rider implies it); {@code hostSide} the host judge's preparation (the identity lane's flag
     *  alone, no wire reconciliation) where the database judge's side takes the verdict lane's. */
    public static Staged staged(List<TypedSpec> body, PlanEnv env, boolean identityLane, boolean hostSide) {
        Set<String> stores = new java.util.TreeSet<>();
        for (TypedSpec n : body) {
            BodyPlanner.collectStores(n, stores);
        }
        Routed r = prepare(body, env);
        if (!(r.prepared() instanceof Prepared.Planned p)) {
            return new Unplanned(r.prepared(), r.route());
        }
        PlanEnv penv = p.env();
        SqlQuery plan = BodyPlanner.lowerAndPrepare(p.body(), penv, penv.ctx(), penv.writtenIn(),
                hostSide ? identityLane : true);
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
    // since step 9's S10, 2026-11-30 -- testplan/SideWrap. What stays here is the product's entry the test runner plans
    // an assert's side and condition through: prepare, staged, over, overSides; AGENTS.md's tenet "asserts are a product
    // feature, run by the test runner")
}
