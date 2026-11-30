// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.compiler.element.EqualityKeys;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.lowering.CanonicalRenderSql;
import com.legend.plan.ResultShape;
import com.legend.planner.PlanEnv;
import com.legend.sql.SqlQuery;

/**
 * A SIDE'S PLAN AS ITS JUDGE READS IT (planner/SidePlanner's until step 9's S10, 2026-11-30): the plan the product
 * planned for an assert's side ({@code planner.SidePlanner.staged}), wrapped with the canon columns the database judge's
 * verdict statement composes where a canon rider asks. The product plans the side; this is the test runner's step after
 * it (AGENTS.md's tenet "asserts are a product feature, run by the test runner").
 */
public final class SideWrap {

    private SideWrap() {
    }

    /** A side's plan as its judge reads it: the plan (wrapped with the canon columns where a rider asks), its shape
     *  and its shape's type. */
    public record SidePlan(SqlQuery plan, ExprType shapeInfo,
            ResultShape shape) {
    }

    /** {@code plan} as a side: its shape and shape type, and, where a canon rider asks (the database judge's verdict
     *  planning), the plan wrapped with the canon columns the verdict statement composes. */
    public static SidePlan wrap(SqlQuery plan, TypedSpec root,
            com.legend.compiler.element.type.@Nullable ExprType declaredInfo,
            @Nullable CanonRider rider, PlanEnv env) {
        ExprType shapeInfo =
                declaredInfo != null ? declaredInfo
                        : ResultShape.valueInfo(root.info());
        ResultShape shape = declaredInfo != null
                ? ResultShape.COLLECTION
                : ResultShape.of(root);
        if (rider != null && shape == ResultShape.TABULAR) {
            var schema = Type.schemaView(shapeInfo.type());
            var gw = CanonicalRenderSql.wrapTdsCanon(plan, schema);
            if (gw.declineReason() != null) {
                rider.decline(gw.declineReason());
            } else {
                rider.tdsWrap(plan.outputs().size());
                plan = gw.plan();
            }
        } else if (rider != null) {
            var w = CanonicalRenderSql.wrapWithCanon(
                    plan, shapeInfo, rider.canonicalOrder(),
                    EqualityKeys
                            .resolve(env.ctx(), shapeInfo.type()),
                    true,
                    CanonicalRenderSql.nameValued(
                            shapeInfo.type(), env.ctx()::tracksClassifier),
                    rider.enumFrame());
            if (w.declineReason() != null) {
                rider.decline(w.declineReason());
            } else {
                rider.wrap(w.kinds(), w.many(), w.literalIndex());
                plan = w.plan();
            }
        }
        return new SidePlan(plan, shapeInfo, shape);
    }
}
