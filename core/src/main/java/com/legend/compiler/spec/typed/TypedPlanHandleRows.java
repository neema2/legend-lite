// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A PLAN HANDLE THE STEP AFTER INLINING ANSWERED, ITS ROWS AS DATA (spike B of the one-seam program, 2026-12-03): the
 * {@code executionPlan(...)} call the step met in a statement, with the rows of its plan's nodes (the system store's
 * tables, table to rows; {@code plan.PlanRows}). The step RETURNS it in the call's place; the planner registers the rows
 * under the handle's scope and puts the call back ({@code planner.StepAfterInlining}), so the node lives only between
 * the step and the planner's one point after inlining: nothing below the planner sees one, and nothing lowers it.
 */
public record TypedPlanHandleRows(TypedNativeCall handle, Map<String, List<List<String>>> rows) implements TypedSpec {

    public TypedPlanHandleRows {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(rows, "rows");
    }

    @Override
    public ExprType info() {
        return handle.info();
    }

    @Override
    public List<TypedSpec> children() {
        return List.of();
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 0, "TypedPlanHandleRows");
        return this;
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedPlanHandleRows((TypedNativeCall) handle.withInfo(info), rows);
    }
}
