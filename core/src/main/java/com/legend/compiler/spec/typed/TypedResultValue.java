// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;
import java.util.Objects;

/**
 * PURE'S WHOLE RESULT of an {@code execute(...)} that a program answers (piece 2(b), the user's decision 2 of
 * 2026-12-06, "Yes whole result"): a program whose last statement is a bare {@code execute(...)} answers its
 * {@code Result} -- the rows of its query ({@code values}) and its activities -- the same on every road. The query's
 * rows are {@code values}, a relation (the execute's frame, its chain); its one activity is the SQL lite runs for that
 * query ({@code activitySql}, lite's own text, as the system metamodel's activity rows record it: S310, never a
 * promise of upstream's text) and its comment, the execution-trace stamp the statement that answers binds
 * ({@code stamp}, a plan parameter). No timing: an answer is repeatable (register row S-NEW). Made by the planner after
 * inlining, where the program's last statement is such an execute; lowered by the database into one JSON object, the
 * answer's one cell ({@code lowering.JsonEmission}); a writer that cannot hold an object holding a table refuses it by
 * name ({@code result.WholeResults}).
 *
 * @param values      the execute's query, its rows the Result's values (a relation)
 * @param activitySql the SQL lite runs for the query, its activity's
 * @param stamp       the plan parameter the activity's comment is (the answering statement's trace stamp)
 * @param info        the execute's own type: {@code Result<...>[1]}
 */
public record TypedResultValue(TypedSpec values, String activitySql, String stamp, ExprType info)
        implements TypedSpec {

    public TypedResultValue {
        Objects.requireNonNull(values, "values");
        Objects.requireNonNull(activitySql, "activitySql");
        Objects.requireNonNull(stamp, "stamp");
        Objects.requireNonNull(info, "info");
    }

    @Override
    public List<TypedSpec> children() {
        return List.of(values);
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 1, "TypedResultValue");
        return new TypedResultValue(kids.get(0), activitySql, stamp, info);
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedResultValue(values, activitySql, stamp, info);
    }
}
