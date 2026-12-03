// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.model.FunctionId;

import java.util.List;

/**
 * AN ACTIVITY'S COMMENT IN ITS CODE'S EDITION (C05 of the one-edition census, L7, 2026-12-03; the user, the same day:
 * "7 okay", to "an edition row that writes it in SQL"): an execution's activity records the execution's id as its
 * comment; legend-engine's comment is that id in its words ({@code -- "executionTraceID" : "<id>"}, its executor's,
 * RelationalExecutor.java:332), which its tests match. Where the code that reads the comment is in an edition with
 * words ({@link EditionRules#traceWords}), the type-checker writes the read as the words joined around it: an ordinary
 * string join, which the database computes. Nothing after the type-checker knows the words (until then the plan
 * style's trace cell, which the lowering wrote around every stamped cell). The SQL a statement sends is not touched:
 * S304 (no per-run comment in the SQL) holds.
 */
public final class TraceComments {

    private TraceComments() {
    }

    /** The activity class whose comment an execution's id is. */
    static final String ACTIVITY = "meta::relational::mapping::RelationalActivity";

    /** Whether a read of {@code property} on {@code receiver} is an activity's comment (its words are the edition's,
     *  {@link EditionRules#traceWords}). */
    public static boolean isComment(Type receiver, String property) {
        return receiver instanceof Type.ClassType ct && ct.fqn().equals(ACTIVITY) && property.equals("comment");
    }

    /** {@code read}, one activity's comment, with {@code words} joined around it: {@code before + read + after}. */
    public static TypedSpec around(TypedSpec read, EditionRows.TraceWords words, ModelContext ctx) {
        FunctionId plus = FunctionId.of(com.legend.builtin.Pure.STRING_PLUS__STRING_MANY);
        List<TypedFunction> fn = ctx.findFunctionById(plus.qualified());
        if (fn.size() != 1) {
            throw new IllegalStateException("the platform declares " + plus + " " + fn.size() + " times");
        }
        ExprType one = new ExprType(Type.Primitive.STRING, Multiplicity.Bounded.ONE);
        Multiplicity m = read.info().multiplicity();
        if (!(m instanceof Multiplicity.Bounded b)) {
            throw new IllegalStateException("an activity's comment has a bounded multiplicity: " + m);
        }
        ExprType parts = new ExprType(Type.Primitive.STRING,
                new Multiplicity.Bounded(b.lower() + 2, b.upper() == null ? null : b.upper() + 2));
        return new TypedNativeCall(fn.get(0), List.of(new TypedCollection(List.of(
                new TypedCString(words.before(), one), read, new TypedCString(words.after(), one)), parts)), one);
    }
}
