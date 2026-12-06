// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;

import java.util.OptionalInt;

/**
 * THE ONE READ OF A DATE-TIME'S PRECISION FACT (the date-precision spike, 2026-12-05; register S118): the planner's
 * ({@code plan.PlanColumns}) and the lowering's ({@code lowering.MixedEncoding}), beside the typed nodes the fact sits
 * on (invariant 6h admits this package to the lowering). The type-checker writes the fact on every {@code Date} and
 * {@code DateTime} node when a body is inlined ({@code compiler.spec.DatePrecisions}), and the resolver where it builds
 * a store's read ({@code ExprType.stored}); a node of those types with none was rebuilt without it, and is refused by
 * name -- never trimmed, never answered at another precision.
 */
public final class WrittenDigits {

    private WrittenDigits() {
    }

    /** {@code spec}'s stated digits as the type-checker wrote them: empty where unknown or not a date-time; a lost fact
     *  refused by name. */
    public static OptionalInt of(TypedSpec spec) {
        ExprType info = spec.info();
        Integer d = info.statedDigits();
        Type type = info.type();
        if (d == null && (type == Type.Primitive.DATE_TIME || type == Type.Primitive.DATE)) {
            throw new com.legend.error.TypeInferenceException("a " + type + " value reached the plan without the"
                    + " precision fact the type-checker writes (compiler.spec.DatePrecisions): a node rebuilt after"
                    + " inlining dropped it (" + spec.getClass().getSimpleName()
                    + (spec instanceof TypedNativeCall call ? " " + call.callee().id() : "") + ") -- refused, never trimmed");
        }
        return d == null || d == ExprType.UNKNOWN_DIGITS ? OptionalInt.empty() : OptionalInt.of(d);
    }
}
