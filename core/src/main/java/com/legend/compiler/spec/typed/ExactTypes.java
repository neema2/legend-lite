// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.EqualityFacts;
import com.legend.compiler.element.type.Type;

/**
 * TWO EXACT NUMBERS AS {@code eq} READS THEM, stated once for the type-checker's side and the lowering (the
 * placement-pass build's option 2, 2026-12-07: moved from {@code lowering.EqSame.ofTwoExactTypes} and {@code
 * lowering.EqForm.held}, so the placement pass asks lite's own question of a door's {@code eq} outside a store query).
 */
public final class ExactTypes {

    private ExactTypes() {
    }

    /** {@code side} as what it IS under an upcast its author wrote: a widening cast that never fails ({@code
     *  1->cast(@Number)}) is the value it was. Moved here from {@code lowering.EqForm.held} (the placement-pass build's
     *  option 2, 2026-12-07), so the placement pass and the lowering read one statement of it. */
    public static TypedSpec upcastHeld(TypedSpec side) {
        return side instanceof com.legend.compiler.spec.typed.TypedCast up && !up.wire()
                && EqualityFacts.castNeverFails(up.source().info().type(), up.target()) ? upcastHeld(up.source()) : side;
    }

    /** {@code eq}'s one never-equal question beyond {@link #neverEqual}: whether the two sides are an Integer and a
     *  Decimal as {@code eq} reads them -- two types, never {@code eq} (lite's {@code eq} is the same type and the same
     *  value, S436; the user's ruling of 2026-11-29 on {@code eq(1, 1D)}). A whole-number literal written against a
     *  Decimal VALUE still reads as a Decimal (the literal rule: {@code eq($x.salary, 50000)}). The one statement of it:
     *  lite's {@code eq} lowering ({@code lowering.EqSame.eq}), a test's {@code assertEq}, and the placement pass for a
     *  door's {@code eq} outside a store query (moved here from {@code lowering.EqSame.ofTwoExactTypes}, the
     *  placement-pass build's option 2, 2026-12-07). */
    public static boolean ofTwoExactTypes(TypedSpec left, TypedSpec right) {
        TypedSpec l = upcastHeld(left);
        TypedSpec r = upcastHeld(right);
        boolean wholeLeft = l.info().type() == Type.Primitive.INTEGER;
        return ofTwoExactTypesHeld(left, right) && !readsAsDecimal(wholeLeft ? l : r, wholeLeft ? r : l);
    }

    /** Whether the two sides' values HOLD an Integer and a Decimal, with no literal read as the other side's type: the
     *  question a door's {@code eq}, membership and index ask outside any store query, where legend-engine's own Java
     *  runs them and a literal is the Integer it is ({@code 1->in([1D, 2D]->filter(...))} as {@code 1->in([1D, 2D])};
     *  landing train 1's audit, B1, 2026-12-07). */
    public static boolean ofTwoExactTypesHeld(TypedSpec left, TypedSpec right) {
        Type lt = upcastHeld(left).info().type();
        Type rt = upcastHeld(right).info().type();
        return EqualityFacts.exactNumber(lt) && EqualityFacts.exactNumber(rt)
                && (lt == Type.Primitive.INTEGER) != (rt == Type.Primitive.INTEGER);
    }

    /** Whether {@code whole}, the Integer side, is a literal written against {@code decimal}, a Decimal value that is
     *  no literal itself: the literal rule reads it as a Decimal there. */
    private static boolean readsAsDecimal(TypedSpec whole, TypedSpec decimal) {
        return whole instanceof com.legend.compiler.spec.typed.TypedCInteger
                && !(decimal instanceof com.legend.compiler.spec.typed.TypedCDecimal);
    }
}
