// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.type.EqualityFacts;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedSpec;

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
        Type lt = l.info().type();
        Type rt = r.info().type();
        return EqualityFacts.exactNumber(lt) && EqualityFacts.exactNumber(rt)
                && (lt == Type.Primitive.INTEGER) != (rt == Type.Primitive.INTEGER)
                && !readsAsDecimal(lt == Type.Primitive.INTEGER ? l : r, lt == Type.Primitive.INTEGER ? r : l);
    }

    /** Whether {@code whole}, the Integer side, is a literal written against {@code decimal}, a Decimal value that is
     *  no literal itself: the literal rule reads it as a Decimal there. A list of Decimal literals written where it
     *  stands is literals too ({@code 1->in([1D, 2D])}: a membership's list, the placement-pass build's option 2,
     *  2026-12-07; {@code eq}'s sides are single values, so its reading is as it was). */
    private static boolean readsAsDecimal(TypedSpec whole, TypedSpec decimal) {
        return whole instanceof com.legend.compiler.spec.typed.TypedCInteger && !written(decimal);
    }

    private static boolean written(TypedSpec decimal) {
        return decimal instanceof com.legend.compiler.spec.typed.TypedCDecimal
                || decimal instanceof com.legend.compiler.spec.typed.TypedCollection c && !c.elements().isEmpty()
                && c.elements().stream().allMatch(e -> e instanceof com.legend.compiler.spec.typed.TypedCDecimal);
    }
}
