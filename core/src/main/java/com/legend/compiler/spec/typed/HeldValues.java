// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.builtin.Comparisons;
import com.legend.builtin.Pure;
import com.legend.compiler.element.type.Type;
import com.legend.model.FunctionId;

/**
 * WHAT A TYPED EXPRESSION'S VALUES ARE VALUES OF (step 6B, slice 5; here since 2026-11-28 so the type-checker and
 * the lowering read ONE list: the lowering consumes typed HIR and nothing of the type-checker's own -- invariant 6h).
 */
public final class HeldValues {

    private HeldValues() {
    }

    /** The natives that answer values of the list they are given and no other: a part of it, or all of it in
     *  another order. */
    private static final java.util.Set<FunctionId> KEEPS_ITS_VALUES = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(FunctionId.all(
                    Pure.AT_COLLECTION_SORT, Pure.AT_LEGEND_LITE_SORT_KEEPING_TIES, // (P5, 2026-12-02)
                    Pure.AT_COLLECTION_REVERSE, Pure.AT_COLLECTION_TAIL,
                    Pure.AT_COLLECTION_INIT, Pure.AT_COLLECTION_DISTINCT, Comparisons.REMOVE_DUPLICATES)));

    /** The natives that answer one value of the list they are given, as it is. */
    private static final java.util.Set<FunctionId> ONE_OF_A_LIST = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(FunctionId.all(
                    Pure.AT_MULTIPLICITY_TO_ONE, Pure.AT_COLLECTION_FIRST, Pure.AT_COLLECTION_LAST,
                    Pure.AT_COLLECTION_AT, Pure.AT_COLLECTION_HEAD)));

    /** The Number-declared natives that COMPUTE a number (the reference's {@code
     *  NumericUtilities.toPureNumberValueExpression} with its Decimal flag): their result's kind is the JOIN of their
     *  operands' kinds. The ONE list: the type-checker refines a call's type by it ({@code compiler.spec.NumberKinds})
     *  and the lowering reads by it the kind a value typed Number holds ({@link #joinedKind}). */
    public static final java.util.Set<String> ARITHMETIC = java.util.Set.of(
            "meta::pure::functions::math::plus", "meta::pure::functions::math::minus",
            "meta::pure::functions::math::times", "meta::pure::functions::math::rem",
            "meta::pure::functions::math::abs", "meta::pure::functions::math::sum");

    /** The operands of {@code spec} where it is such arithmetic -- a written list argument's elements one by one
     *  ({@code plus([1, 2.5])}) -- or null. */
    public static @com.legend.base.Nullable java.util.List<TypedSpec> arithmeticOperands(TypedSpec spec) {
        if (!(spec instanceof TypedNativeCall c) || c.args().isEmpty() || !c.callee().isNative()
                || !ARITHMETIC.contains(c.callee().qualifiedName())) {
            return null;
        }
        java.util.List<TypedSpec> out = new java.util.ArrayList<>();
        for (TypedSpec a : c.args()) {
            out.addAll(a instanceof TypedCollection tc ? tc.elements() : java.util.List.of(a));
        }
        return out;
    }

    /** The kind a value holds where the query's text names it, or null: the reader {@link #joinedKind} is handed. */
    @FunctionalInterface
    public interface KindOf {
        @com.legend.base.Nullable String of(TypedSpec spec);
    }

    /** The type a value holds, or null where none is known: the reader {@link #joinedType} is handed. */
    @FunctionalInterface
    public interface TypeOf {
        @com.legend.base.Nullable Type of(TypedSpec spec);
    }

    /**
     * THE KIND ARITHMETIC TYPED Number HOLDS, where {@code kindOf} names each operand's: a Decimal if any operand is
     * one, else a Float if any is one, else an Integer (Pure's join, as {@link #ARITHMETIC} says); null where
     * {@code spec} is no such call or an operand's kind is unnamed. Read where the type-checker left the type Number
     * (an operand written {@code ->cast(@Number)}): before it, {@code abs((1.5)->cast(@Number) - (2.5)->cast(@Number))
     * <= 1->cast(@Number)} held no known type and was the database's {@code <=}, true, beside
     * {@code abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)}, a Float against an Integer, false (the inconsistency
     * recorded 2026-11-29; the user, 2026-12-03: "Find cause, if not crazy expensive fix it"). The type-checker reads it
     * for the types a comparison's sides hold ({@link #joinedType}), the lowering for the kind a value holds.
     */
    public static @com.legend.base.Nullable String joinedKind(TypedSpec spec, KindOf kindOf) {
        Type t = joinedType(spec, o -> {
            String k = kindOf.of(o);
            return k == null ? null : switch (k) {
                case "Integer" -> Type.Primitive.INTEGER;
                case "Float" -> Type.Primitive.FLOAT;
                case "Decimal" -> Type.Primitive.DECIMAL;
                default -> null;
            };
        });
        return t == null ? null : t == Type.Primitive.INTEGER ? "Integer" : t == Type.Primitive.FLOAT ? "Float"
                : "Decimal";
    }

    /** {@link #joinedKind} over types: {@code Integer}, {@code Float} or {@code Decimal} (a Decimal of any precision
     *  read as {@code Decimal}), or null. */
    public static @com.legend.base.Nullable Type joinedType(TypedSpec spec, TypeOf typeOf) {
        java.util.List<TypedSpec> operands = arithmeticOperands(spec);
        if (operands == null) {
            return null;
        }
        boolean anyFloat = false;
        boolean anyDecimal = false;
        for (TypedSpec o : operands) {
            Type k = typeOf.of(o);
            boolean decimal = k == Type.Primitive.DECIMAL || k instanceof Type.PrecisionDecimal;
            if (!decimal && k != Type.Primitive.FLOAT && k != Type.Primitive.INTEGER) {
                return null;
            }
            anyFloat |= k == Type.Primitive.FLOAT;
            anyDecimal |= decimal;
        }
        return anyDecimal ? Type.Primitive.DECIMAL : anyFloat ? Type.Primitive.FLOAT : Type.Primitive.INTEGER;
    }

    /**
     * WHAT {@code side}'S VALUES ARE VALUES OF, where it only keeps, reorders or picks among the values it is given:
     * a {@code filter}'s source; the list a {@code sort}, a {@code reverse}, a {@code take}, a {@code drop}, a
     * {@code slice}, a {@code tail}, an {@code init} or a deduplication is given; the list {@code toOne},
     * {@code first}, {@code last}, {@code at} or {@code head} answers one value of. Null for anything else. The ONE
     * list of what a held type is read through: the type-checker reads it for the types a comparison's sides hold
     * ({@code compiler.spec.EqualityClasses.heldCrossing}), and the lowering for the kind a value typed at run time holds
     * ({@code lowering.MixedEncoding.kindThroughUpcasts}).
     */
    public static @com.legend.base.Nullable TypedSpec valuesOf(TypedSpec side) {
        // (the type-checker gives some of these their own node, a list's as a table's: take and limit, drop, slice
        // and sortBy never reach here as a call -- the review of slice 5, finding 2: read by their function ids
        // alone, [1, 2]->cast(@Number)->take(1)->contains(1.0) was still the database's membership. A list's sort
        // and its deduplications are calls; a table's are the nodes, which no side of these types is)
        return switch (side) {
            case TypedFilter o -> o.source();
            case TypedSort o -> o.source();
            case TypedSortBy o -> o.source();
            case TypedDistinct o -> o.source();
            case TypedLimit o -> o.source();
            case TypedDrop o -> o.source();
            case TypedSlice o -> o.source();
            case TypedNativeCall read when !read.args().isEmpty()
                    && (KEEPS_ITS_VALUES.contains(read.callee().id()) || ONE_OF_A_LIST.contains(com.legend.builtin.WrittenAs.id(read.callee().id())))
                    -> read.args().get(0);
            default -> null;
        };
    }
}
