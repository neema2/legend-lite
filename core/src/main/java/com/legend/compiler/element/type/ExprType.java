package com.legend.compiler.element.type;

import java.util.Objects;

/**
 * An expression type: a {@link Type} paired with its {@link Multiplicity}
 * (engine {@code ExpressionType}). It is the carrier on every typed node's
 * {@code info()} (the HIR), and the form of a native call's argument and result
 * types in the {@link InferenceKernel}.
 *
 * <p>{@code statedDigits}: a FACT beside the type, never part of it -- the subsecond digits the type-checker states
 * for a date-time value where legend-pure's rules fix them from what the program writes ({@code 0} the second; null
 * where nothing states them: unknown, never defaulted). Written by the type-checker
 * ({@code compiler.spec.DatePrecisions}), read by the planner and the lowering (the datetime-precision spike's round
 * 3, 2026-12-05). It takes no part in this record's equality, hash or text: two expressions of one type and one
 * multiplicity are one type whatever their digits (inside the type it leaked through type equality and type-variable
 * binding: the spike's first audit, M1 and M2).
 */
public record ExprType(Type type, Multiplicity multiplicity, @com.legend.base.Nullable Integer statedDigits) {
    public ExprType {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(multiplicity, "multiplicity");
        if (statedDigits != null && (statedDigits < 0 || statedDigits > 9)) {
            throw new IllegalArgumentException("a date-time's stated subsecond digits are 0 to 9: " + statedDigits);
        }
    }

    /** A type and a multiplicity, no digits stated. */
    public ExprType(Type type, Multiplicity multiplicity) {
        this(type, multiplicity, null);
    }

    /** The common case: {@code type[1]}. */
    public static ExprType one(Type type) {
        return new ExprType(type, Multiplicity.Bounded.ONE);
    }

    /** This expression type with {@code digits} stated (null: none). */
    public ExprType withStatedDigits(@com.legend.base.Nullable Integer digits) {
        return Objects.equals(digits, statedDigits) ? this : new ExprType(type, multiplicity, digits);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ExprType e && type.equals(e.type) && multiplicity.equals(e.multiplicity);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, multiplicity);
    }

    @Override
    public String toString() {
        return "ExprType[type=" + type + ", multiplicity=" + multiplicity + "]";
    }
}
