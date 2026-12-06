package com.legend.compiler.element.type;

import java.util.Objects;

/**
 * An expression type: a {@link Type} paired with its {@link Multiplicity}
 * (engine {@code ExpressionType}). It is the carrier on every typed node's
 * {@code info()} (the HIR), and the form of a native call's argument and result
 * types in the {@link InferenceKernel}.
 *
 * <p>{@code statedDigits}: a FACT beside the type, never part of it -- the subsecond digits the type-checker states
 * for a date-time value where legend-pure's rules fix them from what the program writes ({@code 0} the second;
 * {@link #UNKNOWN_DIGITS} where nothing states them: unknown, never defaulted). Written by the type-checker on every
 * {@code DateTime} or {@code Date} node once a body is inlined ({@code compiler.spec.DatePrecisions}); null on such a
 * node after that is a fact LOST by a node rebuilt without it, which the planner and the lowering refuse by name, never
 * trim ({@code compiler.spec.typed.WrittenDigits}) (the datetime-precision spike's round 3, 2026-12-05).
 * <p>Why it is outside {@link #equals}: two types are the same type whatever their digits -- a type comparison, a
 * type-variable binding or an overload's match must never see them (inside the type they leaked through all three: the
 * spike's first audit, M1 and M2).
 */
public record ExprType(Type type, Multiplicity multiplicity, @com.legend.base.Nullable Integer statedDigits) {
    /** A date-time node's fact where the program fixes no precision: unknown, written, not absent. */
    public static final int UNKNOWN_DIGITS = -1;

    public ExprType {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(multiplicity, "multiplicity");
        if (statedDigits != null && (statedDigits < UNKNOWN_DIGITS || statedDigits > 9)) {
            throw new IllegalArgumentException("a date-time's stated subsecond digits are 0 to 9: " + statedDigits);
        }
    }

    /** A type and a multiplicity, no digits stated. */
    public ExprType(Type type, Multiplicity multiplicity) {
        this(type, multiplicity, null);
    }

    /** A value read from a store -- a column, a mapped property, a primary or subtype key: its type and multiplicity,
     *  and for a {@code Date} or {@code DateTime} its digits UNKNOWN, a fact the resolver writes where it builds the
     *  read (the round-3 audit's S1, 2026-12-05). */
    public static ExprType stored(Type type, Multiplicity multiplicity) {
        return new ExprType(type, multiplicity,
                type == Type.Primitive.DATE_TIME || type == Type.Primitive.DATE ? UNKNOWN_DIGITS : null);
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
