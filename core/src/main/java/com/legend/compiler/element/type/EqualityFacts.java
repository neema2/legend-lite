// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.element.type;

/**
 * THE EQUALITY RULE'S FACTS ABOUT TYPES, STATED ONCE (the one-equality plan's phase 3, 2026-11-29; the rule is
 * {@code AGENTS.md}'s "The equality rule"). The type-checker, the planner, the lowering and the test checker ask
 * these questions here; none keeps a statement of its own. A fact holds no SQL: what a comparison writes is the
 * equality classes' ({@code lowering/Eq*.java}).
 */
public final class EqualityFacts {
    private EqualityFacts() {
    }

    /** An exact number: an Integer, or a Decimal at any scale. The two are ONE family, equal by their value (the
     *  user's ruling of 2026-11-27); a Float is another, and never equals either. */
    public static boolean exactNumber(Type t) {
        return t == Type.Primitive.INTEGER || t == Type.Primitive.DECIMAL || t instanceof Type.PrecisionDecimal;
    }

    /** A number type's place among equal values: an exact number (0) before a Float (1); -1 for a type that is no
     *  number. Two equal exact numbers share a place and keep the order they were written in. */
    public static int numberPlace(Type t) {
        return exactNumber(t) ? 0 : t == Type.Primitive.FLOAT ? 1 : -1;
    }

    /** A date of any kind: a day, a date-time, or the abstract Date (a year, a year-month, a date built to the
     *  hour). A day and a date-time are two types; a date typed the abstract Date is read by its written precision. */
    public static boolean aDate(Type t) {
        t = Type.withoutDatePrecision(t);
        return t == Type.Primitive.DATE || t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME;
    }

    /** A type its author declared open -- any number, any date, anything: its values are compared by the types
     *  they hold when the query runs. */
    public static boolean declaredOpen(Type t) {
        t = Type.withoutDatePrecision(t);
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE || PlatformTypes.isAny(t);
    }

    /** Whether values of {@code t} have an identity apart from their value, which {@code is} compares: an instance of a
     *  class (two written apart are never the same), an enumeration's value and a model element. A primitive has none
     *  (legend-pure's compiled {@code is} compares two boxed Java values, which for a number is unreliable), so
     *  {@code is} of one is refused where it is compiled, naming {@code ==} and {@code eq} (the user's ruling of
     *  2026-12-03, "Okay agree with all"). A type known only when the query runs ({@code Any}) passes. */
    public static boolean hasIdentity(Type t) {
        t = Type.withoutDatePrecision(t);
        return !(t instanceof Type.Primitive) && !(t instanceof Type.PrecisionDecimal);
    }

    /** Whether a cast from {@code from} to the abstract {@code to} can never fail: an upcast (any value to Any, a
     *  number to Number, a date to Date), or a source typed only when the query runs (Any), which lite's cast reads
     *  as it is. Only such a cast is read through to the value it was written over ({@code 1->cast(@Number)} is the
     *  Integer). A cast that CAN fail (a day to Number) is no upcast: it keeps its raise and is never read through --
     *  by the type-checker either, which until 2026-11-29 read through any cast to an abstract type and answered
     *  {@code 1 == %2020-01-01->cast(@Number)} false where the cast raises. */
    public static boolean castNeverFails(Type from, Type to) {
        from = Type.withoutDatePrecision(from);
        to = Type.withoutDatePrecision(to);
        if (to instanceof Type.ClassType c && PlatformTypes.isAny(c)
                || from instanceof Type.ClassType f && PlatformTypes.isAny(f)) {
            return to instanceof Type.ClassType || to == Type.Primitive.NUMBER || to == Type.Primitive.DATE;
        }
        return to == Type.Primitive.NUMBER && (from instanceof Type.PrecisionDecimal
                        || from instanceof Type.Primitive p && p.isNumeric())
                || to == Type.Primitive.DATE && (from == Type.Primitive.DATE || from == Type.Primitive.STRICT_DATE
                        || from == Type.Primitive.DATE_TIME);
    }
}
