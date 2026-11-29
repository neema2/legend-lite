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
        return t == Type.Primitive.DATE || t == Type.Primitive.STRICT_DATE || t == Type.Primitive.DATE_TIME;
    }

    /** A type its author declared open -- any number, any date, anything: its values are compared by the types
     *  they hold when the query runs. */
    public static boolean declaredOpen(Type t) {
        return t == Type.Primitive.NUMBER || t == Type.Primitive.DATE || PlatformTypes.isAny(t);
    }
}
