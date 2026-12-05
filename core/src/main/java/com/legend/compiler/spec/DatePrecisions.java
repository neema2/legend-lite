// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.compiler.element.TypedFunction;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCDecimal;
import com.legend.compiler.spec.typed.TypedCFloat;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.TypeInferenceException;
import com.legend.values.PureDateLiteral;

import java.util.List;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A date's written precision where the program fixes it (the datetime-precision spike, 2026-12-05): the type-checker's
 * one rule set, legend-pure's own function rules, the same in every edition (they are the functions' meaning, not an
 * audience's). A precision this states is the type {@link Type.PrecisionDate} ({@code subsecondDigits} after the
 * second, {@code 0} the second); one it cannot state stays the plain declared type -- unknown, never defaulted.
 *
 * <ul>
 *   <li>a literal: its own (a {@link TypedCDate}'s value carries it; a literal keeps its plain type, its value is the
 *       carrier);</li>
 *   <li>{@code date(y, m, d, h, mi, s)}: an Integer second the second; a written Float or Decimal second the digits
 *       written after its point (legend-pure's {@code NewDate}); a computed fractional second unknown;</li>
 *   <li>{@code adjust(d, n, unit)}: its input's, and a unit finer than the input holds is refused, as legend-pure
 *       refuses it ({@code AbstractDateWithSubsecond}, {@code DateWithSecond});</li>
 *   <li>{@code parseDate} of a written text: the digits written after its second;</li>
 *   <li>a selection ({@code max}, {@code min}, {@code greatest}, {@code least}, {@code if}): its candidates' common
 *       precision, where they agree; unknown where they differ (the database picks the winner).</li>
 * </ul>
 */
public final class DatePrecisions {
    private DatePrecisions() {
    }

    private static final String DATE_PKG = "meta::pure::functions::date::";

    /** The digits {@code spec}'s value is written at, where the program fixes them: a time-bearing literal at the
     *  second or finer, a node whose type states it; empty for anything else (unknown, or no second at all). */
    public static OptionalInt digits(TypedSpec spec) {
        if (spec instanceof TypedCDate d) {
            return switch (d.value()) {
                case PureDateLiteral.DateWithSecond s -> OptionalInt.of(0);
                case PureDateLiteral.DateWithSubsecond s -> s.subsecond().length() <= 9
                        ? OptionalInt.of(s.subsecond().length()) : OptionalInt.empty();
                default -> OptionalInt.empty();
            };
        }
        if (spec instanceof TypedCast up && !up.wire() && up.target() == Type.Primitive.DATE) {
            return digits(up.source());   // an upcast the author wrote: the date it was
        }
        return spec.info().type() instanceof Type.PrecisionDate p ? OptionalInt.of(p.subsecondDigits())
                : OptionalInt.empty();
    }

    /** {@code out}, the declared result of {@code chosen} over {@code args}, with the precision legend-pure's rule for
     *  the function fixes, where it fixes one; {@code out} itself otherwise. */
    static ExprType refine(TypedFunction chosen, List<TypedSpec> args, ExprType out) {
        Type base = Type.withoutDatePrecision(out.type());
        if (base != Type.Primitive.DATE && base != Type.Primitive.DATE_TIME) {
            return out;
        }
        OptionalInt d = switch (chosen.qualifiedName()) {
            case DATE_PKG + "adjust", "meta::legend::lite::adjustTemporal" -> adjusted(args);
            case DATE_PKG + "date" -> constructed(args);
            case "meta::pure::functions::string::parseDate" -> args.size() == 1 ? parsed(args.get(0))
                    : OptionalInt.empty();
            case DATE_PKG + "max", DATE_PKG + "min", "meta::pure::functions::collection::greatest",
                    "meta::pure::functions::collection::least", "meta::pure::functions::collection::max",
                    "meta::pure::functions::collection::min" -> common(candidates(args));
            default -> OptionalInt.empty();
        };
        return d.isPresent() ? new ExprType(new Type.PrecisionDate((Type.Primitive) base, d.getAsInt()),
                out.multiplicity()) : out;
    }

    /** {@code joined}, the join of a selection's branches, with their common precision where they agree. */
    static Type selected(Type joined, List<TypedSpec> branches) {
        Type base = Type.withoutDatePrecision(joined);
        if (base != Type.Primitive.DATE && base != Type.Primitive.DATE_TIME) {
            return joined;
        }
        OptionalInt d = common(branches);
        return d.isPresent() ? new Type.PrecisionDate((Type.Primitive) base, d.getAsInt()) : base;
    }

    private static List<TypedSpec> candidates(List<TypedSpec> args) {
        return args.size() == 1 && args.get(0) instanceof TypedCollection c ? c.elements() : args;
    }

    private static OptionalInt common(List<TypedSpec> candidates) {
        if (candidates.isEmpty()) {
            return OptionalInt.empty();
        }
        OptionalInt first = digits(candidates.get(0));
        if (first.isEmpty()) {
            return first;
        }
        for (TypedSpec c : candidates.subList(1, candidates.size())) {
            if (!digits(c).equals(first)) {
                return OptionalInt.empty();
            }
        }
        return first;
    }

    /** adjust keeps its input's precision; a unit finer than the input holds is refused, as legend-pure refuses it. */
    private static OptionalInt adjusted(List<TypedSpec> args) {
        OptionalInt in = digits(args.get(0));
        // legend-pure adjusts by a zero amount to the date itself (AdjustDate.adjustDate), so only a written non-zero
        // amount is refused here; a computed one is legend-pure's run-time refusal, not stated
        if (in.isPresent() && args.size() == 3 && args.get(1) instanceof TypedCInteger amount
                && amount.value().longValue() != 0 && args.get(2) instanceof TypedEnumValue unit) {
            int needs = switch (unit.value()) {
                case "MILLISECONDS" -> 3;
                case "MICROSECONDS" -> 6;
                case "NANOSECONDS" -> 9;
                default -> 0;
            };
            if (needs > in.getAsInt()) {
                throw new TypeInferenceException("Cannot add " + unit.value().toLowerCase(java.util.Locale.ROOT)
                        + " to a date that does not have " + unit.value().toLowerCase(java.util.Locale.ROOT)
                        + " (adjust keeps its input's precision: " + in.getAsInt() + " subsecond digits)");
            }
        }
        return in;
    }

    /** date(y, m, d, h, mi, s): an Integer second the second; a written fractional second its written digits. */
    private static OptionalInt constructed(List<TypedSpec> args) {
        if (args.size() != 6) {
            return OptionalInt.empty();
        }
        TypedSpec s = args.get(5);
        Type t = s.info().type();
        if (t == Type.Primitive.INTEGER) {
            return OptionalInt.of(0);
        }
        String text = switch (s) {
            case TypedCFloat f -> f.exact() != null ? f.exact().toPlainString() : Double.toString(f.value());
            case TypedCDecimal d -> d.value().toPlainString();
            case TypedCInteger i -> null;
            default -> null;
        };
        if (text == null) {
            return OptionalInt.empty();
        }
        int dot = text.indexOf('.');
        int n = dot < 0 ? 0 : text.length() - dot - 1;
        return n <= 9 && text.chars().noneMatch(c -> c == 'E' || c == 'e') ? OptionalInt.of(n) : OptionalInt.empty();
    }

    private static final Pattern WRITTEN = Pattern.compile(
            "^\\s*[+-]?\\d+-\\d{1,2}-\\d{1,2}[T ]\\d{1,2}:\\d{1,2}:\\d{1,2}(?:\\.(\\d+))?.*$");

    /** parseDate of a written text: the digits written after its second; a text with no second, or no written
     *  text, unknown. */
    private static OptionalInt parsed(TypedSpec arg) {
        if (!(arg instanceof TypedCString s)) {
            return OptionalInt.empty();
        }
        Matcher m = WRITTEN.matcher(s.value());
        if (!m.matches()) {
            return OptionalInt.empty();
        }
        int n = m.group(1) == null ? 0 : m.group(1).length();
        return n <= 9 ? OptionalInt.of(n) : OptionalInt.empty();
    }
}
