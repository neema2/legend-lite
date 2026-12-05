// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.Pure;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.HeldValues;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCDecimal;
import com.legend.compiler.spec.typed.TypedCFloat;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCast;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedConcatenate;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedIf;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.values.PureDateLiteral;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A DATE-TIME'S WRITTEN PRECISION WHERE THE PROGRAM FIXES IT: a fact the type-checker states beside the type, never in
 * it (the datetime-precision spike's round 2, 2026-12-05: the precision inside the type, {@code Type.PrecisionDate},
 * leaked through type equality, type-variable binding and every {@code == DATE_TIME} written before it -- the
 * audit's M1 to M4). The type stays the declared one; this states, from the typed tree, the digits after the second
 * ({@code 0}: the second) where legend-pure's own rules fix them, and nothing otherwise -- unknown, never defaulted.
 * The same in every edition: the rules are the functions' meaning, not an audience's.
 *
 * <ul>
 *   <li>a literal at the second or finer: its written digits (an hour's or a minute's states none: no digit count);</li>
 *   <li>{@code date(y, m, d, h, mi, s)}: an Integer second the second; a written Float or Decimal second the digits
 *       after its point (legend-pure's {@code NewDate}, compiled {@code CoreHelper.newDate}); a computed one unknown;</li>
 *   <li>{@code adjust(d, n, unit)}: its input's ({@code AbstractDateWithSubsecond}, {@code DateWithSecond}); a written
 *       unit finer than the input holds, by a non-zero amount, unknown (legend-pure refuses it when it runs,
 *       legend-engine computes it in SQL inside a store query: the user's to rule);</li>
 *   <li>{@code parseDate} of a written text: the digits written after its second;</li>
 *   <li>what passes its values on ({@link HeldValues#valuesOf}: a filter, a sort, toOne, first, at, ...), a cast:
 *       the values' own;</li>
 *   <li>what chooses among or joins several values ({@code if}, a written list, {@code concatenate}, {@code add},
 *       {@code max}, {@code min}, {@code greatest}, {@code least}): their common digits where they agree, unknown where
 *       they differ (the database picks the winner; the audit's M1).</li>
 * </ul>
 * The planner writes it into a value root's column as data ({@code ExecutionPlan.DateDigits}); the lowering reads it
 * for a mixed selection's slot kind. Nothing reads it to decide a type.
 */
public final class DatePrecisions {
    private DatePrecisions() {
    }

    /** The digits {@code spec}'s date-time values are written at, where the program fixes them; empty for anything
     *  else (unknown, or no time of day). */
    public static OptionalInt digits(TypedSpec spec) {
        return switch (spec) {
            case TypedCDate d -> switch (d.value()) {
                case PureDateLiteral.DateWithSecond s -> OptionalInt.of(0);
                case PureDateLiteral.DateWithSubsecond s -> s.subsecond().length() <= 9
                        ? OptionalInt.of(s.subsecond().length()) : OptionalInt.empty();
                default -> OptionalInt.empty();
            };
            case TypedCast c when !c.wire() -> digits(c.source());
            case TypedIf i -> common(i.elseBranch().isPresent() ? List.of(i.thenBranch(), i.elseBranch().get())
                    : List.of(i.thenBranch()));
            case TypedCollection c -> common(c.elements());
            case TypedConcatenate c -> common(List.of(c.left(), c.right()));
            case TypedNativeCall n -> called(n);
            default -> {
                TypedSpec source = HeldValues.valuesOf(spec);
                yield source != null ? digits(source) : OptionalInt.empty();
            }
        };
    }

    /** The type a mixed selection's kind reads {@code spec} as: a value the type-checker states digits for is a
     *  date-time (it holds a second), whatever the abstract type its function declares ({@code adjust} declares
     *  {@code Date}; legend-pure's answers the input's class); any other value its own type. The type-checker's
     *  statement, read by the lowering (the audit's S3: the lowering decided it until then, {@code heldKind}). */
    public static Type statedType(TypedSpec spec) {
        Type t = spec.info().type();
        return t == Type.Primitive.DATE && digits(spec).isPresent() ? Type.Primitive.DATE_TIME : t;
    }

    private static OptionalInt called(TypedNativeCall n) {
        com.legend.model.FunctionId id = n.callee().id();
        List<TypedSpec> args = n.args();
        if (Pure.AT_DATE_ADJUST.contains(id) || Pure.AT_LEGEND_LITE_ADJUST_TEMPORAL.contains(id)) {
            return adjusted(args);
        }
        if (Pure.AT_DATE_DATE.contains(id)) {
            return constructed(args);
        }
        if (Pure.AT_STRING_PARSE_DATE.contains(id)) {
            return args.size() == 1 ? parsed(args.get(0)) : OptionalInt.empty();
        }
        if (Pure.AT_DATE_MAX.contains(id) || Pure.AT_DATE_MIN.contains(id)
                || Pure.AT_COLLECTION_GREATEST.contains(id) || Pure.AT_COLLECTION_LEAST.contains(id)
                || Pure.AT_COLLECTION_MAX.contains(id) || Pure.AT_COLLECTION_MIN.contains(id)
                || Pure.AT_COLLECTION_ADD.contains(id) || Pure.AT_COLLECTION_CONCATENATE.contains(id)) {
            return common(args.size() == 1 && args.get(0) instanceof TypedCollection c ? c.elements() : args);
        }
        TypedSpec source = HeldValues.valuesOf(n);
        return source != null ? digits(source) : OptionalInt.empty();
    }

    private static OptionalInt common(List<TypedSpec> candidates) {
        List<TypedSpec> flat = new ArrayList<>();
        for (TypedSpec c : candidates) {
            if (c instanceof TypedCollection inner) {
                flat.addAll(inner.elements());
            } else {
                flat.add(c);
            }
        }
        if (flat.isEmpty()) {
            return OptionalInt.empty();
        }
        OptionalInt first = digits(flat.get(0));
        for (TypedSpec c : flat.subList(1, flat.size())) {
            if (first.isEmpty() || !digits(c).equals(first)) {
                return OptionalInt.empty();
            }
        }
        return first;
    }

    /** adjust keeps its input's precision; a written unit finer than the input holds, by a non-zero amount, is
     *  legend-pure's run-time refusal and legend-engine's SQL: unknown here, never refused and never defaulted. */
    private static OptionalInt adjusted(List<TypedSpec> args) {
        OptionalInt in = args.isEmpty() ? OptionalInt.empty() : digits(args.get(0));
        if (in.isEmpty() || args.size() != 3 || !(args.get(2) instanceof TypedEnumValue unit)) {
            return OptionalInt.empty();
        }
        boolean finer = switch (unit.value()) {
            case "MILLISECONDS" -> in.getAsInt() < 3;
            case "MICROSECONDS" -> in.getAsInt() < 6;
            case "NANOSECONDS" -> in.getAsInt() < 9;
            case "YEARS", "MONTHS", "WEEKS", "DAYS", "HOURS", "MINUTES", "SECONDS" -> false;
            default -> throw new com.legend.error.TypeInferenceException("adjust by a DurationUnit this rule does not"
                    + " know: " + unit.value());
        };
        boolean zero = args.get(1) instanceof TypedCInteger amount && amount.value().longValue() == 0;
        return finer && !zero ? OptionalInt.empty() : in;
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
