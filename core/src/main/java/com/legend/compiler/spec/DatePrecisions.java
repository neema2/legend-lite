// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.builtin.Pure;
import com.legend.compiler.element.type.ExprType;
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

import java.util.List;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A DATE-TIME'S WRITTEN PRECISION WHERE THE PROGRAM FIXES IT: a fact the TYPE-CHECKER writes on each node beside its
 * type ({@link com.legend.compiler.element.type.ExprType#statedDigits}), never in it (the datetime-precision spike:
 * inside the type, round 1, it leaked through type equality, type-variable binding and every {@code == DATE_TIME}; read
 * from the tree on demand by the lowering, round 2, it broke invariant 6h). Written by one bottom-up pass
 * ({@link #stated}) when a body is inlined (G&frac12;, {@code UserCallInliner}), so a user function's body states what
 * its caller's arguments fix; read by the planner (a value root's column, {@code plan.PlanColumns}) and the lowering (a
 * mixed selection's slot kind). The digits after the second ({@code 0}: the second) where legend-pure's own rules fix
 * them, nothing otherwise -- unknown, never defaulted. The same in every edition: the functions' meaning.
 *
 * <ul>
 *   <li>a literal at the second or finer: its written digits (an hour's or a minute's states none);</li>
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
 *       they differ (the database picks the winner; the first audit's M1).</li>
 * </ul>
 */
public final class DatePrecisions {
    private DatePrecisions() {
    }

    /** {@code root} with every node's stated digits written on its {@code info()}, bottom up: each node's from its
     *  children's facts and its own rule; a {@code DateTime} or {@code Date} node whose digits nothing fixes is written
     *  {@link ExprType#UNKNOWN_DIGITS}, so a null there later is a lost fact, refused where it is read. */
    public static TypedSpec stated(TypedSpec root) {
        return stated(root, new java.util.IdentityHashMap<>());
    }

    /** {@link #stated(TypedSpec)} under {@code memo}, by identity: a node standing at several places (a let's value
     *  read twice, a frame's chain pasted) becomes ONE node, so the planner's sharing by identity
     *  ({@code lowering.SharedRelations}, {@code planner.ProgramFrames.pastes}) holds; and a node whose fact and
     *  children are unchanged is itself, so stating a stated tree again is the identity (the round-3 audit's M1,
     *  2026-12-05). */
    public static TypedSpec stated(TypedSpec root, java.util.Map<TypedSpec, TypedSpec> memo) {
        TypedSpec done = memo.get(root);
        if (done != null) {
            return done;
        }
        TypedSpec n = root.mapChildren(c -> stated(c, memo));
        OptionalInt d = of(n);
        Type t = n.info().type();
        ExprType to = d.isPresent() ? n.info().withStatedDigits(d.getAsInt())
                : t == Type.Primitive.DATE_TIME || t == Type.Primitive.DATE
                ? n.info().withStatedDigits(ExprType.UNKNOWN_DIGITS) : n.info();
        TypedSpec out = to == n.info() ? n : n.withInfo(to);
        memo.put(root, out);
        return out;
    }

    /** The digits a node's values are written at, from its children's stated facts and its own rule. */
    private static OptionalInt of(TypedSpec spec) {
        return switch (spec) {
            case TypedCDate d -> switch (d.value()) {
                case PureDateLiteral.DateWithSecond s -> OptionalInt.of(0);
                case PureDateLiteral.DateWithSubsecond s -> s.subsecond().length() <= 9
                        ? OptionalInt.of(s.subsecond().length()) : OptionalInt.empty();
                default -> OptionalInt.empty();
            };
            case TypedCast c when !c.wire() -> fact(c.source());
            case TypedIf i -> common(i.elseBranch().isPresent() ? List.of(i.thenBranch(), i.elseBranch().get())
                    : List.of(i.thenBranch()));
            case TypedCollection c -> common(c.elements());
            case TypedConcatenate c -> common(List.of(c.left(), c.right()));
            case TypedNativeCall n -> called(n);
            default -> {
                TypedSpec source = HeldValues.valuesOf(spec);
                yield source != null ? fact(source) : OptionalInt.empty();
            }
        };
    }

    /** A node's stated digits, as the type-checker wrote them. */
    private static OptionalInt fact(TypedSpec spec) {
        Integer d = spec.info().statedDigits();
        return d == null || d == ExprType.UNKNOWN_DIGITS ? OptionalInt.empty() : OptionalInt.of(d);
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
            return common(args);
        }
        TypedSpec source = HeldValues.valuesOf(n);
        return source != null ? fact(source) : OptionalInt.empty();
    }

    private static OptionalInt common(List<TypedSpec> all) {
        // a branch that only raises answers no value, so it states no digits of the answer (the round-4 audit's F2: the
        // fail AdjustUnits writes beside adjust, or a match's raise)
        List<TypedSpec> candidates = all.stream().filter(c -> !raisesOnly(c)).toList();
        if (candidates.isEmpty()) {
            return OptionalInt.empty();
        }
        OptionalInt first = fact(candidates.get(0));
        for (TypedSpec c : candidates.subList(1, candidates.size())) {
            if (first.isEmpty() || !fact(c).equals(first)) {
                return OptionalInt.empty();
            }
        }
        return first;
    }

    private static boolean raisesOnly(TypedSpec c) {
        return c instanceof TypedNativeCall n && (Pure.AT_ASSERTS_FAIL.contains(n.callee().id())
                || Pure.AT_LEGEND_LITE_TYPE_RAISE.contains(n.callee().id())
                || Pure.AT_LEGEND_LITE_ASSERT_RAISE.contains(n.callee().id()));
    }

    /** adjust keeps its input's precision; a written unit finer than the input holds, by a non-zero amount, is
     *  legend-pure's run-time refusal and legend-engine's SQL: unknown here, never refused and never defaulted. */
    private static OptionalInt adjusted(List<TypedSpec> args) {
        OptionalInt in = args.isEmpty() ? OptionalInt.empty() : fact(args.get(0));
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
            // a Float second as legend-pure reads it, the double's own digits (CoreHelper.newDate:395, 59.990 is .99); a
            // Decimal its written digits (:402, 59.990D is .990)
            case TypedCFloat f -> java.math.BigDecimal.valueOf(f.value()).toPlainString();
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
