// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCDate;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedEnumValue;
import com.legend.compiler.spec.typed.TypedIf;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.model.FunctionId;
import com.legend.values.PureDateLiteral;

import java.util.List;

/**
 * {@code adjust} BY A UNIT FINER THAN THE DATE HOLDS, ADMITTED BY THE CODE'S EDITION (the user's ruling of 2026-12-05,
 * "Yes on the 3 date decsions", RULINGS.md item 13 of {@code docs/records/honest-verdicts-2026-12-05}): each edition
 * answers as its own engine. legend-pure's refuses it, as legend-pure does when it runs -- read in the pinned sources:
 * a date with no subsecond (legend-pure-m4 {@code DateWithSecond.java:45-47}, {@code DateWithMinute},
 * {@code DateWithHour}, {@code StrictDate}, {@code YearMonth}, {@code Year}) throws an {@code UnsupportedOperationException}
 * with no message for every unit finer than it holds; a date with fewer subsecond digits than the unit
 * ({@code AbstractDateWithSubsecond.java:67-69}, {@code :85-87}, {@code :103-105}) throws "Cannot add milliseconds to a
 * date that does not have milliseconds: " and the date (micro- and nanoseconds alike); a zero amount returns the date
 * (the interpreted {@code AdjustDate.java:68}). legend-engine's edition and lite's compute it in the database (lite's
 * a reasoned departure: adding a millisecond to 13:11:11 has one answer).
 *
 * <p>Decided where the type-checker sees the date, the amount and the unit written: a date literal, a whole-number
 * literal, a written {@code DurationUnit}. Where any of them is computed, or a parameter's, it is not decided here
 * and the database computes it in every edition. A row of the edition beside {@link PureOnlyTexts} and
 * {@link PlanHandles}, an exhaustive switch over the three: nothing after the type-checker asks who is running the
 * code.
 */
public final class AdjustUnits {

    private AdjustUnits() {
    }

    /** {@code call} as {@code edition} admits it: legend-pure's refuses a unit finer than its date's stated digits hold
     *  where the amount is written, and checks the amount where it is not -- the call where it is 0, legend-pure's
     *  raise otherwise (the user's ruling of 2026-12-06, "Do B for adjust if not too expensive", RULINGS.md item 18):
     *  {@code if($n == 0, adjust($date, 0, unit), fail('...'))}, ordinary typed calls the product lowers to one CASE on the
     *  amount, the raise typed as the call's own slot, as {@code fail}'s is. {@code call} itself everywhere else. */
    public static TypedSpec checked(Edition edition, TypedNativeCall call, ModelContext model) {
        return switch (edition) {
            case PURE -> {
                ModelException refused = refusal(call);
                if (refused != null) {
                    throw refused;
                }
                String raised = raisedAtRunTime(call);
                yield raised == null ? call : amountChecked(call, raised, model);
            }
            case LITE, ENGINE -> call;   // computed by the database: lite's reasoned departure, legend-engine's own answer
        };
    }

    // a date's precision as a rank: a year, a month, a day, an hour, a minute, a second, then one per subsecond digit
    private static final int SECOND = 5;

    /** legend-pure's refusal of {@code call} where its amount is written, or null. */
    static @Nullable ModelException refusal(TypedNativeCall call) {
        if (!(call.args().size() == 3 && call.args().get(1) instanceof TypedCInteger amount)
                || amount.value().longValue() == 0) {
            return null;
        }
        String sentence = sentence(call, amount.value().toString());
        return sentence == null ? null : new ModelException(LegendCompileException.Phase.TYPE, sentence);
    }

    /** legend-pure's sentence for {@code call} where its amount is not written and its unit is finer than its date
     *  holds, raised when the amount is not 0; null otherwise. */
    static @Nullable String raisedAtRunTime(TypedNativeCall call) {
        return call.args().size() == 3 && !(call.args().get(1) instanceof TypedCInteger)
                ? sentence(call, "$amount") : null;
    }

    private static TypedSpec amountChecked(TypedNativeCall call, String sentence, ModelContext model) {
        // two Integers, compared alike in every edition: the product's own equality, no edition's question (the
        // edition rows' hook is asked only where the type-checker asks it: OneSeamLedgerTest)
        ExprType bool = ExprType.one(Type.Primitive.BOOLEAN);
        TypedSpec zero = new TypedNativeCall(one(model, Pure.AT_BOOLEAN_EQUAL.get(0)), List.of(call.args().get(1),
                new TypedCInteger(0L, ExprType.one(Type.Primitive.INTEGER))), bool);
        TypedSpec raise = new TypedNativeCall(one(model, Pure.AT_ASSERTS_FAIL.get(1)),
                List.of(new TypedCString(sentence, ExprType.one(Type.Primitive.STRING))), call.info());
        // where the amount is 0 the call is adjust by a written 0, the same value -- the date itself, as legend-pure's
        // interpreted runtime answers it (AdjustDate.java:68) -- whose digits the type-checker states (the input's) and
        // which legend-pure's door lifts as a computation (the round-4 audit's F11: by the amount not written, neither)
        TypedNativeCall byZero = new TypedNativeCall(call.callee(), List.of(call.args().get(0),
                new TypedCInteger(0L, ExprType.one(Type.Primitive.INTEGER)), call.args().get(2)), call.info(), call.pos());
        return new TypedIf(zero, byZero, java.util.Optional.of(raise), call.info());
    }

    private static com.legend.compiler.element.TypedFunction one(ModelContext model, FunctionId id) {
        List<com.legend.compiler.element.TypedFunction> found = model.findFunctionById(id.qualified());
        if (found.size() != 1) {
            throw new IllegalStateException("the function " + id + " is declared " + found.size() + " times");
        }
        return found.get(0);
    }

    /** legend-pure's sentence for adjusting {@code call}'s date by its unit, where the unit is finer than the date's
     *  stated digits hold; null where it is not, or nothing states them. {@code amount} as the sentence spells it. */
    private static @Nullable String sentence(TypedNativeCall call, String amount) {
        List<TypedSpec> args = call.args();
        if (!Pure.AT_DATE_ADJUST.contains(call.callee().id()) || args.size() != 3
                || !(args.get(2) instanceof TypedEnumValue unit)) {
            return null;
        }
        int needs = switch (unit.value()) {
            case "YEARS" -> 0;
            case "MONTHS" -> 1;
            case "WEEKS", "DAYS" -> 2;
            case "HOURS" -> 3;
            case "MINUTES" -> 4;
            case "SECONDS" -> SECOND;
            case "MILLISECONDS" -> SECOND + 3;
            case "MICROSECONDS" -> SECOND + 6;
            case "NANOSECONDS" -> SECOND + 9;
            default -> throw new IllegalStateException("adjust by a DurationUnit this row does not know: "
                    + unit.value());
        };
        TypedSpec input = args.get(0);
        @Nullable PureDateLiteral written = input instanceof TypedCDate d ? d.value() : null;
        Integer holds = written != null ? Integer.valueOf(rank(written)) : statedRank(input);
        if (holds == null || holds >= needs) {
            return null;
        }
        String text = written != null ? written.canonicalText() : null;
        if (holds > SECOND) {
            // legend-pure's sentence; its date is written as lite writes a literal, with no zone (legend-pure's own
            // UTC offset is a compatibility spelling the core does not write: CompatSpellingGuardTest), and a date the
            // program computes is not spelled (its text is the database's)
            String word = unit.value().toLowerCase(java.util.Locale.ROOT);
            return "Cannot add " + word + " to a date that does not have " + word + (text != null ? ": " + text : "");
        }
        return "adjust(" + (text != null ? text : "$date") + ", " + amount + ", " + unit.value()
                + "): legend-pure refuses a unit finer than the date holds (an UnsupportedOperationException with"
                + " no message)";
    }

    private static int rank(PureDateLiteral date) {
        return switch (date) {
            case PureDateLiteral.Year y -> 0;
            case PureDateLiteral.YearMonth ym -> 1;
            case PureDateLiteral.StrictDate d -> 2;
            case PureDateLiteral.DateWithHour h -> 3;
            case PureDateLiteral.DateWithMinute m -> 4;
            case PureDateLiteral.DateWithSecond s -> SECOND;
            case PureDateLiteral.DateWithSubsecond s -> SECOND + s.subsecond().length();
        };
    }

    /** The rank of a computed date-time whose digits the type-checker's rule states ({@code DatePrecisions}); null
     *  where it states none. */
    private static @Nullable Integer statedRank(TypedSpec input) {
        Integer d = com.legend.compiler.spec.DatePrecisions.stated(input).info().statedDigits();
        return d == null || d == ExprType.UNKNOWN_DIGITS ? null : SECOND + d;
    }
}
