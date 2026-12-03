// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.LegendCompileException;
import com.legend.error.ModelException;
import com.legend.model.FunctionId;

import java.util.List;

/**
 * THE TEXTS LEGEND-PURE DEFINES THAT LITE DOES NOT WRITE, ADMITTED BY THE CODE'S EDITION (L4 of the one-edition program,
 * 2026-12-02, census C08; the user's ruling of that day, item 22 (7) of the plan of record, "okay": "lite keeps refusing
 * the legend-pure-only texts, at the type-checker"): {@code format}'s {@code %r} and {@code %0<w>d}, a user's
 * {@code toRepresentation}, and an instance's {@code toString} (legend-pure's name for an instance), each in
 * {@code toString}, {@code makeString} and {@code format}. Lite's edition refuses each by name where it is typed, with
 * the sentence the product's lowering refused it with until then (its phase TYPE now, not LOWER); legend-pure's and
 * legend-engine's write them, and the lowering writes each on every door ({@code lowering.PureTexts}). A row of the
 * edition, an exhaustive switch over the three: nothing after the type-checker asks who is running the code.
 */
public final class PureOnlyTexts {

    private PureOnlyTexts() {
    }

    /** {@code call} admitted in {@code edition}: lite's refuses a text only legend-pure writes, by name. */
    public static void admit(Edition edition, TypedNativeCall call) {
        switch (edition) {
            case LITE -> {
                ModelException refused = refusal(call);
                if (refused != null) {
                    throw refused;
                }
            }
            case PURE, ENGINE -> {
                // legend-pure's texts, written on every door
            }
        }
    }

    /** The refusal of the text only legend-pure writes that {@code call} asks for, or null for none. */
    static @Nullable ModelException refusal(TypedNativeCall call) {
        FunctionId id = call.callee().id();
        List<TypedSpec> args = call.args();
        if (Pure.AT_STRING_TO_REPRESENTATION.contains(id)) {
            return refused("toRepresentation", "the product writes a value's text by toString and format's %s, %d, %f"
                    + " and %t{}");
        }
        if (Pure.AT_STRING_FORMAT.contains(id) && !args.isEmpty()) {
            if (args.get(0) instanceof TypedCString fmt) {
                String directive = pureOnlyDirective(fmt.value());
                if (directive != null) {
                    return refused("format's " + directive, "the product's format writes %s, %d, %f and %t{}");
                }
            }
            if (args.size() > 1 && printsAnInstance(args.get(1))) {
                return instanceText();
            }
            return null;
        }
        boolean printsItsArgument = id.equals(FunctionId.of(Pure.TO_STRING__ANY_1))
                || Pure.AT_STRING_MAKE_STRING.contains(id);
        return printsItsArgument && !args.isEmpty() && printsAnInstance(args.get(0)) ? instanceText() : null;
    }

    /** The first of legend-pure's own directives {@code fmt} writes ({@code %r}, {@code %0<w>d}), read as the lowering
     *  reads the format ({@code %%} a percent sign, {@code %t{...}} a date pattern), or null for none. */
    static @Nullable String pureOnlyDirective(String fmt) {
        int i = 0;
        while (i < fmt.length()) {
            if (fmt.charAt(i) != '%' || i + 1 >= fmt.length()) {
                i++;
                continue;
            }
            char d = fmt.charAt(i + 1);
            if (d == 't' && i + 2 < fmt.length() && fmt.charAt(i + 2) == '{') {
                int close = fmt.indexOf('}', i + 3);
                i = close < 0 ? fmt.length() : close + 1;
                continue;
            }
            if (d == 'r') {
                return "%r";
            }
            if (d == '0') {
                int j = i + 2;
                while (j < fmt.length() && Character.isDigit(fmt.charAt(j))) {
                    j++;
                }
                if (j > i + 2 && j < fmt.length() && fmt.charAt(j) == 'd') {
                    return "%0" + Long.parseLong(fmt.substring(i + 2, j)) + "d";
                }
            }
            i += 2;
        }
        return null;
    }

    /** Whether {@code arg}, or an element of it written as a list, is an instance of a user's class, whose text is
     *  legend-pure's name for it: the lowering's instance arm ({@code lowering.Scalars.pureToString}), as a fact of the
     *  type. */
    private static boolean printsAnInstance(TypedSpec arg) {
        if (arg instanceof TypedCollection list) {
            return list.elements().stream().anyMatch(PureOnlyTexts::printsAnInstance) || anInstance(arg.info().type());
        }
        return anInstance(arg.info().type());
    }

    /** A user's class: no platform carrier, no type value, no relation's row (the lowering's
     *  {@code InstanceEquality.userClass}, read here where the code is typed). */
    private static boolean anInstance(Type t) {
        return t instanceof Type.ClassType c && Type.schemaView(t) == null
                && !PlatformTypes.isAny(t) && !PlatformTypes.isNil(t) && !PlatformTypes.isVariant(t)
                && !PlatformTypes.isListCarrier(t) && !PlatformTypes.isPairCarrier(t) && !PlatformTypes.isMapCarrier(t)
                && !c.fqn().equals(PlatformTypes.TDS_NULL_FQN) && !PlatformTypes.isTypeClassifier(c.fqn());
    }

    private static ModelException instanceText() {
        return refused("toString of an instance", "the product writes an object by graph fetch");
    }

    private static ModelException refused(String what, String instead) {
        return new ModelException(LegendCompileException.Phase.TYPE,
                what + " is legend-pure's text, the compatibility edge's: " + instead);
    }
}
