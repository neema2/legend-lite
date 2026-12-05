// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.extension;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * THE INSTANCES LITE HANDS THE INTERPRETER, BY VALUE (the honest-verdicts build's part 3, T4, 2026-12-05): each class
 * instance the bridge builds for a test's answer ({@link ValueBridge#values}), spelled by its class and its properties.
 * A test that asserts an instance's IDENTITY ({@code assertIs} against the test's own instance) fails on the wire by
 * construction -- lite holds no identity for a written value (register S436) -- and its expected failure names only
 * {@code <@_id instanceOf X>} on both sides, which cannot tell "identity lost" from "the wrong instance returned". The
 * channel A pins of those tests ({@code IdentityPins}) are checked against this record: our instances by value, the
 * way channel B compares them.
 *
 * <p>Per thread: one test runs on its thread at a time, and {@code IdentityPins} clears it before the test.
 */
public final class ReturnedInstances {

    private ReturnedInstances() {
    }

    private static final ThreadLocal<List<String>> RETURNED = ThreadLocal.withInitial(ArrayList::new);

    /** Forgets what earlier tests returned on this thread. */
    public static void clear() {
        RETURNED.set(new ArrayList<>());
    }

    /** What the bridge returned on this thread since the last {@link #clear}, in order, each by value. */
    public static List<String> returned() {
        return List.copyOf(RETURNED.get());
    }

    static void record(Object cell, String declaredClass) {
        RETURNED.get().add(byValue(cell, declaredClass));
    }

    /** An instance by value: {@code Class(property=value, ...)}, its properties in the order the answer holds them (the
     *  class's layout; nothing is sorted here, PctDisciplineTest), its identity fields left out,
     *  a nested instance and a list spelled the same way, a text quoted. */
    static String byValue(Object v, String declaredClass) {
        if (v instanceof Map<?, ?> m) {
            Object own = m.get(com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE);
            String cls = own instanceof String s ? s : declaredClass;
            Map<String, String> props = new java.util.LinkedHashMap<>();
            for (var e : m.entrySet()) {
                String k = String.valueOf(e.getKey());
                if (k.equals(com.legend.compiler.element.ClassLayouts.SYNTHETIC_ID)
                        || k.equals(com.legend.compiler.element.ClassLayouts.SYNTHETIC_TYPE)
                        || k.equals(com.legend.compiler.element.ClassLayouts.SYNTHETIC_CANON)
                        || e.getValue() == null) {
                    continue;
                }
                props.put(k, byValue(e.getValue(), "?"));
            }
            StringBuilder b = new StringBuilder(cls.substring(cls.lastIndexOf(':') + 1)).append('(');
            String sep = "";
            for (var e : props.entrySet()) {
                b.append(sep).append(e.getKey()).append('=').append(e.getValue());
                sep = ", ";
            }
            return b.append(')').toString();
        }
        if (v instanceof List<?> l) {
            List<String> out = new ArrayList<>(l.size());
            for (Object e : l) {
                if (e != null) {
                    out.add(byValue(e, "?"));
                }
            }
            return out.toString();
        }
        return v instanceof String s ? "'" + s + "'" : String.valueOf(v);
    }
}
