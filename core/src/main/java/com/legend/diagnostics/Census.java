// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.diagnostics;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * THE ONE CENSUS OWNER (cleanup move 3, 2026-09-21). Every counter the corpus lanes
 * print or pin lives here under one name, with one snapshot; the product increments a
 * {@link Key} where the fact happens and never stores a count of its own. Nothing a
 * verdict decides reads a count — the census is measurement, read by the lanes and the
 * divergence report only. Keyed families ({@link #incKeyed}) count by a runtime name: the
 * statement origins, the compiler's refusal reasons.
 */
public final class Census {

    private Census() {
    }

    public enum Key {
        SQL_ROUND_TRIPS("sql.round-trips"),
        SQL_CHARS("sql.chars");
        // (DECIMAL_SCALE_ONLY: deleted 2026-11-24 with the scale-sensitive rule it counted, B3 step 1a)
        // (VERDICT_*, FRAME_*, ULP_FIRINGS, EFFECTS_IN_SCRIPT, BODIES_MOVED, DIVERGENCE_* and ROW_ORDER_CANON: the test
        // runner's census since step 9, 2026-11-30 -- testexecutionplan.TestCensus; no class of the core counted them)

        private final String label;

        Key(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    private static final LongAdder[] COUNTS = new LongAdder[Key.values().length];
    private static final ConcurrentMap<String, LongAdder> KEYED = new ConcurrentHashMap<>();

    static {
        for (int i = 0; i < COUNTS.length; i++) {
            COUNTS[i] = new LongAdder();
        }
    }

    // (FALLBACK_REASONS, fallbackReasons and verdictFallback: the test runner's census since step 9, 2026-11-30 --
    // testexecutionplan.TestCensus)

    /** The asserts the host planner declined to plan for the program road, each by the shape it declined (the
     * test-is-the-product plan's M10c, 2026-11-02): a named list (the lanes attribute them per test and histogram
     * them, so the remaining assert shapes are named by count). Measurement, deciding nothing: a body whose assert
     * no judge planned is refused by name whatever is written here (the walk it stayed on is deleted, 2026-11-06). */
    private static final List<String> UNPLANNED_ASSERTS =
            java.util.Collections.synchronizedList(new java.util.ArrayList<>());

    /** The declined asserts counted so far, a copy (the lanes read the ones a test added). */
    public static List<String> unplannedAsserts() {
        synchronized (UNPLANNED_ASSERTS) {
            return List.copyOf(UNPLANNED_ASSERTS);
        }
    }

    /** {@link #UNPLANNED_ASSERTS}: one declined assert, by its shape. (The test planner's alone; it stays here until its
     *  caller in testplan/AssertVerdicts, one of step 6B's files, can change -- step 9's S10.) */
    public static void unplannedAssert(String shape) {
        com.legend.diagnostics.Diagnostics.judgeDecline("unplanned", "", shape);
        UNPLANNED_ASSERTS.add(shape);
    }

    public static void inc(Key k) {
        COUNTS[k.ordinal()].increment();
    }

    public static void add(Key k, long n) {
        COUNTS[k.ordinal()].add(n);
    }

    public static long count(Key k) {
        // D71, 2026-10-30: the test-lane scan-order pass's firings were read through here from the SQL layer's own
        // counter (StableScanOrder.firings), the census's one name of a dialect; the corpus lane reads that counter
        return COUNTS[k.ordinal()].sum();
    }

    public static void reset(Key... keys) {
        for (Key k : keys) {
            COUNTS[k.ordinal()].reset();
        }
    }

    /** A keyed family: {@code family.key}. */
    public static void incKeyed(String family, String key) {
        KEYED.computeIfAbsent(family + "." + key, x -> new LongAdder()).increment();
    }

    public static long keyed(String family, String key) {
        LongAdder a = KEYED.get(family + "." + key);
        return a == null ? 0 : a.sum();
    }

    /** Every count of one keyed family, by key. */
    public static Map<String, Long> family(String family) {
        Map<String, Long> out = new java.util.TreeMap<>();
        String prefix = family + ".";
        KEYED.forEach((k, v) -> {
            if (k.startsWith(prefix)) {
                out.put(k.substring(prefix.length()), v.sum());
            }
        });
        return out;
    }

    /** Every count, named. */
    public static Map<String, Long> snapshot() {
        Map<String, Long> out = new java.util.TreeMap<>();
        for (Key k : Key.values()) {
            out.put(k.label(), count(k));
        }
        KEYED.forEach((k, v) -> out.put(k, v.sum()));
        return out;
    }
}
