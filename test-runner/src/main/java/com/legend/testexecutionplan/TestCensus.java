// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import java.util.List;
import java.util.concurrent.atomic.LongAdder;

/**
 * THE TEST RUNNER'S CENSUS (step 9, S8's deferral, 2026-11-30: the core's {@code diagnostics.Census} held these keys
 * and lists until then, and no class of the core counted them): what the test planner and the test's run count as they
 * plan and judge a body -- the fused verdict statements and their fallbacks, the verdict flushes, the frames, the
 * effects sent in one script, the bodies moved onto the program road, the canonical divergence report's counts, the
 * host forms' ULP firings -- and the fallback reasons beside them. Measurement only: nothing a verdict decides reads a
 * count; the corpus lanes and the divergence report read them. Here, in the library both halves of the test runner
 * stand on, as {@link VerdictCensus} is. The core's census keeps what exec counts (a statement's round trips and
 * characters) and its keyed families.
 */
public final class TestCensus {

    private TestCensus() {
    }

    /** A counted fact, with the label the lanes print it by (the labels the core's census gave them). */
    public enum Key {
        VERDICT_FUSED("verdict.fused"),
        VERDICT_FALLBACKS("verdict.fallbacks"),
        VERDICT_FLUSHES("verdict.flushes"),
        VERDICT_HOST_DECIDED("verdict.host-decided"),
        FRAME_CTE("frame.cte"),
        FRAME_PASTED("frame.pasted"),
        FRAME_CLASS("frame.class"),
        FRAME_CLASS_CTE("frame.class-cte"),
        ULP_FIRINGS("host.ulp-firings"),
        EFFECTS_IN_SCRIPT("effects.in-script"),
        /** Test bodies the body router moved whole onto the program road (the test-is-the-product plan's M5, R16). */
        BODIES_MOVED("bodies.moved"),
        DIVERGENCE_AGREE("divergence.agree"),
        DIVERGENCE_DISAGREE("divergence.disagree"),
        DIVERGENCE_RESIDUE("divergence.residue"),
        ROW_ORDER_CANON("sql-verdict.row-order-canon");

        private final String label;

        Key(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    private static final LongAdder[] COUNTS = new LongAdder[Key.values().length];

    static {
        for (int i = 0; i < COUNTS.length; i++) {
            COUNTS[i] = new LongAdder();
        }
    }

    /** The fused statement's fallback reasons, appended by the batch's split rung AT PLANNING (a fused statement the
     * dialect cannot spell, each member planned its own statement; P1.2, 2026-11-07) -- a named list beside the
     * counts (the lanes attribute them per test). */
    private static final List<String> FALLBACK_REASONS =
            java.util.Collections.synchronizedList(new java.util.ArrayList<>());

    /** The fallback reasons counted so far, a copy (the lanes read the ones a test added). */
    public static List<String> fallbackReasons() {
        synchronized (FALLBACK_REASONS) {
            return List.copyOf(FALLBACK_REASONS);
        }
    }

    /** A fused verdict group the database rejected, falling back to its rows one by one (the batch's split rung, at
     *  planning or at its turn): counted, with the reason's head and the frames the message names (moved here from
     *  the root loop, slice 5, 2026-11-09: both halves count it, so it is the census's). */
    public static void verdictFallback(RuntimeException e, java.util.Map<String, String> fragments) {
        inc(Key.VERDICT_FALLBACKS);
        String m = String.valueOf(e.getMessage());
        FALLBACK_REASONS.add(e.getClass().getSimpleName() + ": "
                + m.substring(0, Math.min(m.length(), 160)).replace('\n', ' ')
                + attributed(m, fragments));
    }

    /** The fragments a database message names (a frame alias appears in DuckDB's binder errors and H2's column
     *  errors), or an empty string. */
    private static String attributed(String message, java.util.Map<String, String> fragments) {
        StringBuilder sb = new StringBuilder();
        for (var e : fragments.entrySet()) {
            if (e.getKey().startsWith("frame_") && message.contains(e.getKey())) {
                sb.append(sb.length() == 0 ? " — near " : ", ").append(e.getValue());
            }
        }
        return sb.toString();
    }

    public static void inc(Key k) {
        COUNTS[k.ordinal()].increment();
    }

    public static void add(Key k, long n) {
        COUNTS[k.ordinal()].add(n);
    }

    public static long count(Key k) {
        return COUNTS[k.ordinal()].sum();
    }

    public static void reset(Key... keys) {
        for (Key k : keys) {
            COUNTS[k.ordinal()].reset();
        }
    }
}
