// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.testexecutionplan.TypedSide;
import java.util.List;

/**
 * THE ROWS LEG OF AN SQL-TEXT ASSERT, at its verdict (the one-seam program's build 1, 2026-12-04): our rows as the run
 * read them beside the golden the referee replays. (The old arm's text verdict and its appeals decided after the run --
 * {@code judge}, {@code decideAppeal}, {@code rowsLegNow}, {@code underivable}, {@code read} -- deleted with the arm
 * and the hold.)
 */
final class SqlTextRuns {

    private SqlTextRuns() {
    }

    /**
     * THE ROWS LEG OF A DOOR'S SQL-TEXT ASSERT (the one-seam program's build 1, 2026-12-04): our rows and the page
     * population as the run handed them, typed sides of the assert planned as any side is, the golden replayed by the
     * {@code referee} beside them. The rows always decide (the user's ruling of 2026-12-04) and no text of ours is
     * written (the user's ruling of the same day): a replay the referee declines fails the assert, as its divergence and
     * its fault do. Null where the rows match; else the failure's sentence, in the harness's words.
     */
    static @com.legend.base.Nullable String rowsAtTheDoor(SqlTextAtTheDoor.Judged r,
            com.legend.executionplan.ExecutionPlan.Target on, String golden, @com.legend.base.Nullable String replaySql,
            @com.legend.base.Nullable String goldenPlan, @com.legend.base.Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, TypedSide rows,
            @com.legend.base.Nullable TypedSide population) {
        String name = r.name();
        if (referee == null) {
            throw new IllegalStateException(name + " (sql-text): an assert decided with no replay referee");
        }
        SqlReplayReferee.ReplayFacts facts = new SqlReplayReferee.ReplayFacts(r.extentSubset(), r.ordered(),
                r.sortKeys());
        if (population != null) {
            facts = facts.withPopulation(population);
        }
        List<SqlReplayReferee.TempTable> temps = r.temps().stream()
                .map(t -> new SqlReplayReferee.TempTable(t.name(), t.kind(), t.values(), null)).toList();
        Appeal.InListSeed seed = r.seed();
        // SPIKE (round 2): this assert's context, read by the harness's deferred read ([referee-spike] new2) and printed
        // on its outcome line, joined by the sequence number
        String context = spikeContext(r, replaySql, goldenPlan, temps, seed, golden);
        SPIKE_CONTEXT.set(context);
        SqlReplayReferee.RowVerdict rv = goldenPlan != null
                ? referee.verifyPlan(on, goldenPlan, r.planBindings() == null ? java.util.Map.of() : r.planBindings(),
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums())
                : referee.verify(on, replaySql != null ? replaySql : golden, rows, r.mappingFqn(),
                        r.classFqn(), facts, r.enums(),
                        temps.isEmpty() ? (seed == null ? List.of() : inListTemps(seed, golden))
                                : temps);
        // SPIKE (the referee rebuild's homework, 2026-12-04): one line per judged assert, its outcome and the special
        // cases its record and its replay need, for the per-lane counts (a measurement, read from host.log)
        SPIKE_CONTEXT.remove();
        System.err.println("[referee-spike] outcome2\t" + com.legend.base.Attribution.now() + "\t" + context + "\t"
                + rv.outcome().name());
        if (listener != null) {
            // (an empty-against-empty match is the harness referee's own count, where it compares the rows: the
            // listener hears the referee's outcome, as on the base -- the build's audit, 2026-12-04)
            listener.refereed(name, rv.outcome().name());
        }
        return switch (rv.outcome()) {
            case MATCH -> null;
            case DIVERGED -> name + " (sql-text ROW verdict — golden rows vs ours diverged): " + rv.detail();
            case FAULT -> name + " (sql-text: referee FAULT — the referee's own machinery failed): " + rv.detail();
            case DECLINED -> {
                declinedTo(listener, name, "oracle-declined");
                yield name + " (sql-text, oracle declined: " + rv.detail() + ")";
            }
        };
    }

    /** SPIKE: the referee rebuild's per-assert line ({@code [referee-spike] outcome}): the test, the assert, its outcome
     *  and the special cases it needs, tab-separated. */
    /** SPIKE (round 2): the assert the harness's referee is verifying now: its sequence number, name and features. */
    public static final ThreadLocal<String> SPIKE_CONTEXT = new ThreadLocal<>();

    private static final java.util.concurrent.atomic.AtomicLong SPIKE_SEQ = new java.util.concurrent.atomic.AtomicLong();

    /** SPIKE (round 2): {@code seq \t name \t features}. */
    static String spikeContext(SqlTextAtTheDoor.Judged r, @com.legend.base.Nullable String replaySql,
            @com.legend.base.Nullable String goldenPlan, @com.legend.base.Nullable List<SqlReplayReferee.TempTable> temps,
            Appeal.@com.legend.base.Nullable InListSeed seed, @com.legend.base.Nullable String golden) {
        return SPIKE_SEQ.incrementAndGet() + "\t" + r.name() + "\t" + features(r, replaySql, goldenPlan, temps, seed,
                golden);
    }

    static void spikeLine(SqlTextAtTheDoor.Judged r, String outcome, @com.legend.base.Nullable String replaySql,
            @com.legend.base.Nullable String goldenPlan, @com.legend.base.Nullable List<SqlReplayReferee.TempTable> temps,
            Appeal.@com.legend.base.Nullable InListSeed seed, @com.legend.base.Nullable String golden) {
        System.err.println("[referee-spike] outcome2\t" + com.legend.base.Attribution.now() + "\t"
                + spikeContext(r, replaySql, goldenPlan, temps, seed, golden) + "\t" + outcome);
    }

    private static String features(SqlTextAtTheDoor.Judged r, @com.legend.base.Nullable String replaySql,
            @com.legend.base.Nullable String goldenPlan, @com.legend.base.Nullable List<SqlReplayReferee.TempTable> temps,
            Appeal.@com.legend.base.Nullable InListSeed seed, @com.legend.base.Nullable String golden) {
        java.util.List<String> f = new java.util.ArrayList<>();
        if (r.golden() != null) { f.add("golden-literal"); } else { f.add("golden-computed"); }
        if (r.strip()) { f.add("strip-chained-warning"); }
        if (r.population()) { f.add("paged-population"); }
        if (r.extentSubset()) { f.add("extent-subset"); }
        f.add(r.ordered() ? "ordered" : "unordered");
        if (r.sortKeys() != null && !r.sortKeys().isEmpty()) { f.add("sort-keys"); }
        if (seed != null) { f.add("inlist-seed"); if (seed.zone() != null) { f.add("inlist-zone"); } }
        if (!r.enums().enums().isEmpty()) { f.add("enums-in-scope"); }
        if (r.spellings() != null) { f.add("plan-text-holes"); }
        if (r.planBindings() != null) { f.add("plan-bindings"); }
        if (r.contract() != null) { f.add("contract:" + r.contract()); }
        if (!r.temps().isEmpty()) { f.add("named-temps"); }
        if (temps != null && !temps.isEmpty() && r.temps().isEmpty()) { f.add("numbered-inlist-temp"); }
        if (goldenPlan != null) { f.add("plan-replay"); }
        if (replaySql != null) { f.add("plan-single-sql"); }
        if (golden != null && golden.contains("${")) { f.add("golden-has-holes"); }
        if (r.mappingFqn() != null) { f.add("under-mapping"); }
        return String.join(",", f);
    }

    /** A decline reported to the run's listener. */
    static void declinedTo(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, String name,
            String reason) {
        if (listener != null) {
            listener.declined(name, reason);
        }
    }

    /** The in-list temp table the engine numbers ({@code tempTableForIn_N}). */
    private static final java.util.regex.Pattern NUMBERED_IN_TEMP =
            java.util.regex.Pattern.compile("tempTableForIn_(\\d+)");

    /** The temp table the golden reads, seeded by the plan's in-list values: its one numbered
     *  {@code tempTableForIn_N}, or none. */
    private static List<SqlReplayReferee.TempTable> inListTemps(Appeal.InListSeed seed, String golden) {
        var m = NUMBERED_IN_TEMP.matcher(golden);
        java.util.Set<String> names = new java.util.LinkedHashSet<>();
        while (m.find()) {
            names.add(m.group());
        }
        return names.size() != 1 ? List.of()
                : List.of(new SqlReplayReferee.TempTable(names.iterator().next(), seed.kind(), seed.values(),
                        seed.zone()));
    }
}
