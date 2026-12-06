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
        SqlReplayReferee.RowVerdict rv = goldenPlan != null
                ? referee.verifyPlan(on, goldenPlan, r.planBindings() == null ? java.util.Map.of() : r.planBindings(),
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums())
                : referee.verify(on, replaySql != null ? replaySql : golden, rows, r.mappingFqn(),
                        r.classFqn(), facts, r.enums(),
                        temps.isEmpty() ? (seed == null ? List.of() : inListTemps(seed, golden))
                                : temps);
        SpikeLog.report("R\u0001" + name + "\u0001" + rv.outcome().name() + (listener == null ? "\u0001nolistener" : ""));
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

    /** A decline reported to the run's listener. */
    static void declinedTo(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, String name,
            String reason) {
        SpikeLog.report("D\u0001" + name + "\u0001" + reason + (listener == null ? "\u0001nolistener" : ""));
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
