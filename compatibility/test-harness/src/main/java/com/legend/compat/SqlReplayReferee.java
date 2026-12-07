// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;


import com.legend.testexecutionplan.TypedSide;


/**
 * THE REPLAY-ORACLE SPI (SQLTEXT_ROW_VERDICT_CHARTER §2, the
 * {@link AssertListener} precedent): rows for a SQL text, executed on
 * the referee's referee database with the run's recorded seed ledger
 * applied. The platform defines only this seam and carries it on
 * {@code ExecEnv}; a test harness registers its implementation per run
 * (the H2 mirror). Production registers nothing — a SQL-text assert
 * that needs the referee then WALLS loudly, which is correct: no
 * goldens exist outside tests. The platform never learns what a
 * golden is, where the ledger lives, or which database answers.
 *
 * <p>The plan-replay entry (charter §5) joins this interface with the
 * plan-replayer slice — its signature derives from that replayer's
 * real consumption, never guessed ahead of it.
 */
public interface SqlReplayReferee {

    /**
     * Execute {@code sql} on the seeded referee session and return its
     * result whole: column labels, JDBC type codes, and raw cell
     * values ({@code getObject} arrivals, untransformed — comparison
     * policy normalizes, never the referee). Any exception means the
     * referee could not answer; the caller's decline policy applies.
     * The contract declares no {@code SQLException} (2026-10-30, the
     * java.sql revamp's step 3, D69): the harness tells a failure of its
     * own, unchecked, and this SPI names no JDBC type.
     */
    RefereeRows rows(String sql);

    /** One materialized referee result: {@code labels}/{@code
     * jdbcTypes} aligned by column, {@code rows} of raw cells. */
    record RefereeRows(java.util.List<String> labels,
            java.util.List<Integer> jdbcTypes,
            java.util.List<java.util.List<@com.legend.base.Nullable Object>> rows) {
    }

    /**
     * THE ROW VERDICT (charter §3.5d-6): replay {@code goldenSql} on
     * the seeded referee and compare its rows against {@code ours}
     * under the referee's OWN comparison policy (the §6 normalization
     * inventory + the §7 order rule live with the referee — charter
     * §2 puts comparison policy on the testing side; the platform arm
     * consumes the OUTCOME and owns the assert's judgment).
     * {@code on} is the target our rows were read on (the referee is
     * handed no session: the one-seam program's build 1, 2026-12-04); {@code enums} -- planned under
     * {@code mappingFqn}/{@code rootClassFqn} -- drive the enum
     * source-code→name decode where the query selects raw codes (the
     * plan's data: the referee is handed no model, hole 1, 2026-11-08). Never throws for a comparison problem — every
     * non-answer is a DECLINED outcome with its counted reason.
     */
    RowVerdict verify(com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            ReplayFacts facts,
            Appeal.Enums enums);

    /** The verdict arm's STATIC facts about the verified chain, the
     * referee's comparison gates (Phase 0.5 — they rode thread-locals
     * the old runner set per test until batch 115 deleted the writer and
     * the ordered compare silently became a multiset compare):
     * {@code extentSubset} — the chain is a class extent through
     * subset-preserving ops (the graph compare may collapse the golden's
     * join fan-out by full-row identity); {@code ordered} — the chain
     * ENDS IN A SORT ({@code AssertVerdicts.orderView == SORTED}): row
     * order is contract and the referee compares IN ORDER, ties grouped;
     * {@code sortKeys} — the tail-most sort's key column/property names
     * (the tie boundaries), null when underivable (a computed key): an
     * ordered chain without keys keeps the multiset compare, COUNTED. */
    record ReplayFacts(boolean extentSubset, boolean ordered,
            java.util.@com.legend.base.Nullable List<String> sortKeys,
            java.util.@com.legend.base.Nullable List<String> pageKeys,
            @com.legend.base.Nullable TypedSide population) {
        public static final ReplayFacts NONE = new ReplayFacts(false, false, null, null, null);

        /** The compile-time facts alone (no page): {@code pageKeys} the keys of the sort a tail page reads, none where
         *  its input is not sorted. */
        public ReplayFacts(boolean extentSubset, boolean ordered,
                java.util.@com.legend.base.Nullable List<String> sortKeys,
                java.util.@com.legend.base.Nullable List<String> pageKeys) {
            this(extentSubset, ordered, sortKeys, pageKeys, null);
        }

        /** A PAGED chain (batch 0.5b): {@code population} = OUR rows for the same chain WITHOUT its tail page (limit /
         * drop / slice / take). The page verdict is print rule 3's (S131; the user's ruling on L9, 2026-12-06): strict
         * where Pure defines the page's rows (a page of a sorted input, or a page that holds the whole population),
         * free among a tie the page cuts; a page of an unsorted input holds golden rows of our population and rows of
         * our own, of the page's size. */
        public ReplayFacts withPopulation(TypedSide rows) {
            return new ReplayFacts(extentSubset, ordered, sortKeys, pageKeys, rows);
        }
    }

    /** MATCH = rows agree (the verdict of record); DIVERGED = rows
     * differ ({@code detail} says how — a REAL failure whatever the
     * text said); DECLINED = the referee could not answer
     * ({@code detail} = the counted reason; the caller's §4 policy
     * applies — e.g. text stays the contract). */
    /** A golden's ENGINE-SESSION temp table the referee materializes
     * before the replay (batch 65): the engine's {@code tempTableForIn_N}
     * holds the query's in-list literal — {@code values} in the
     * literal's Pure spelling (dates as the literal's engine string),
     * {@code kind} the literal's Pure type ({@code date}, {@code
     * datetime}, {@code string}, {@code integer}). The referee spells the
     * table in its own dialect. */
    record TempTable(String name, String kind, java.util.List<String> values, @com.legend.base.Nullable String zone) {
    }

    /** {@link #verify} with the golden's temp tables materialized on the
     * referee session first; the default ignores them (a referee without
     * temp support declines through the missing table as before). */
    default RowVerdict verify(com.legend.executionplan.ExecutionPlan.Target on, String goldenSql,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            ReplayFacts facts,
            Appeal.Enums enums,
            java.util.List<TempTable> temps) {
        return verify(on, goldenSql, ours, mappingFqn, rootClassFqn,
                facts, enums);
    }

    /** A golden PLAN's replay (batch 66): the plan text's nodes run in
     * order on the referee — an Allocation's value (a Constant's literal;
     * a Relational node's rows) binds the later holes, the template
     * operations (collectionSize, renderCollection,
     * optionalVarPlaceHolderOperationSelector, GMTtoTZ) evaluate over
     * the bindings, and the final Relational node's filled SQL replays;
     * its rows compare with ours. {@code bindings}: parameter name →
     * raw spellings (a scalar is one element). The default declines. */
    default RowVerdict verifyPlan(com.legend.executionplan.ExecutionPlan.Target on, String goldenPlan,
            java.util.Map<String, java.util.List<String>> bindings,
            TypedSide ours,
            @com.legend.base.Nullable String mappingFqn,
            @com.legend.base.Nullable String rootClassFqn,
            ReplayFacts facts,
            Appeal.Enums enums) {
        return RowVerdict.declined("plan replay not supported by this oracle");
    }

    record RowVerdict(Outcome outcome, @com.legend.base.Nullable String detail) {
        public enum Outcome { MATCH, DIVERGED, DECLINED, FAULT }

        public static RowVerdict match() {
            return new RowVerdict(Outcome.MATCH, null);
        }

        public static RowVerdict diverged(String detail) {
            return new RowVerdict(Outcome.DIVERGED, detail);
        }

        public static RowVerdict declined(String reason) {
            return new RowVerdict(Outcome.DECLINED, reason);
        }

        /** The referee's OWN machinery failed (Phase 0.6): a seed of our
         * ledger would not replay, an extension function we ship is
         * missing, the compare threw. Unlike DECLINED (a modeled gap in
         * what the golden can be judged on) a FAULT never lets the text
         * stand in for rows — the test fails until the referee is fixed. */
        public static RowVerdict fault(String detail) {
            return new RowVerdict(Outcome.FAULT, detail);
        }
    }

    /** The harness's own report (the referee spike of 2026-12-07: until then reported through the test runner's
     *  listener, {@code AssertListener.declined}): the rows leg of {@code assertName} was not judged by rows, for
     *  {@code reason}. Reported before the assert's verdict. */
    default void declined(String assertName, String reason) {
    }

    /** The harness's own report (until the referee spike of 2026-12-07, {@code AssertListener.refereed}): this referee
     *  judged {@code assertName}'s rows leg, {@code outcome} its row verdict's name. Reported before the verdict. */
    default void refereed(String assertName, String outcome) {
    }
}
