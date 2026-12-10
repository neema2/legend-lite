package com.legend.integration;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * GATE 10 on H2 (//compatibility/test-runner:stress_suites_h2): the stress corpus's service suites ({@link StressSuites}) on H2 2.4.240, a
 * its sessions shared as DuckDB's (the user, 2026-12-08; a fresh, freshly seeded session per test, the engine's own
 * shape, until then) — held to its floor
 * ({@link #MIN_PASS}; StressServiceSuitesTest's until the dialect program's Phase 6, 2026-10-16). Enforced by a lane
 * since 2026-10-05 (Bazel workplan P3-12).
 */
@org.junit.jupiter.api.Tag("stress")
@DisplayName("Stress corpus: service test suites through legend-lite (H2)")
class StressServiceSuitesH2Test {

    /** The H2 lane's own floor (sessions shared since 2026-12-08, fresh per test before): the
     *  DuckDB floor minus the H2 walls (EPOCH_MS/REVERSE, last-digit floats,
     *  timestamp text — ledger F-P). */
    static final int MIN_PASS = 5519;
    // MIN_PASS's steps, newest first:
    //   5519 held (2026-11-02, PR #87's review, finding 2: the six groupBy services over first, last and joinStrings
    //     reshaped so no answer depends on a group's order; none passed on this lane before, and none does now: TV-04's
    //     trimmed trailing space and `last`'s missing row scope for $agg, as on DuckDB)
    //   5517 -> 5519 (2026-11-01, docs/STRESS_CORPUS_PLAN_2026_10_19.md, the plan-wide EMIT target: a polymorphic
    //     query, subType() over the inheritance() set; both new services pass, as on the platform's lane; no existing
    //     service changed)
    //   5509 -> 5517 (2026-10-31, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 9 stage 2: explicit join types; the same
    //     8 of the 18 new services pass as on the platform's lane, and the 10 others meet the same bucket, a typed join
    //     in a ~filter chain read as INNER; no existing service changed)
    //   5509 held (2026-10-31, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 9 stage 1: semi-structured documents; none
    //     of the 36 new services passes on this lane: SURFACE_TYPES has an OTHER column lite has no DDL spelling for
    //     (15), and a navigation into a SEMISTRUCTURED column reaches H2 without JSON support (9), beside the DuckDB
    //     lane's buckets (the arrays 6, the Binding 4, explode 2); no existing service changed)
    //   5503 -> 5509 (2026-10-31, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 8 stage 1: constraints that combine; 6 of
    //     the 35 new services pass, the unchecked fetches and the projections; every checked fetch fails, 19 on H2's
    //     own bucket, a checked fetch's defects (`LIST_FILTER reached a dialect without a list encoding`), and the 10
    //     basket fetches on DuckDB's to-many bucket; no existing service changed, and the count rose by exactly the 6)
    //   5443 -> 5503 (2026-10-30, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 6 stage 1: relation (~func) mappings, as
    //     on DuckDB: 60 of the 64 new services pass, RM_BookTotalsRelation (F88 on the engine) among them; the 4 others
    //     are lite's binding transformer (`expected hier::Profile, got String`); no existing service changed, and the
    //     count rose by exactly the 60)
    //   5403 -> 5443 (2026-10-30, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 5: M2M chained over relational sources;
    //     the 40 relational twins over the m2m:: source model pass; every M2M service lite loads, 34 MX_ with
    //     M1_TradeCanonical and M2_CanonicalWithEnum (55-canonical-chain.pure, out of the measure's exclusion), runs
    //     and fails on one lite gap, the test runtime losing the ModelChainConnection's mapping (`has 0 mappings
    //     binding class`), and the merge as an implicit union; the enumeration transforms and the passthrough are in
    //     8115-m2m-gaps.pure, which lite excludes (the user's choice), with their services; spread.py's one changed
    //     selection passes as the one it replaced did; the count rose by exactly the 40 twins)
    //   5377 -> 5403 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 7 stage 3: the unused joins mapped, 26 of
    //     31 passing, as on DuckDB; the 16 repacked combination cells still meet H2's bit operations; no test that
    //     passed fails)
    //   5369 -> 5377 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 7 stage 2: the Operation forms, 8 of 12
    //     passing, as on DuckDB; no test that passed fails)
    //   5249 -> 5369 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 7 stage 1: the DenseMapping pairs, 120 of
    //     120 passing, as on DuckDB; no test that passed fails)
    //   5248 -> 5249 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md: F37's property-mapping half withdrawn by the
    //     user, as on DuckDB: F37_SubstringSql passes, and the RelOpTranslator fix keeps SP_ComboC9Group passing
    //     (CB_C7, CB_C9 and CB_C10 still meet H2's bit operations); no test that passed fails)
    //   5224 -> 5248 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 4 stage 6: the last PCT names, 24 of 49
    //     passing; DuckDB's buckets, and on H2 alone no MAKE_DATE (date), greatest and least over a list with no list
    //     encoding, regexp_replace refusing the 'g' flag and replacing every match when asked for the first, and AVG of
    //     integers to eleven digits (mean); no test that passed fails)
    //   5197 -> 5224 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md: the plan's D8 reversed by the user, as on
    //     DuckDB: the 24 deep-stack totals and the three VGN_Sum services pass again; no test that passed fails)
    //   5152 -> 5197 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 4 stage 5: the remaining scalars and
    //     control flow, 45 of 64 passing; the others are DuckDB's buckets and functions H2 lacks (cbrt,
    //     jaroWinklerSimilarity, time_bucket, the bit shifts); no test that passed fails)
    //   5117 -> 5152 (2026-10-29, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 4 stage 4: relation and TDS shapes, 35 of
    //     40 passing; the others are DuckDB's five; no test that passed fails)
    //   5079 -> 5117 (2026-10-28, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 4 stage 3: the aggregates in a groupBy,
    //     62 of 77 passing; the others are DuckDB's ten, H2's AVG of integers to eleven digits, `first` taking another
    //     row, and ARG_MAX/ARG_MIN, which H2 lacks; 24 deep-stack grouped totals that passed now fail, their
    //     expectation moved from null to legend-pure's 0 (F75); no other test that passed fails)
    //   4910 -> 5079 (2026-10-28, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 4 stage 2: the function vocabulary, 169
    //     of 258 passing; the others are functions H2 lacks (bit operations, base64, levenshtein, reverse, regexpCount,
    //     regexpIndexOf), a non-ISO weekOfYear and a Sunday-first firstDayOfWeek, TV-04's trimmed trailing space,
    //     32-bit overflow, indexOf as strpos and map over an absent value; no test that passed fails)
    //   4840 -> 4910 (2026-10-28, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 3: the intraday milestoning services, 70
    //     of 90 passing; the 20 others take parameters, Phase 1's bucket; no test that passed fails)
    //   4820 -> 4840 (2026-10-27, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 2: the seed spines and the deep variants
    //     re-rooted at classes with rows; 527 passing tests left the corpus, 547 came in and pass, and no test that
    //     passed fails)
    //   4810 -> 4820 (2026-10-23, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 1: ten more enumeration-literal services,
    //     each value under `!=` and `||` of two, all passing)
    //   4676 -> 4810 (2026-10-23, docs/STRESS_CORPUS_PLAN_2026_10_19.md Phase 1: the typed-value services, 133 of them
    //     passing, and CB_NotEqualsNull, whose expectation now reads `!=` over an absent value as legend-pure does; F28
    //     withdrawn)
    //   4671 -> 4676 (2026-10-05: the referee's dateDiff follows legend-pure's elapsed time, F58; five services agree)
    //   4622 -> 4671 (2026-10-05, Bazel workplan P3-12: the first run of the lane that enforces it; 4,671 of 4,736
    //     measured) // 4509 -> 4571 -> 4596 -> 4600 -> 4607 -> 4612 (2-ULP judge policy F-AE; 2026-09-16/17: orElse →
    //     coalesce; OR/range navigation aggregates; timestamp JSON spelling; CORRECTION: the 4602 written at a4c4a883d
    //     was measured with the graph-envelope +0000 spelling in the tree, reverted before the commit (ledger F-AA) —
    //     4596 is that commit's measured count; +4 = isAlphaNumeric/splitPart on H2)

    @Test
    void suites() throws Exception {
        StressServiceSuitesTest.assertAtLeast(TestBackends.of(DatabaseType.H2), MIN_PASS);
    }
}
