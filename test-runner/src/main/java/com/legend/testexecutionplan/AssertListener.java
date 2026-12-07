// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

/**
 * Observer of statement-root assert adjudications (the AssertVerdicts
 * arm). The platform owns the JUDGMENT — this only reports it, so a
 * runner can score (how many asserts a test verified, which one failed)
 * without re-implementing assert semantics. One event per adjudicated
 * assert, in statement order; {@code pass=false} carries the raised
 * detail and precedes the run's failure (first-failure sequencing).
 * OUTPUT ONLY (hole 4, 2026-11-08): the run tells it what happened and
 * asks it for nothing -- no method answers a value, and planning is
 * never handed one.
 */
public interface AssertListener {

    void verdict(String assertName, boolean pass,
            @com.legend.base.Nullable String detail);

    // (declined, a verdict arm decided by text, and refereed, the replay referee's row verdict: deleted with the
    // referee's reports through the run, the referee spike of 2026-12-07 -- the referee reports to its own harness,
    // never through the test runner's listener)

    /** The DATABASE judge declined this assert's shape (leg 3.3): the
     * verdict that follows is a failure carrying {@code reason}. Reported
     * BEFORE the verdict, like a decline; the differential ledger keys its
     * UNJUDGED rows on this event, never on message text. */
    default void unjudged(String assertName, String reason) {
    }
}
