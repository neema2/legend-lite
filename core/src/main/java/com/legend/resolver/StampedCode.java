// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

/**
 * WHICH MODEL AND MAPPING CODE THE RESOLVER PLACES outside any store query as it brings it into a statement (the
 * edition program's step 2, 2026-11-26): an edition's "as the database" functions in it mapped to Pure's own
 * ({@code compiler.spec.edition.OutsideAStoreQuery}; a stamp on each call, read by the lowering's edition table, until
 * L4 of the one-edition program, 2026-12-02). The planner works it out from the statement's shape
 * ({@code planner.Placement}, P10).
 *
 * @param constraints a class's constraints, where a checked graph fetch evaluates them
 * @param transforms  a model-to-model mapping's transforms (its filters and its properties' expressions, and the code
 *                    of the functions they call), and the qualified properties a graph fetch reads off a class such a
 *                    mapping makes
 * @param filters     a query's own filters on a class such a mapping makes (the one-edition plan of record's item 34,
 *                    2026-12-03)
 */
public record StampedCode(boolean constraints, boolean transforms, boolean filters) {

    /** Nothing placed outside a store query: a road that plans no program's own code (P10, 2026-12-02: every door's
     *  program is placed). */
    public static final StampedCode NONE = new StampedCode(false, false, false);
}
