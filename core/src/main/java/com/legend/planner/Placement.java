// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * P10 of the one-edition proof (2026-12-02): WHERE CODE RUNS, as legend-engine places it, worked out for every program
 * from its shape, whichever door admitted it (the user, 2026-12-02: legend-engine's code answers what legend-engine
 * would answer at the same place in the program, whoever calls it). Only the functions whose meaning depends on it read
 * the answer (compiler.spec.edition.OutsideAStoreQuery), so lite's code, which has none, is untouched.
 *
 * <ul>
 *   <li>a query's {@code let} that reads no store, and a last statement that reads none: outside any store query;</li>
 *   <li>a test body's own code, around the queries its {@code execute()}s run: outside;</li>
 *   <li>a class's constraints a checked graph fetch evaluates: outside (legend-engine checks them in its own Java);</li>
 *   <li>a model-to-model mapping's transforms under a graph fetch, or over a model connection with no chain to a store:
 *       outside ({@code storeContract.pure:89-91}); in a TDS query over a chain whose source is a store, pushed into
 *       the source query ({@code chain.pure:111-116});</li>
 *   <li>a query's own filter on a class a model-to-model mapping makes, under a graph fetch with no chain to a store:
 *       outside (legend-engine's in-memory root node runs it in its own Java, {@code modelToModel.pure:305-306, 346});
 *       over a chain, pushed into the source's query (the same lines). The one-edition plan of record's item 34,
 *       2026-12-03: until then placed inside wherever the statement read a store.</li>
 * </ul>
 * A program legend-engine's own PCT adapter sends to the database whole is written so by its door, under
 * {@code ->from(runtime)}, and has no code outside a store query by its shape (L5 of the one-edition program,
 * 2026-12-03: until then a fact of that door's edition, read here).
 */
public final class Placement {

    private Placement() {
    }

    /** Whether a model-to-model mapping's transforms run outside any store query. */
    static boolean transformsOutside(boolean fetchesAGraph, boolean chained) {
        return fetchesAGraph || !chained;
    }

    /** Whether a query's own filter on a class a model-to-model mapping makes runs outside any store query. */
    static boolean filtersOutside(boolean fetchesAGraph, boolean chained) {
        return fetchesAGraph && !chained;
    }
}
