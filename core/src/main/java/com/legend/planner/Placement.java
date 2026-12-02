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
 *       the source query ({@code chain.pure:111-116}).</li>
 * </ul>
 * A door whose programs run whole in the store (legend-engine's PCT adapters) has no code outside one.
 */
public final class Placement {

    private Placement() {
    }

    /** Whether {@code edition}'s door leaves any code of its programs outside a store query. */
    public static boolean anyOutside(Edition edition) {
        return !edition.programsRunInTheStore();
    }

    /** Whether a model-to-model mapping's transforms run outside any store query. */
    static boolean transformsOutside(boolean fetchesAGraph, boolean chained) {
        return fetchesAGraph || !chained;
    }
}
