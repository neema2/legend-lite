// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testdoor;

/**
 * THE PROOF OF A PRELOAD (the corpus's, 2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): {@link #model}'s
 * own catalog rows are committed in the process's catalog that bodies on {@link #runtimeFqn} read. Made by
 * {@link TestExecution#preloadCatalog} alone -- its constructor is this package's (a class, not a record: a record's
 * constructor is as public as the record) -- so options that plan a body with no registration of the model's rows
 * ({@link ExecuteOptions#withPreloadedCatalog}) exist only where the preload ran, and a runner built from it
 * ({@code PureTestRunner}) plans its bodies against that model, on that runtime, and no other.
 */
public final class PreloadedCatalog {

    private final com.legend.compiler.element.ModelContext model;
    private final String runtimeFqn;

    /** Only the preload makes one ({@link TestExecution#preloadCatalog}). */
    PreloadedCatalog(com.legend.compiler.element.ModelContext model, String runtimeFqn) {
        this.model = java.util.Objects.requireNonNull(model, "model");
        this.runtimeFqn = java.util.Objects.requireNonNull(runtimeFqn, "runtimeFqn");
    }

    /** The compiled model whose rows were preloaded. */
    public com.legend.compiler.element.ModelContext model() {
        return model;
    }

    /** The runtime whose catalog holds them. */
    public String runtimeFqn() {
        return runtimeFqn;
    }
}
