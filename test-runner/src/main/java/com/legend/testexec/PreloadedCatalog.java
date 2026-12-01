// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * THE PROOF OF A PRELOAD (the corpus's, 2026-12-01; docs/records/corpus-catalog-preload-2026-12-01.md): the model whose
 * catalog registration is {@link #registration} has its own rows COMMITTED in the process's catalog. Made by
 * {@link TestRunner#preload} alone, after the commit -- its constructor is this package's (a class, not a record: a
 * record's constructor is as public as the record) -- so options that plan a body with no registration of the model's
 * rows ({@code ExecuteOptions.withPreloadedCatalog}) exist only where the preload ran; and the test planner holds each
 * body planned over it to the same registration ({@code TestPlanner.plan}: another model's body is refused by name).
 */
public final class PreloadedCatalog {

    private final String registration;

    /** Only the preload makes one ({@link TestRunner#preload}). */
    PreloadedCatalog(String registration) {
        this.registration = java.util.Objects.requireNonNull(registration, "registration");
    }

    /** The identity of the preloaded registration (its content's: {@code ExecutionPlan.Load#identity}). */
    public String registration() {
        return registration;
    }
}
