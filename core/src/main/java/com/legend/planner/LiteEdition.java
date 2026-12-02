// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;


/**
 * THE PRODUCT'S EDITION ({@link Edition}; the edition program's step 2, 2026-11-26): no flag read. Lite means what its
 * own rules say on every database. Its own class, as each two-form kind's product form is (a kind holds signatures only:
 * {@code PlanStyleSurfaceTest}).
 */
public final class LiteEdition implements Edition {

    public static final LiteEdition INSTANCE = new LiteEdition();

    private LiteEdition() {
    }

    @Override
    public boolean programsRunInTheStore() {
        return false;
    }

    @Override
    public java.util.Set<com.legend.platform.Feature> writtenFlagsRead() {
        return java.util.Set.of();
    }

    @Override
    public com.legend.compiler.spec.edition.Edition typedIn() {
        return com.legend.compiler.spec.edition.Edition.LITE;
    }
}
