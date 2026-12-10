// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.compiler.element;

import com.legend.compiler.ModelBuilder;

/**
 * The one check that a store column a mapping names exists on the relation it names, for the normalizer: legend-pure's
 * DatabaseProcessor.processTableAliasColumn ("The column 'C' can't be found in the table 'T'",
 * DatabaseProcessor.java:530-536), as {@link ModelIntegrity} applies it to a database's joins and filters. Its one
 * caller is an embedded block's ~primaryKey (the embedded key under a view, 2026-12-10).
 */
public final class StoreColumns {

    private StoreColumns() {
    }

    /** {@code cr} exists on its relation in {@code db}, or a model error in legend-pure's words. */
    public static void require(com.legend.model.DatabaseDefinition db, ModelBuilder model,
            com.legend.model.RelationalOperation.ColumnRef cr, String site) {
        ModelIntegrity.requireStoreColumn(db, model, cr, site);
    }
}
