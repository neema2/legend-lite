// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.TypedQuery;
import com.legend.compiler.spec.edition.Edition;

/**
 * LEGEND-ENGINE'S DOOR TYPES A QUERY IN LEGEND-ENGINE'S EDITION (B3 step 5, the one equality; the user's ruling of
 * 2026-11-24, "Love it": strict typing is lite's alone). legend-engine sends a comparison to the database as written;
 * that meaning is the edition's own row ({@code compiler.spec.edition.EditionRules.crossTypes}, the door's comparison setting
 * until the one-edition program's E-2, 2026-12-01, which moved it there): the door hands the type-checker one value,
 * {@link Edition#ENGINE}, in the query and in every body the query reaches.
 */
public final class EngineComparisons {

    private EngineComparisons() {
    }

    /** {@code query} typed with each comparison across types answered by the database, as legend-engine sends it. The
     *  door asks where it types the query, before anything reads its body ({@code TypedQuery.inEdition}). */
    public static TypedQuery asTheDatabases(TypedQuery query) {
        // on the door's connection data (2026-12-06: the door's admit is the one place a door's connection data enters,
        // the door-input seam -- the independent audit of the PlanStyle build, 4b; until then each route handed it)
        return query.inEdition(Edition.ENGINE).withConnectionData(PureText.ENGINE_CONNECTION_DATA);
    }

    /** A QUERY AS LEGEND-ENGINE'S DOOR ADMITS IT: typed, with the door's comparison setting handed over before
     *  anything reads its body or a body it reaches. The door's ONE way to type a query
     *  ({@code SystemArchitectureTest.legendEnginesDoorTypesAQueryThroughItsSetting}; the audit of the edition program's
     *  steps 4 and 5, 2026-11-26): a route that typed one on its own ({@code Compiler.query}) was handed lite's
     *  setting in silence, and once lite read bodies (step 4) the test-data routes refused a legend-engine model whose
     *  function compares across types -- through the door's own raw-SQL check, which types the bodies a query
     *  reaches. */
    static TypedQuery query(com.legend.compiler.element.ModelContext ctx, String query) {
        return asTheDatabases(com.legend.Compiler.query(ctx, query));
    }

    /** {@link #query(com.legend.compiler.element.ModelContext, String)} for a query given as a value. */
    static TypedQuery query(com.legend.compiler.element.ModelContext ctx,
            com.legend.protocol.spec.ValueSpecification query) {
        return asTheDatabases(com.legend.Compiler.query(ctx, query));
    }
}
