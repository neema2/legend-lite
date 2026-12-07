// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.TypedQuery;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.typed.TypedCrossTypeComparison;

/**
 * LEGEND-PURE'S DOOR TYPES A QUERY IN LEGEND-PURE'S EDITION (B3 step 5, the one equality; the user's ruling of
 * 2026-11-24, "Love it": strict typing is lite's alone). What a comparison across types means in that edition is the
 * edition's own row ({@code compiler.spec.edition.PureCrossTypes}, the door's comparison setting until the one-edition
 * program's E-2, 2026-12-01, which moved it there): the door hands the type-checker one value, {@link Edition#PURE},
 * and refuses by name what the edition's answer leaves open.
 */
public final class PureComparisons {

    private PureComparisons() {
    }

    /** {@code query} typed with each comparison across types written in it answered as legend-pure answers it. The door
     *  asks where it types the query, before anything reads its body ({@code TypedQuery.inEdition}). One the door
     *  cannot answer yet (an equality both of whose sides may be empty) is left as its marker while the query is
     *  typed and refused by name here, once it is: the type-checker tries a call's overloads in turn, and a
     *  comparison met inside a candidate it then drops was never the query's (the independent audit of 2026-11-26,
     *  finding 1: a refusal thrown while typing would have ended the search). */
    public static TypedQuery asPures(TypedQuery query) {
        TypedQuery typed = query.inEdition(Edition.PURE);
        java.util.List<TypedCrossTypeComparison> left = com.legend.compiler.spec.CrossTypeComparisons.in(typed.body());
        if (!left.isEmpty()) {
            throw refusal(left.get(0));
        }
        // on the door's connection data (2026-12-06: the door's admit is the one place a door's connection data enters,
        // the door-input seam -- the independent audit of the PlanStyle build, 4b)
        return typed.withConnectionData(PureText.ENGINE_CONNECTION_DATA);
    }

    private static com.legend.error.NotImplementedException refusal(TypedCrossTypeComparison c) {
        return new com.legend.error.NotImplementedException("legend-pure's door: " + c.operator() + " of "
                + c.left().typeName() + " and " + c.right().typeName() + " where both sides may be empty is not"
                + " rewritten yet, so this body is refused (legend-pure's answer is true when both are empty)");
    }
}
