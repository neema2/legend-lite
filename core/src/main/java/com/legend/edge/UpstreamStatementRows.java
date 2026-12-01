// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.base.Nullable;
import com.legend.builtin.Pure;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.lowering.NamedRule;
import com.legend.model.FunctionId;

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * TWO ROWS OF THE DOORS' TABLES (step 8's round 2, R2; the user's ruling of 2026-12-01: "A10's meaning findings as rows
 * of the door's table"): until that day two forms of the edge's lowering ({@code LoweringForms.existsJoin},
 * {@code parsedDecimal}), on every edge style, which the two-door proof (A10) found held as forms where a row of the
 * door's table was meant. Each answers inside a store query and outside one and on every database, as the forms did,
 * so a table asks it before its stamp and it is never a per-database row.
 *
 * <ul>
 *   <li>{@link #exists}: a relation predicate's {@code EXISTS} ({@code exists}, {@code forAll}, {@code isEmpty},
 *       {@code isNotEmpty}, the relation's {@code exists}) as a join to the distinct keys where it stands as a filter's
 *       conjunct ({@link NamedRule#EXISTS_AS_A_JOIN_TO_THE_DISTINCT_KEYS}; legend-engine's "second exists emission",
 *       register S367, ruled 2026-11-17). The same answer as the EXISTS, a statement shape: every door's table names it
 *       (legend-engine's and legend-pure's, as the form was every edge style's).</li>
 *   <li>{@link #parseDecimal}: {@code parseDecimal} of one argument read as {@code DECIMAL(5, 2)}
 *       ({@link NamedRule#TEXT_CAST_TO_DECIMAL_FIVE_TWO}; legend-engine's H2 extension, {@code transformParseDecimalH2};
 *       register S365, ruled 2026-11-17): legend-engine's doors' tables alone. legend-pure's {@code parseDecimal} is
 *       {@code new BigDecimal(s)}, exact (S365), the product's own rule, so legend-pure's door names no row for it
 *       (the form was every edge style's; no PCT body reaches it with a column, measured by the two-door proof,
 *       2026-12-01).</li>
 * </ul>
 */
final class UpstreamStatementRows {

    private UpstreamStatementRows() {
    }

    /** The natives whose relation predicate lowers to an EXISTS ({@code lowering.RelationPredicates}). */
    private static final Set<FunctionId> RELATION_PREDICATES = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(Stream.of(Pure.AT_COLLECTION_EXISTS, Pure.AT_RELATION_EXISTS,
                    Pure.AT_COLLECTION_FOR_ALL, Pure.AT_COLLECTION_IS_EMPTY, Pure.AT_COLLECTION_IS_NOT_EMPTY)
                    .flatMap(List::stream).toList()));

    private static final FunctionId PARSE_DECIMAL_OF_ONE = FunctionId.of(Pure.PARSE_DECIMAL__STRING_1);

    /** The EXISTS row for {@code call}, or null where it names none. */
    static @Nullable NamedRule exists(TypedNativeCall call) {
        return RELATION_PREDICATES.contains(call.callee().id()) ? NamedRule.EXISTS_AS_A_JOIN_TO_THE_DISTINCT_KEYS : null;
    }

    /** The parseDecimal row for {@code call}, or null where it names none. */
    static @Nullable NamedRule parseDecimal(TypedNativeCall call) {
        return PARSE_DECIMAL_OF_ONE.equals(call.callee().id()) ? NamedRule.TEXT_CAST_TO_DECIMAL_FIVE_TWO : null;
    }
}
