// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;

import java.util.List;

/**
 * The engine's NULL-COMPENSATION emissions for negated predicates
 * (dbExtension.pure processNotEqual/processNotIn): pure equality is
 * TOTAL over collections (eq over empty is false, so {@code x != v}
 * MATCHES null x) while SQL three-valued {@code <>} silently drops null
 * rows — the corpus's null-consistency family pins the difference
 * (task #62). Split from {@link Scalars} (file-size seam).
 */
final class NullSemantics {

    private NullSemantics() {
    }

    /**
     * The pure {@code [0..1]} comparison overloads' bodies, inlined at the
     * COMPARISON SITE, in a verbatim position and by the {@code ###Relational} dynaFunction shims (elsewhere, since
     * 2026-12-05, {@code Equalities.falseWhereEmpty} where the comparison is written, {@link #FALSE_WHERE_EMPTY}) (audit 20a H2 — real mechanism, not a not()-side
     * wrap): {@code greaterThan(left:Number[0..1], right:Number[1]) =
     * $left->isNotEmpty() && greaterThan($left->toOne(), $right)}
     * (legend-pure inequality/greaterThan.pure; engine stringExtension.pure
     * for startsWith/endsWith). Each OPTIONAL non-literal operand
     * contributes an {@code IS NOT NULL} conjunct — active in EVERY
     * context (negated, value position, composed), exactly like the
     * inlined overload body reaching SQL as
     * {@code X is not null and X > 30} (engine testFilters golden).
     */
    static SqlExpr optionalOperandGuards(
            com.legend.compiler.spec.typed.TypedNativeCall n,
            List<SqlExpr> loweredArgs, SqlExpr cmp) {
        List<SqlExpr> conj = new java.util.ArrayList<>();
        for (int i = 0; i < loweredArgs.size(); i++) {
            if (isOptional(n.args().get(i).info().multiplicity())
                    && !EqNot.isSqlLiteral(loweredArgs.get(i))) {
                conj.add(SqlExpr.Call.of(SqlFn.IS_NOT_NULL, loweredArgs.get(i)));
            }
        }
        if (conj.isEmpty()) {
            return cmp;
        }
        conj.add(cmp);
        // the engine carries guard+comparison as a GROUP (its
        // moveExtraFilterToFilter wrap): standalone it renders
        // parenthesized; merged into a larger and-chain the group
        // flattens away (mergeAnd)
        return new SqlExpr.Group(new SqlExpr.Call(SqlFn.AND, conj));
    }

    /** The functions Pure answers FALSE for where a side is empty ({@code $x->isNotEmpty() && ...}, legend-pure's
     *  {@code inequality/*.pure}, legend-engine's {@code stringExtension.pure} and {@code between.pure}): lite's
     *  orderings and legend-pure's door's beside them, {@code startsWith}, {@code endsWith}, a String's
     *  {@code contains} and {@code between}. {@code Lowerer.written} answers for their empty sides where they are
     *  written, in the equality's form ({@code Equalities.falseWhereEmpty}); in a verbatim position (a mapping's own
     *  conditions) with {@link #optionalOperandGuards}, unchanged (2026-12-05). */
    static final java.util.Set<com.legend.model.FunctionId> FALSE_WHERE_EMPTY = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(com.legend.model.FunctionId.all(com.legend.builtin.Comparisons.LESS_THAN,
                    com.legend.builtin.Comparisons.LESS_THAN_EQUAL, com.legend.builtin.Comparisons.GREATER_THAN,
                    com.legend.builtin.Comparisons.GREATER_THAN_EQUAL, com.legend.builtin.Pure.AT_STRING_STARTS_WITH,
                    com.legend.builtin.Pure.AT_STRING_ENDS_WITH, com.legend.builtin.Pure.AT_STRING_CONTAINS,
                    com.legend.builtin.Pure.AT_BOOLEAN_BETWEEN)));

    static boolean isOptional(
            com.legend.compiler.element.type.Multiplicity m) {
        return m instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.lower() == 0 && Integer.valueOf(1).equals(b.upper());
    }

}
