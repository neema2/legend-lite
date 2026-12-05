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
     * COMPARISON SITE (audit 20a H2 — real mechanism, not a not()-side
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

    /** The functions {@link #orderedAsPure} answers for, each false where a side is empty: lite's orderings and
     *  legend-pure's door's beside them ({@code <}, {@code <=}, {@code >}, {@code >=}), and {@code startsWith} and
     *  {@code endsWith}, whose {@code [0..1]} overloads are {@code $source->isNotEmpty() && ...} too (legend-engine's
     *  {@code core/pure/corefunctions/stringExtension.pure}). */
    static final java.util.Set<com.legend.model.FunctionId> ORDERINGS = java.util.Collections.unmodifiableSet(
            new java.util.LinkedHashSet<>(com.legend.model.FunctionId.all(com.legend.builtin.Comparisons.LESS_THAN,
                    com.legend.builtin.Comparisons.LESS_THAN_EQUAL, com.legend.builtin.Comparisons.GREATER_THAN,
                    com.legend.builtin.Comparisons.GREATER_THAN_EQUAL, com.legend.builtin.Pure.AT_STRING_STARTS_WITH,
                    com.legend.builtin.Pure.AT_STRING_ENDS_WITH)));

    /**
     * AN ORDERING'S EMPTY SIDES, AS PURE ANSWERS THEM (2026-12-05; the honest-verdicts spike's seeded milestoning
     * test, where {@code !($o.product(d).id > 0)} dropped the orders with no product). Pure's ordering of a value that
     * may be missing is two-valued: {@code greaterThan(left:Number[0..1], right:Number[1])} is
     * {@code $left->isNotEmpty() && greaterThan($left->toOne(), $right)} (legend-pure, {@code inequality/
     * greaterThan.pure}, and every overload of the four that takes a {@code [0..1]} operand), so {@code [] > 0} is
     * false. The database's {@code >} answers "no value" there, which is the same only where the comparison stands as
     * a POSITIVE condition ({@code Lowerer.asCondition}, as for the equality). So {@code compared}, the plain ordering
     * of {@code n}'s two sides: as it is in a positive condition, or where neither side may hold no value; otherwise
     * false where a side is empty, the comparison written once ({@code COALESCE(l > r, FALSE)}), the equality's form
     * ({@code Equalities.emptySidesAsPure}). Under a {@code !} that is the negation of false: true. Until this day the
     * ordering carried {@link #optionalOperandGuards} in every position, its operand written twice, and only where
     * the operand's own type said {@code [0..1]}: a navigated read, typed {@code [1]} by the resolver, had none.
     * In {@code verbatim} positions (a mapping's own join and correlation conditions) the guards stay as they were.
     */
    static SqlExpr orderedAsPure(com.legend.compiler.spec.typed.TypedNativeCall n, SqlExpr compared,
            boolean verbatim, boolean positiveCondition) {
        if (!(compared instanceof SqlExpr.Call c) || c.args().size() != 2 || n.args().size() != 2) {
            return compared;
        }
        if (verbatim) {
            return optionalOperandGuards(n, c.args(), compared);
        }
        if (positiveCondition || !(Equalities.mayHoldNoValue(n.args().get(0), c.args().get(0))
                || Equalities.mayHoldNoValue(n.args().get(1), c.args().get(1)))) {
            return compared;
        }
        return SqlExpr.Call.of(SqlFn.COALESCE, compared, new SqlExpr.BoolLit(false));
    }

    static boolean isOptional(
            com.legend.compiler.element.type.Multiplicity m) {
        return m instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.lower() == 0 && Integer.valueOf(1).equals(b.upper());
    }

}
